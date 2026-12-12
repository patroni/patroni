import os

from unittest.mock import Mock, patch, PropertyMock

from patroni import global_config
from patroni.collections import CaseInsensitiveSet
from patroni.dcs import Cluster, ClusterConfig, Leader, Member, Status, SyncState
from patroni.postgresql import Postgresql, PostgresqlState
from patroni.postgresql.config import ConfigHandler
from patroni.postgresql.misc import PostgresqlRole
from patroni.postgresql.slots import SlotsHandler

from . import BaseTestPostgresql, mock_available_gucs, psycopg_connect


@patch('subprocess.call', Mock(return_value=0))
@patch('patroni.psycopg.connect', psycopg_connect)
@patch.object(Postgresql, 'available_gucs', mock_available_gucs)
class TestSync(BaseTestPostgresql):

    @patch('subprocess.call', Mock(return_value=0))
    @patch('subprocess.check_output', Mock(return_value=b'postgres (PostgreSQL) 19.0'))
    @patch('os.rename', Mock())
    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch.object(Postgresql, 'available_gucs', mock_available_gucs)
    def setUp(self):
        super(TestSync, self).setUp()
        self.p.config.write_postgresql_conf()
        self.s = self.p.sync_handler
        config = ClusterConfig(1, {'synchronous_mode': True}, 1)
        self.cluster = Cluster(True, config, self.leader, Status.empty(), [self.me, self.other, self.leadermem],
                               None, SyncState(0, self.me.name, self.leadermem.name, 0), None, None, None)
        global_config.update(self.cluster)

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_pick_sync_standby(self):
        pg_stat_replication = [
            {'pid': 100, 'application_name': self.leadermem.name, 'sync_state': 'sync', 'flush_lsn': 1},
            {'pid': 101, 'application_name': self.me.name, 'sync_state': 'async', 'flush_lsn': 2},
            {'pid': 102, 'application_name': self.other.name, 'sync_state': 'async', 'flush_lsn': 2}]

        # sync node is a bit behind of async, but we prefer it anyway
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=[self.leadermem.name,
                                                                              'on', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster), ('priority', 1,
                                                                  CaseInsensitiveSet([self.leadermem.name]),
                                                                  CaseInsensitiveSet([self.leadermem.name]),
                                                                  CaseInsensitiveSet([self.leadermem.name])))

        # prefer node with sync_state='potential', even if it is slightly behind of async
        pg_stat_replication[0]['sync_state'] = 'potential'
        for r in pg_stat_replication:
            r['write_lsn'] = r.pop('flush_lsn')
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_write', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                                  CaseInsensitiveSet([self.leadermem.name])))

        # when there are no sync or potential candidates we pick async with the minimal replication lag
        for i, r in enumerate(pg_stat_replication):
            r.update(replay_lsn=3 - i, application_name=r['application_name'].upper())
        missing = pg_stat_replication.pop(0)
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                                  CaseInsensitiveSet([self.me.name])))

        # unknown sync node is ignored
        missing.update(application_name='missing', sync_state='sync')
        pg_stat_replication.insert(0, missing)
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                                  CaseInsensitiveSet([self.me.name])))

        # invalid synchronous_standby_names and empty pg_stat_replication
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['a b', 'remote_apply', None]):
            self.p._major_version = 90400
            self.assertEqual(self.s.current_state(self.cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                                  CaseInsensitiveSet()))

        # synchronous_standby_names contains '*'
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['*', 'remote_apply', None]):
            self.p._major_version = 90400
            self.assertEqual(self.s.current_state(self.cluster),
                             ('priority', 1,
                              CaseInsensitiveSet(['__patroni_strict_sync_replica_placeholder__']),
                              CaseInsensitiveSet(), CaseInsensitiveSet()))

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_current_state_quorum(self):
        self.cluster.config.data['synchronous_mode'] = 'quorum'
        global_config.update(self.cluster)

        pg_stat_replication = [
            {'pid': 100, 'application_name': self.leadermem.name, 'sync_state': 'quorum', 'flush_lsn': 1},
            {'pid': 101, 'application_name': self.me.name, 'sync_state': 'quorum', 'flush_lsn': 2}]

        # sync node is a bit behind of async, but we prefer it anyway
        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['ANY 1 ({0},"{1}")'.format(self.leadermem.name, self.me.name),
                                       'on', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster),
                             ('quorum', 1, CaseInsensitiveSet([self.me.name, self.leadermem.name]),
                              CaseInsensitiveSet([self.me.name, self.leadermem.name]),
                              CaseInsensitiveSet([self.leadermem.name, self.me.name])))

    @patch('time.sleep', Mock())
    def test_current_state_after_repromote(self):
        self.cluster.config.data['synchronous_mode'] = 'quorum'
        global_config.update(self.cluster)
        a, b = self.leadermem.name, self.me.name
        state = {'synchronous_standby_names': 'ANY 1 ({0},"{1}")'.format(a, b), 'synchronous_commit': 'on'}
        with patch.object(Postgresql, '_cluster_info_state_get', side_effect=lambda name: state[name]), \
                patch.object(Postgresql, 'last_operation', Mock(return_value=1)) as mock_last_operation:
            state['pg_stat_replication'] = [
                {'pid': 100, 'application_name': a, 'sync_state': 'quorum', 'flush_lsn': 1},
                {'pid': 101, 'application_name': b, 'sync_state': 'quorum', 'flush_lsn': 1}]
            self.assertEqual(self.s.current_state(self.cluster).sync_confirmed, CaseInsensitiveSet([a, b]))

            # demoted and promoted again, synchronous_standby_names set before promote has the same value
            self.p.set_role(PostgresqlRole.REPLICA)
            self.p.set_role(PostgresqlRole.PROMOTED)
            mock_last_operation.return_value = 3
            state['pg_stat_replication'] = [
                {'pid': 200, 'application_name': a, 'sync_state': 'quorum', 'flush_lsn': 2},
                {'pid': 201, 'application_name': b, 'sync_state': 'quorum', 'flush_lsn': 3}]
            self.assertEqual(self.s.current_state(self.cluster).sync_confirmed, CaseInsensitiveSet([b]))

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_current_state_empty_after_reset(self):
        # there is nothing to confirm, and during promotion the WAL marker would fail in recovery
        with patch.object(Postgresql, '_cluster_info_state_get', side_effect=['', 'on', None]), \
                patch.object(Postgresql, 'query') as mock_query:
            self.assertEqual(self.s.current_state(self.cluster).sync_confirmed, CaseInsensitiveSet())
        mock_query.assert_not_called()

    def test_current_state_quorum_stricter(self):
        self.cluster.config.data['synchronous_mode'] = 'quorum'
        global_config.update(self.cluster)
        members = [Member(0, name, 28, {'state': PostgresqlState.RUNNING}) for name in 'abc']

        def replicas(flush_lsn, **replay_lsn):
            return [{'pid': ord(name), 'application_name': name, 'sync_state': 'quorum',
                     'flush_lsn': flush_lsn, 'replay_lsn': lsn} for name, lsn in replay_lsn.items()]

        def current_state(quorum=2):
            cluster = Cluster(True, self.cluster.config, self.leader, Status.empty(), members,
                              None, SyncState(0, self.p.name, 'a,b,c', quorum), None, None, None)
            return self.s.current_state(cluster).sync_confirmed, self.s.quorum_catchup_pending

        state = {'synchronous_standby_names': 'ANY 1 (a,b,c)', 'synchronous_commit': 'remote_apply',
                 'pg_stat_replication': replicas(100, a=100, b=100, c=100)}
        with patch.object(Postgresql, '_cluster_info_state_get', side_effect=lambda name: state[name]), \
                patch.object(Postgresql, 'last_operation', Mock(return_value=100)) as mock_last_operation:
            # The /sync key with quorum 2 of (a,b,c) reflects ANY 1 (a,b,c)
            self.assertEqual(current_state(), (CaseInsensitiveSet('abc'), False))

            # A commit acknowledged under ANY 1 (a,b,c) might be applied only on one node. Nodes are confirmed
            # under ANY 2 (a,b,c) when they applied WAL up to the position where the new value was noticed.
            mock_last_operation.return_value = 170
            state.update(synchronous_standby_names='ANY 2 (a,b,c)',
                         pg_stat_replication=replicas(170, a=169, b=110, c=170))
            self.assertEqual(current_state(), (CaseInsensitiveSet('c'), True))
            # Confirmed nodes allow to update the /sync key, but until then the catch-up is pending
            state['pg_stat_replication'] = replicas(200, a=170, b=120, c=200)
            self.assertEqual(current_state(), (CaseInsensitiveSet('ac'), True))

            # c was reinitialized, its new replication connection has to reach the position again
            a, b, c = replicas(210, a=200, b=120, c=100)
            state['pg_stat_replication'] = [a, b, dict(c, pid=1)]
            self.assertEqual(current_state(), (CaseInsensitiveSet('a'), True))

            # Removing b is stricter as well
            mock_last_operation.return_value = 250
            state.update(synchronous_standby_names='ANY 2 (a,c)', pg_stat_replication=replicas(250, a=240, c=250))
            self.assertEqual(current_state(), (CaseInsensitiveSet('c'), True))

            # Adding b back doesn't finish the catch-up
            mock_last_operation.return_value = 260
            state.update(synchronous_standby_names='ANY 2 (a,b,c)',
                         pg_stat_replication=replicas(255, a=245, b=255, c=255))
            self.assertEqual(current_state(), (CaseInsensitiveSet('c'), True))

            # a was restored, its new replication connection has to reach the position at which it was noticed
            mock_last_operation.return_value = 270
            a, b, c = replicas(255, a=265, b=255, c=255)
            state['pg_stat_replication'] = [dict(a, pid=1, flush_lsn=265), dict(b, flush_lsn=260), c]
            self.assertEqual(current_state(), (CaseInsensitiveSet('c'), True))

            # Flush positions are checked against the same targets, c keeps the one at which ANY 2 (a,c) was noticed
            state['synchronous_commit'] = 'on'
            self.assertEqual(current_state(), (CaseInsensitiveSet('bc'), True))

            # The /sync key with quorum 1 of (a,b,c) reflects ANY 2 (a,b,c), b didn't replay WAL up to its target
            state['synchronous_commit'] = 'remote_apply'
            self.assertEqual(current_state(quorum=1), (CaseInsensitiveSet('c'), False))

            # After reset the previous value is unknown, it could be less strict than the current one
            self.s.reset_state()
            mock_last_operation.return_value = 300
            state['pg_stat_replication'] = replicas(300, a=280, b=280, c=280)
            self.assertEqual(current_state(), (CaseInsensitiveSet(), True))

            # ANY 1 (a,c) and ANY 1 (a,b,c) are less strict, b has to reach the position at which it was added back
            state['synchronous_standby_names'] = 'ANY 1 (a,c)'
            self.assertEqual(current_state(), (CaseInsensitiveSet(), True))
            mock_last_operation.return_value = 310
            state.update(synchronous_standby_names='ANY 1 (a,b,c)',
                         pg_stat_replication=replicas(305, a=305, b=305, c=305))
            self.assertEqual(current_state(), (CaseInsensitiveSet('ac'), False))

            # The placeholder used by synchronous_mode_strict can't be confirmed, there is nothing to wait for
            state['synchronous_standby_names'] = 'ANY 1 (__patroni_strict_sync_replica_placeholder__)'
            self.assertEqual(current_state(), (CaseInsensitiveSet(), False))

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_current_state_cascading(self):
        pg_stat_replication = [
            {'pid': 100, 'application_name': self.me.name, 'sync_state': 'async', 'flush_lsn': 1},
            {'pid': 101, 'application_name': self.other.name, 'sync_state': 'sync', 'flush_lsn': 2}]

        # nodes that are supposed to replicate from other standby nodes are not
        # returned if at least one standby in a chain is streaming from primary
        self.leadermem.data['tags'] = {'replicatefrom': self.me.name}
        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['2 ({0},"{1}")'.format(self.leadermem.name, self.other.name),
                                       'on', pg_stat_replication]):
            self.assertEqual(self.s.current_state(self.cluster),
                             ('priority', 2, CaseInsensitiveSet([self.other.name, self.leadermem.name]),
                              CaseInsensitiveSet(), CaseInsensitiveSet([self.me.name])))

    @patch('time.sleep', Mock())
    def test_set_sync_standby(self):
        def value_in_conf():
            with open(os.path.join(self.p.data_dir, 'postgresql.conf')) as f:
                for line in f:
                    if line.startswith('synchronous_standby_names'):
                        return line.strip()

        mock_reload = self.p.reload = Mock()
        self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1']))
        self.assertEqual(value_in_conf(), "synchronous_standby_names = 'n1'")
        mock_reload.assert_called()

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1']))
        mock_reload.assert_not_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = 'n1'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1', 'n2']))
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '2 (n1,n2)'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(CaseInsensitiveSet([]))
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), None)

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(CaseInsensitiveSet('*'))
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '__patroni_strict_sync_replica_placeholder__'")

        self.cluster.config.data['synchronous_mode'] = 'quorum'
        global_config.update(self.cluster)
        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names([], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(),
                         "synchronous_standby_names = 'ANY 1 (__patroni_strict_sync_replica_placeholder__)'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(['any', 'b'], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = 'ANY 1 (\"any\",b)'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(['a', 'b'], 3)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = 'ANY 3 (a,b)'")

        self.p._major_version = 90601
        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names([], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(),
                         "synchronous_standby_names = '1 (__patroni_strict_sync_replica_placeholder__)'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(['a', 'b'], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '1 (a,b)'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(['a', 'b'], 3)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '3 (a,b)'")

        self.p._major_version = 90501
        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names([], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '__patroni_strict_sync_replica_placeholder__'")

        mock_reload.reset_mock()
        self.s.set_synchronous_standby_names(['a-1'], 1)
        mock_reload.assert_called()
        self.assertEqual(value_in_conf(), "synchronous_standby_names = '\"a-1\"'")

        # PG17+ with manage_synchronized_standby_slots: ensure a manual reload happens
        # when only synchronized_standby_slots changes (synchronous_standby_names unchanged).
        # We only need to check the update_synchronized_standby_slots/reload/write_postgresql_conf
        # calls here - how update_synchronized_standby_slots itself behaves is already covered by
        # test_update_synchronized_standby_slots in test_slots.py.
        self.p._major_version = 170000
        self.cluster.config.data['synchronous_mode'] = True
        self.cluster.config.data['manage_synchronized_standby_slots'] = True
        global_config.update(self.cluster)
        # Pre-populate SSN with the value set_synchronous_standby_names would produce (no change there).
        self.p.config._server_parameters['synchronous_standby_names'] = 'n1'
        mock_reload.reset_mock()
        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)), \
                patch.object(Postgresql, 'state', PropertyMock(return_value=PostgresqlState.RUNNING)), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots',
                             Mock(return_value=True)) as mock_update_slots, \
                patch.object(ConfigHandler, 'write_postgresql_conf', Mock()) as mock_write_conf:
            self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1']))
        mock_update_slots.assert_called_once_with(CaseInsensitiveSet(['n1']), None)
        # SSN didn't change, but slots did, so a manual reload (and config write) is expected.
        mock_write_conf.assert_called_once()
        mock_reload.assert_called()

        # Regression: member names containing characters that require quoting (e.g. dashes)
        # must NOT be passed through quote_standby_name() before being converted to slot names.
        # Otherwise slot_name_from_member_name() encodes the quotes as unicode codepoints
        # (e.g. u0034postgres_1u0034), yielding a slot name that doesn't match pg_replication_slots.
        self.p.config._server_parameters.pop('synchronous_standby_names', None)
        mock_reload.reset_mock()
        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots',
                             Mock(return_value=False)) as mock_update_slots:
            self.s.set_synchronous_standby_names(CaseInsensitiveSet(['postgres-1', 'postgres-2']))
        mock_update_slots.assert_called_once_with(CaseInsensitiveSet(['postgres-1', 'postgres-2']), None)
        # synchronous_standby_names is built from QUOTED names, so we expect them quoted here:
        self.assertEqual(self.p.config._server_parameters.get('synchronous_standby_names'),
                         '2 ("postgres-1","postgres-2")')

        # Regression: same check with quorum mode (different sync_param building path).
        self.cluster.config.data['synchronous_mode'] = 'quorum'
        global_config.update(self.cluster)
        self.p.config._server_parameters.pop('synchronous_standby_names', None)
        mock_reload.reset_mock()
        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots',
                             Mock(return_value=False)) as mock_update_slots:
            self.s.set_synchronous_standby_names(CaseInsensitiveSet(['postgres-1', 'postgres-2']), 1)
        mock_update_slots.assert_called_once_with(CaseInsensitiveSet(['postgres-1', 'postgres-2']), 1)
        self.assertEqual(self.p.config._server_parameters.get('synchronous_standby_names'),
                         'ANY 1 ("postgres-1","postgres-2")')

    def test_set_sync_standby_restores_slots_after_feature_toggled_off(self):
        # Regression: manage_synchronized_standby_slots is toggled off "in the background" (e.g. via
        # a dynamic configuration reload) and the next synchronous_standby_names update is triggered
        # by an unrelated transition (not a dedicated toggle check). The disabled state must still be
        # picked up and the user-configured value (or lack thereof) restored - see update_synchronized
        # _standby_slots in patroni/postgresql/slots.py for where this is actually detected.
        self.p._major_version = 170000
        self.cluster.config.data['synchronous_mode'] = True
        self.cluster.config.data['manage_synchronized_standby_slots'] = True
        global_config.update(self.cluster)

        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1']))
        self.assertEqual(self.p.config._server_parameters.get('synchronized_standby_slots'), 'n1')

        # Feature toggled off without going through a dedicated toggle-check call site.
        self.p.config._config['parameters'] = {'synchronized_standby_slots': 'user_slot'}
        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=False)):
            self.s.set_synchronous_standby_names(CaseInsensitiveSet(['n1', 'n2']))
        self.assertEqual(self.p.config._server_parameters.get('synchronized_standby_slots'), 'user_slot')

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_do_not_prick_yourself(self):
        self.p.name = self.leadermem.name
        cluster = Cluster(True, None, self.leader, 0, [self.me, self.other, self.leadermem], None,
                          SyncState(0, self.me.name, self.leadermem.name, 0), None, None, None)

        pg_stat_replication = [
            {'pid': 100, 'application_name': self.leadermem.name, 'sync_state': 'sync', 'flush_lsn': 1},
            {'pid': 101, 'application_name': self.me.name, 'sync_state': 'async', 'flush_lsn': 2},
            {'pid': 102, 'application_name': self.other.name, 'sync_state': 'async', 'flush_lsn': 2}]

        # Faulty case, application_name of the current primary is in synchronous_standby_names and in
        # the pg_stat_replication. We need to check that primary is not selected as the synchronous node.
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=[self.leadermem.name,
                                                                              'on', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('priority', 1, CaseInsensitiveSet([self.leadermem.name]),
                                                             CaseInsensitiveSet(), CaseInsensitiveSet([self.me.name])))

    @patch.object(Postgresql, 'last_operation', Mock(return_value=1))
    def test_current_state_multisite(self):
        me = Member(0, 'leader', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5434/postgres',
                                      'state': PostgresqlState.RUNNING, 'site': 'dc1'})
        leader = Leader(-1, 28, me)
        local = Member(0, 'one', 28, {'xlog_location': 100, 'state': PostgresqlState.RUNNING,
                                      'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5435/postgres',
                                      'site': 'dc1'})
        remote = Member(0, 'another', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                           'state': PostgresqlState.RUNNING, 'site': 'dc2',
                                           'tags': {'sync_priority': 2}})
        pg_stat_replication = [
            {'pid': 101, 'application_name': remote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 102, 'application_name': local.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1}]

        self.s._postgresql._site = 'dc1'

        # local_only
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'local_only',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster),
                             ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(), CaseInsensitiveSet([local.name])))

        # prefer_local
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_local',
                                   'synchronous_node_count': 2}, 1)
        # with no local nodes
        cluster = Cluster(True, config, leader, Status.empty(), [me, remote], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([remote.name])))
        # with a local node
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)
        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([local.name, remote.name])))

        # remote_only
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'remote_only',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([remote.name])))

        # prefer_remote
        # add one local with a higher sync priority
        anotherlocal = Member(0, 'anotherlocal', 28,
                              {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                               'state': PostgresqlState.RUNNING, 'site': 'dc1', 'tags': {'sync_priority': 3}})
        pg_stat_replication.append({'pid': 103, 'application_name': anotherlocal.name, 'sync_state': 'async',
                                    'flush_lsn': 1, 'replay_lsn': 1})
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_remote',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote, anotherlocal], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([remote.name, anotherlocal.name])))

        # prefer_remote
        # not enough remote, one is lagging over maximum_lag_on_syncnode
        pg_stat_replication = [
            {'pid': 101, 'application_name': remote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 102, 'application_name': local.name, 'sync_state': 'async', 'flush_lsn': 3, 'replay_lsn': 3},
            {'pid': 103, 'application_name': anotherlocal.name, 'sync_state': 'async', 'flush_lsn': 3, 'replay_lsn': 3}
        ]
        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]), \
                patch.object(global_config.__class__, 'maximum_lag_on_syncnode', PropertyMock(return_value=1)):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([local.name, anotherlocal.name])))

        # prefer_local must not use a lagging remote replica as a fallback
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_local',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        pg_stat_replication = [
            {'pid': 101, 'application_name': remote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 102, 'application_name': local.name, 'sync_state': 'async', 'flush_lsn': 3, 'replay_lsn': 3}
        ]
        global_config.update(cluster)
        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]), \
                patch.object(global_config.__class__, 'maximum_lag_on_syncnode', PropertyMock(return_value=1)):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([local.name])))

        # balanced
        diffremote = Member(0, 'onemore', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                               'state': PostgresqlState.RUNNING, 'site': 'dc3'})
        nosite = Member(0, 'nosite', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                          'state': PostgresqlState.RUNNING})
        pg_stat_replication = [
            {'pid': 101, 'application_name': remote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 102, 'application_name': local.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 103, 'application_name': anotherlocal.name, 'sync_state': 'async', 'flush_lsn': 1,
             'replay_lsn': 1},
            {'pid': 103, 'application_name': diffremote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 104, 'application_name': nosite.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1}
        ]
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'balanced',
                                   'synchronous_node_count': 4}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote, anotherlocal, diffremote, nosite],
                          None, SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([remote.name, diffremote.name,
                                                                                 anotherlocal.name, local.name])))

        # prefer_local must not use a replica without a site as a fallback
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_local',
                                   'synchronous_node_count': 5}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote, anotherlocal, diffremote, nosite],
                          None, SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([anotherlocal.name, local.name,
                                                                                 remote.name, diffremote.name])))

        # prefer_remote must not treat a replica without a site as remote
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_remote',
                                   'synchronous_node_count': 5}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote, anotherlocal, diffremote, nosite],
                          None, SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([remote.name, diffremote.name,
                                                                                 anotherlocal.name, local.name])))

        # any
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'any',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, leader, Status.empty(), [me, local, remote, anotherlocal], None,
                          SyncState(0, me.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get", side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster), ('off', 0, CaseInsensitiveSet(), CaseInsensitiveSet(),
                                                             CaseInsensitiveSet([anotherlocal.name, remote.name])))

        # In quorum mode, balanced selection keeps promotable replicas ahead of nofailover replicas.
        self.p._site = 'dc1'
        leader = Member(0, 'leader', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc1'})
        local = Member(0, 'local', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc1'})
        remote = Member(0, 'remote', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2',
                                          'tags': {'nofailover': True}})
        config = ClusterConfig(1, {'synchronous_mode': 'quorum', 'synchronous_cross_site': 'balanced',
                                   'synchronous_node_count': 1}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, local, remote], None,
                          SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)
        pg_stat_replication = [
            {'pid': 100, 'application_name': remote.name, 'sync_state': 'quorum', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 101, 'application_name': local.name, 'sync_state': 'quorum', 'flush_lsn': 1, 'replay_lsn': 1}]

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            state = self.s.current_state(cluster)

        self.assertEqual(state.active, CaseInsensitiveSet([local.name]))

        # In priority mode, balanced also picks a promotable local replica over a nofailover remote one
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'balanced',
                                   'synchronous_node_count': 1}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, local, remote], None,
                          SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)
        pg_stat_replication = [
            {'pid': 100, 'application_name': remote.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 101, 'application_name': local.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1}]

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([local.name]))

        # and so does prefer_remote
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'prefer_remote',
                                   'synchronous_node_count': 1}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, local, remote], None,
                          SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([local.name]))

        # In quorum mode, prefer_local adds only one remote replica when the local replica is nofailover
        local_nf = Member(0, 'local_nf', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc1',
                                              'tags': {'nofailover': True}})
        remote1 = Member(0, 'remote1', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2'})
        remote2 = Member(0, 'remote2', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2'})
        config = ClusterConfig(1, {'synchronous_mode': 'quorum', 'synchronous_cross_site': 'prefer_local',
                                   'synchronous_node_count': 1}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, local_nf, remote1, remote2],
                          None, SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)
        pg_stat_replication = [
            {'pid': 102, 'application_name': local_nf.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 103, 'application_name': remote1.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 2},
            {'pid': 104, 'application_name': remote2.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1}]

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([remote1.name]))

        # balanced keeps the current synchronous standby when a replica from another remote site connects
        a_dc2 = Member(0, 'a_dc2', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2'})
        b_dc3 = Member(0, 'b_dc3', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc3'})
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'balanced',
                                   'synchronous_node_count': 1}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, a_dc2, b_dc3], None,
                          SyncState(0, leader.name, b_dc3.name, 0), None, None, None)
        global_config.update(cluster)
        pg_stat_replication = [
            {'pid': 102, 'application_name': a_dc2.name, 'sync_state': 'async', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 103, 'application_name': b_dc3.name, 'sync_state': 'sync', 'flush_lsn': 1, 'replay_lsn': 1}]

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=[b_dc3.name, 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([b_dc3.name]))

        # and picks the remote site whose replica has a higher sync_priority
        b_dc3 = Member(0, 'b_dc3', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc3',
                                        'tags': {'sync_priority': 5}})
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, a_dc2, b_dc3], None,
                          SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)
        pg_stat_replication[1]['sync_state'] = 'async'

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([b_dc3.name]))

        # balanced replaces a lagging synchronous standby with a healthy replica of the same site
        b1 = Member(0, 'b1', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2'})
        b2 = Member(0, 'b2', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc2'})
        c1 = Member(0, 'c1', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc3'})
        c2 = Member(0, 'c2', 28, {'state': PostgresqlState.RUNNING, 'site': 'dc3'})
        config = ClusterConfig(1, {'synchronous_mode': True, 'synchronous_cross_site': 'balanced',
                                   'synchronous_node_count': 2}, 1)
        cluster = Cluster(True, config, Leader(-1, 28, leader), Status.empty(), [leader, b1, b2, c1, c2], None,
                          SyncState(0, leader.name, None, 0), None, None, None)
        global_config.update(cluster)
        # without the lag check the round-robin order would be b1, c1, b2, c2
        pg_stat_replication = [
            {'pid': 105, 'application_name': b1.name, 'sync_state': 'sync', 'flush_lsn': 10, 'replay_lsn': 10},
            {'pid': 106, 'application_name': c1.name, 'sync_state': 'sync', 'flush_lsn': 1, 'replay_lsn': 1},
            {'pid': 107, 'application_name': b2.name, 'sync_state': 'async', 'flush_lsn': 10, 'replay_lsn': 10},
            {'pid': 108, 'application_name': c2.name, 'sync_state': 'async', 'flush_lsn': 10, 'replay_lsn': 10}]

        with patch.object(Postgresql, "_cluster_info_state_get",
                          side_effect=['', 'remote_apply', pg_stat_replication]), \
                patch.object(global_config.__class__, 'maximum_lag_on_syncnode', PropertyMock(return_value=5)):
            self.assertEqual(self.s.current_state(cluster).active, CaseInsensitiveSet([b1.name, c2.name]))
