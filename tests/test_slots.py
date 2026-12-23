import os
import unittest

from threading import Thread
from unittest import mock
from unittest.mock import Mock, patch, PropertyMock

import psutil

from patroni import global_config, psycopg
from patroni.dcs import Cluster, ClusterConfig, Member, Status, SyncState
from patroni.postgresql import Postgresql
from patroni.postgresql.config import ConfigHandler
from patroni.postgresql.misc import fsync_dir, PostgresqlRole, PostgresqlState
from patroni.postgresql.slots import SlotsAdvanceThread, SlotsHandler
from patroni.tags import Tags

from . import BaseTestPostgresql, MockCursor, psycopg_connect


class TestTags(Tags):

    @property
    def tags(self):
        return {}


@patch('subprocess.call', Mock(return_value=0))
@patch('patroni.psycopg.connect', psycopg_connect)
@patch.object(Postgresql, 'is_running', Mock(return_value=True))
class TestSlotsHandler(BaseTestPostgresql):

    @patch('subprocess.call', Mock(return_value=0))
    @patch('subprocess.check_output', Mock(return_value=b'postgres (PostgreSQL) 19.0'))
    @patch('os.rename', Mock())
    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch.object(Thread, 'start', Mock())
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=170000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    def setUp(self):
        super(TestSlotsHandler, self).setUp()
        self.s = self.p.slots_handler
        self.p.start()
        config = ClusterConfig(1, {'slots': {'ls': {'database': 'a', 'plugin': 'b'}, 'ls2': None}}, 1)
        self.cluster = Cluster(True, config, self.leader, Status(0, {'ls': 12345, 'ls2': 12345}, [], None),
                               [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        global_config.update(self.cluster)
        self.tags = TestTags()

    def test_sync_replication_slots(self):
        config = ClusterConfig(1, {'slots': {'test_3': {'database': 'a', 'plugin': 'b'},
                                             'A': 0, 'ls': 0, 'b': {'type': 'logical', 'plugin': '1'}},
                                   'ignore_slots': [{'name': 'blabla'}]}, 1)
        cluster = Cluster(True, config, self.leader, Status(0, {'test_3': 10}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        global_config.update(cluster)
        with mock.patch('patroni.postgresql.Postgresql._query', Mock(side_effect=psycopg.OperationalError)):
            self.s.sync_replication_slots(cluster, self.tags)
        self.p.set_role(PostgresqlRole.STANDBY_LEADER)
        with patch.object(SlotsHandler, 'drop_replication_slot', Mock(return_value=(True, False))), \
                patch.object(global_config.__class__, 'is_standby_cluster', PropertyMock(return_value=True)), \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning:
            self.s.sync_replication_slots(cluster, self.tags)
            mock_warning.assert_called_once_with("Unable to drop replication slot '%s', slot is active", 'foobar')
        self.p.set_role(PostgresqlRole.REPLICA)
        with patch.object(Postgresql, 'is_primary', Mock(return_value=False)), \
                patch.object(global_config.__class__, 'is_paused', PropertyMock(return_value=True)), \
                patch.object(SlotsHandler, '_drop_replication_slot') as mock_drop:
            config.data['slots'].pop('ls')
            self.s.sync_replication_slots(cluster, self.tags)
            mock_drop.assert_not_called()
        self.p.set_role(PostgresqlRole.PRIMARY)
        with mock.patch('patroni.postgresql.Postgresql.role',
                        new_callable=PropertyMock(return_value=PostgresqlRole.REPLICA)):
            self.s.sync_replication_slots(cluster, self.tags)
        with patch('patroni.dcs.logger.error', new_callable=Mock()) as errorlog_mock:
            alias1 = Member(0, 'test-3', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres'})
            alias2 = Member(0, 'test.3', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres'})
            cluster.members.extend([alias1, alias2])
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(errorlog_mock.call_count, 5)
            ca = errorlog_mock.call_args_list[0][0][1]
            self.assertTrue("test-3" in ca, "non matching {0}".format(ca))
            self.assertTrue("test.3" in ca, "non matching {0}".format(ca))
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=90618)):
                self.s.sync_replication_slots(cluster, self.tags)
                self.p.set_role(PostgresqlRole.REPLICA)
                self.s.sync_replication_slots(cluster, self.tags)

        config = ClusterConfig(1, {'slots': {'ls': {'type': 'logical', 'plugin': 'b', 'database': 'a'}}}, 1)
        cluster = Cluster(True, config, self.leader,
                          Status(0, {'test_3': 10}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        global_config.update(cluster)
        with patch.object(Postgresql, 'is_primary', Mock(side_effect=[False, True])):
            # as replica
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertIn('ls', self.s._replication_slots)
            self.assertEqual(self.s._replication_slots['ls'],
                             {'type': 'logical', 'plugin': 'b', 'database': 'a', 'datoid': 5, 'catalog_xmin': 100,
                              'confirmed_flush_lsn': 500, 'failover': False, 'synced': False, 'wal_status': 'reserved'})
            # as primary
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertIn('ls', self.s._replication_slots)
            self.assertEqual(self.s._replication_slots['ls'],
                             {'type': 'logical', 'plugin': 'b', 'database': 'a', 'datoid': 5, 'catalog_xmin': 100,
                              'confirmed_flush_lsn': 500, 'failover': False, 'synced': False, 'wal_status': 'reserved'})

    def test_cascading_replica_sync_replication_slots(self):
        """Test sync with a cascading replica so physical slots are present on a replica."""
        config = ClusterConfig(1, {'slots': {'ls': {'database': 'a', 'plugin': 'b'}}}, 1)
        cascading_replica = Member(0, 'test-2', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'postgresql0'}
        })
        cluster = Cluster(True, config, self.leader, Status(0, {'ls': 10}, [], None),
                          [self.me, self.other, self.leadermem, cascading_replica], None, SyncState.empty(), None, None)
        self.p.set_role(PostgresqlRole.REPLICA)
        with patch.object(Postgresql, '_query') as mock_query, \
                patch.object(Postgresql, 'is_primary', Mock(return_value=False)):
            mock_query.return_value = [('ls', 'logical', 104, 'b', 'a', 5, 12345, 105)]
            ret = self.s.sync_replication_slots(cluster, self.tags)
        self.assertEqual(ret, [])

    def test_logical_switchover_slots_query(self):
        query = self.s.logical_switchover_slots_query()
        self.assertIn("slot_type = 'logical'", query)
        self.assertIn('row_to_json', query)
        self.assertNotIn('pg_stat_activity', query)
        senders = self.s.logical_switchover_slots_query(walsenders_only=True)
        self.assertIn("a.backend_type = 'walsender'", senders)
        self.assertIn('a.datid = datoid', senders)
        self.assertIn('NOT pg_catalog.pg_is_in_recovery()', senders)

    def test_logical_slot_is_valid(self):
        slot = {'temporary': False, 'catalog_xmin': '100', 'restart_lsn': '0/64',
                'confirmed_flush_lsn': '0/C8', 'wal_status': 'reserved', 'invalidation_reason': None}
        self.assertTrue(self.s.logical_slot_is_valid(slot, 170000))
        for key, value in (('temporary', True), ('catalog_xmin', None), ('restart_lsn', None),
                           ('confirmed_flush_lsn', None), ('wal_status', 'lost'),
                           ('wal_status', 'unreserved'), ('invalidation_reason', 'rows_removed'),
                           ('conflicting', True)):
            with self.subTest(key=key, value=value):
                self.assertFalse(self.s.logical_slot_is_valid(dict(slot, **{key: value}), 170000))
        self.assertTrue(self.s.logical_slot_is_valid(dict(slot, wal_status=None), 110000))

    def test_logical_walsenders(self):
        slot = {'slot_name': 'ls', 'active_pid': 123, 'temporary': False, 'catalog_xmin': '100',
                'restart_lsn': '0/64', 'confirmed_flush_lsn': '0/C8', 'wal_status': 'reserved',
                'database': 'a', 'plugin': 'b', 'failover': False}
        process = Mock()
        process.create_time.return_value = 1000
        with patch.object(self.s, '_query', return_value=[(slot,)]) as query, \
                patch('patroni.postgresql.slots.psutil.Process', return_value=process):
            slots = self.s.logical_walsenders()
            self.assertEqual(slots['ls']['active_pid'], 123)
            self.assertEqual(slots['ls']['create_time'], 1000)
            self.assertEqual(query.call_count, 1)
            self.assertIn("a.backend_type = 'walsender'", query.call_args[0][0])
            self.assertIn('a.datid = datoid', query.call_args[0][0])

            query.side_effect = [[(slot,)], [(dict(slot, active_pid=124),)]]
            slots = self.s.logical_walsenders()
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))

            query.side_effect = None
            process.create_time.side_effect = psutil.NoSuchProcess(123)
            self.assertFalse(self.s.logical_walsenders())

            other = dict(slot, slot_name='other', active_pid=124)
            process.create_time.side_effect = [1000, psutil.AccessDenied(124)]
            query.return_value = [(slot,), (other,)]
            self.assertFalse(self.s.logical_walsenders())

            process.create_time.side_effect = None
            query.side_effect = [[(slot,)], [(slot,), (other,)]]
            slots = self.s.logical_walsenders()
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))

            query.side_effect = None
            query.return_value = [(slot,)]
            process.create_time.side_effect = [1000, 1000.5]
            slots = self.s.logical_walsenders()
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))

            process.create_time.side_effect = None
            slots = self.s.logical_walsenders()
            self.assertTrue(self.s.logical_walsenders_unchanged(slots))
            process.create_time.side_effect = psutil.NoSuchProcess(123)
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))
            process.create_time.side_effect = None
            query.return_value = [(dict(slot, temporary=True),)]
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))
            query.return_value = [(slot,)]
            slots['ls'].pop('create_time')
            self.assertFalse(self.s.logical_walsenders_unchanged(slots))

            query.return_value = [(dict(slot, active_pid=None),)]
            self.assertFalse(self.s.logical_walsenders())
            query.side_effect = Exception('query failed')
            self.assertFalse(self.s.logical_walsenders())

    def test_logical_slots_ready_on_replica(self):
        slot = {'slot_name': 'ls', 'active_pid': None, 'temporary': False, 'catalog_xmin': '100',
                'restart_lsn': '0/64', 'confirmed_flush_lsn': '0/C8', 'wal_status': 'reserved',
                'database': 'a', 'plugin': 'b', 'failover': False, 'synced': False}
        with patch('patroni.postgresql.slots.get_connection_cursor') as connect, \
                patch.object(self.s, '_query') as query:
            cur = connect.return_value.__enter__.return_value
            metadata = (True, 170005, self.p.sysid, self.p.get_primary_timeline())
            cur.fetchone.return_value = metadata
            cur.__iter__.side_effect = lambda: iter([(slot,)])
            self.assertTrue(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': slot}, ['ls']))
            query.assert_not_called()
            for ready in ([], ['other']):
                self.assertFalse(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': slot}, ready))

            unconfigured = dict(slot, slot_name='unconfigured')
            cur.__iter__.side_effect = lambda: iter([(unconfigured,)])
            self.assertFalse(self.s.logical_slots_ready_on_replica(
                self.cluster, self.other, {'unconfigured': unconfigured}, ['unconfigured']))
            cur.__iter__.side_effect = lambda: iter([(slot,)])

            native = dict(slot, failover=True, synced=True)
            cur.__iter__.side_effect = lambda: iter([(native,)])
            self.assertTrue(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': native}, []))
            for key, value in (('synced', False), ('temporary', True), ('wal_status', 'lost'),
                               ('invalidation_reason', 'rows_removed'), ('plugin', 'different'),
                               ('datoid', 42), ('two_phase', True), ('active_pid', 123),
                               ('confirmed_flush_lsn', '0/C9')):
                cur.__iter__.side_effect = lambda key=key, value=value: iter([(dict(native, **{key: value}),)])
                self.assertFalse(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': native}, []))
            cur.__iter__.side_effect = lambda: iter([])
            self.assertFalse(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': native}, []))
            cur.__iter__.side_effect = lambda: iter([(native,)])
            for metadata_change in ((False, *metadata[1:]), (True, 160005, *metadata[2:]),
                                    (True, 170005, 'different', *metadata[3:]),
                                    (*metadata[:3], None)):
                cur.fetchone.return_value = metadata_change
                self.assertFalse(self.s.logical_slots_ready_on_replica(self.cluster, self.other, {'ls': native}, []))

    def test_ready_logical_slots(self):
        self.s._replication_slots = {'ready': {'type': 'logical'}, 'pending': {'type': 'logical'},
                                     'native': {'type': 'logical', 'failover': True}, 'phys': {'type': 'physical'}}
        self.s._logical_slots_processing_queue = {'pending': None}
        self.s._force_readiness_check = False
        self.assertEqual(self.s.ready_logical_slots, ['ready'])
        self.s._force_readiness_check = True
        self.assertEqual(self.s.ready_logical_slots, [])

    def test_process_permanent_slots(self):
        config = ClusterConfig(1, {'slots': {'ls': {'database': 'a', 'plugin': 'b'}, 'blabla': {'type': 'physical'}},
                                   'ignore_slots': [{'name': 'blabla'}]}, 1)
        cluster = Cluster(True, config, self.leader, Status.empty(), [self.me, self.other, self.leadermem],
                          None, SyncState.empty(), None, None)
        global_config.update(cluster)

        self.s.sync_replication_slots(cluster, self.tags)
        with patch.object(Postgresql, '_query') as mock_query:
            self.p.reset_cluster_info_state(None)
            mock_query.return_value = [(
                1, 0, 0, 0, 0, 0, 0, 0, 0, 0, None, None,
                [{"slot_name": "ls", "type": "logical", "datoid": 5, "plugin": "b", "xmin": 105,
                  "confirmed_flush_lsn": 12345, "catalog_xmin": 105, "restart_lsn": 12344, 'wal_status': 'reserved'},
                 {"slot_name": "blabla", "type": "physical", "datoid": None, "plugin": None, "xmin": 105,
                  "confirmed_flush_lsn": None, "catalog_xmin": 105, "restart_lsn": 12344, 'wal_status': 'reserved'}])]
            self.assertEqual(self.p.slots(), {'ls': 12345, 'blabla': 12344, 'postgresql0': 0})

            self.p.reset_cluster_info_state(None)
            mock_query.return_value = [(
                1, 0, 0, 0, 0, 0, 0, 0, 0, 0, None, None,
                [{"slot_name": "ls", "type": "logical", "datoid": 6, "plugin": "b", "xmin": 105,
                  "confirmed_flush_lsn": 12345, "catalog_xmin": 105, 'wal_status': 'reserved'}])]
            self.assertEqual(self.p.slots(), {'postgresql0': 0})

    def test_nostream_slot_processing(self):
        config = ClusterConfig(
            1, {'slots': {'foo': {'type': 'logical', 'database': 'a', 'plugin': 'b'}, 'bar': {'type': 'physical'}}}, 1)
        nostream_node = Member(0, 'test-2', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'nostream': 'True'},
            'xlog_location': 10,
        })
        cascade_node = Member(0, 'test-3', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'test-2'},
            'xlog_location': 98
        })
        stream_node = Member(0, 'test-4', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'xlog_location': 99})
        cluster = Cluster(
            True, config, self.leader, Status(100, {'leader': 99, 'test_2': 98, 'test_3': 97, 'test_4': 98}, [], None),
            [self.leadermem, nostream_node, cascade_node, stream_node], None, SyncState.empty(), None, None)
        global_config.update(cluster)

        # sanity for primary
        self.p.name = self.leadermem.name
        self.assertEqual(
            cluster._get_permanent_slots(self.p, self.leadermem, PostgresqlRole.PRIMARY),
            {'foo': {'type': 'logical', 'database': 'a', 'plugin': 'b'}, 'bar': {'type': 'physical'}})
        self.assertEqual(
            cluster._get_members_slots(self.p.name, PostgresqlRole.PRIMARY, False, True),
            {'test_3': {'type': 'physical', 'lsn': 98, 'expected_active': False},
             'test_4': {'type': 'physical', 'lsn': 98, 'expected_active': True}})

        # nostream node must not have slot on primary
        self.p.name = nostream_node.name
        # permanent logical slots are not allowed on nostream node
        self.assertEqual(
            cluster._get_permanent_slots(self.p, nostream_node, PostgresqlRole.REPLICA),
            {'bar': {'type': 'physical'}})
        self.assertEqual(
            cluster.get_slot_name_on_primary(self.p.name, nostream_node),
            None)

        # check cascade member-slot existence on nostream node
        self.assertEqual(
            cluster._get_members_slots(nostream_node.name, PostgresqlRole.REPLICA, False, True),
            {'leader': {'type': 'physical', 'lsn': 99, 'expected_active': False},
             'test_3': {'type': 'physical', 'lsn': 98, 'expected_active': True},
             'test_4': {'type': 'physical', 'lsn': 98, 'expected_active': False}})

        # cascade also does not entitled to have logical slot on itself ...
        self.p.name = cascade_node.name
        self.assertEqual(
            cluster._get_permanent_slots(self.p, cascade_node, PostgresqlRole.REPLICA),
            {'bar': {'type': 'physical'}})
        # ... and member-slot on primary
        self.assertEqual(
            cluster.get_slot_name_on_primary(self.p.name, cascade_node),
            None)

        # simple replica must have every permanent slot ...
        self.p.name = stream_node.name
        self.assertEqual(
            cluster._get_permanent_slots(self.p, stream_node, PostgresqlRole.REPLICA),
            {'foo': {'type': 'logical', 'database': 'a', 'plugin': 'b'}, 'bar': {'type': 'physical'}})
        # ... and member-slot on primary
        self.assertEqual(
            cluster.get_slot_name_on_primary(self.p.name, stream_node),
            'test_4')

    def test_get_slot_name_on_primary(self):
        node1 = Member(0, 'node1', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'node2'}
        })
        node2 = Member(0, 'node2', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'node1'}
        })
        cluster = Cluster(True, None, self.leader, Status.empty(), [self.leadermem, node1, node2],
                          None, SyncState.empty(), None, None)
        self.assertIsNone(cluster.get_slot_name_on_primary('node1', node1))

    def test_should_enforce_hot_standby_feedback(self):
        node1 = Member(0, 'postgresql0', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'postgresql1'}
        })
        node2 = Member(0, 'postgresql1', 28, {
            'state': PostgresqlState.RUNNING, 'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
            'tags': {'replicatefrom': 'postgresql0'}
        })
        cluster = Cluster(True, None, self.leader, Status.empty(), [self.leadermem, node1, node2],
                          None, SyncState.empty(), None, None)
        self.assertFalse(cluster.should_enforce_hot_standby_feedback(self.p, node1))

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    def test__ensure_logical_slots_replica(self):
        self.p.set_role(PostgresqlRole.REPLICA)

        self.cluster.status.slots['ls'] = 800
        with patch.object(SlotsHandler, 'check_logical_slots_readiness', Mock(return_value=False)):
            self.assertEqual(self.s.sync_replication_slots(self.cluster, self.tags), [])

        with patch.object(SlotsHandler, '_query', Mock(return_value=[('ls', 'logical', 1, 499, 'b',
                                                                      'a', 5, 100, 500, 'reserved', False, False)])), \
                patch.object(MockCursor, 'execute', Mock(side_effect=psycopg.OperationalError)), \
                patch.object(SlotsAdvanceThread, 'schedule') as advance_mock:
            advance_mock.return_value = (True, ['ls'])
            # copy invalidated slot
            with patch.object(psycopg.OperationalError, 'diag') as mock_diag:
                type(mock_diag).sqlstate = PropertyMock(return_value='58P01')
                self.assertEqual(self.s.sync_replication_slots(self.cluster, self.tags), ['ls'])
            # advance slots based on the replay lsn value
            with patch.object(Postgresql, 'replay_lsn', Mock(side_effect=[200, 700, 900])):
                self.s.sync_replication_slots(self.cluster, self.tags)
                advance_mock.assert_called_with(dict())
                self.s.sync_replication_slots(self.cluster, self.tags)
                advance_mock.assert_called_with({'a': {'ls': 700}})
                self.s.sync_replication_slots(self.cluster, self.tags)
                advance_mock.assert_called_with({'a': {'ls': 800}})

        self.cluster.status.slots['ls'] = 'a'
        self.assertEqual(self.s.sync_replication_slots(self.cluster, self.tags), [])

        self.cluster.config.data['slots']['ls']['database'] = 'b'
        self.cluster.status.slots['ls'] = '500'
        with patch.object(MockCursor, 'rowcount', PropertyMock(return_value=1), create=True):
            self.assertEqual(self.s.sync_replication_slots(self.cluster, self.tags), ['ls'])

    def test_copy_logical_slots(self):
        self.cluster.config.data['slots']['ls']['database'] = 'b'
        with patch('patroni.psycopg.connect', Mock(side_effect=psycopg_connect)) as mock_connect:
            self.s.copy_logical_slots(self.cluster, self.tags, ['ls'])
        self.assertEqual(mock_connect.call_args[1]['keepalives_idle'], 20)
        with patch.object(MockCursor, 'execute', Mock(side_effect=psycopg.OperationalError)):
            self.s.copy_logical_slots(self.cluster, self.tags, ['foo'])
        with patch.object(Cluster, 'leader', PropertyMock(return_value=None)):
            self.s.copy_logical_slots(self.cluster, self.tags, ['foo'])

    @patch.object(Postgresql, 'stop', Mock(return_value=True))
    @patch.object(Postgresql, 'start', Mock(return_value=True))
    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    def test_check_logical_slots_readiness(self):
        self.s.copy_logical_slots(self.cluster, self.tags, ['ls'])
        with patch.object(MockCursor, '__iter__', Mock(return_value=iter([('postgresql0', None)]))), \
                patch.object(MockCursor, 'fetchall', Mock(side_effect=Exception)):
            self.assertFalse(self.s.check_logical_slots_readiness(self.cluster, self.tags))
        with patch.object(MockCursor, '__iter__', Mock(return_value=iter([('postgresql0', None)]))), \
                patch.object(MockCursor, 'fetchall', Mock(return_value=[(False,)])):
            self.assertFalse(self.s.check_logical_slots_readiness(self.cluster, self.tags))
        with patch.object(MockCursor, '__iter__', Mock(return_value=iter([('ls', 100)]))):
            self.s.check_logical_slots_readiness(self.cluster, self.tags)

    @patch.object(Postgresql, 'stop', Mock(return_value=True))
    @patch.object(Postgresql, 'start', Mock(return_value=True))
    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    def test_on_promote(self):
        self.s._advance.schedule({'foo': {'bar': 100}})
        self.s.copy_logical_slots(self.cluster, self.tags, ['ls'])
        self.s.on_promote()

    @unittest.skipIf(os.name == 'nt', "Windows not supported")
    @patch('os.open', Mock())
    @patch('os.close', Mock())
    @patch('os.fsync', Mock(side_effect=OSError))
    def test_fsync_dir(self):
        self.assertRaises(OSError, fsync_dir, 'foo')

    def test_slots_advance_thread(self):
        with patch.object(MockCursor, 'execute', Mock(side_effect=psycopg.OperationalError)), \
                patch.object(psycopg.OperationalError, 'diag') as mock_diag:
            for err in ('58P01', '55000'):
                type(mock_diag).sqlstate = PropertyMock(return_value=err)
                self.s._advance.schedule({'foo': {'bar': 100}})
                self.s._advance.sync_slots()
                self.assertEqual(self.s._advance._copy_slots, ["bar"])
                # we don't want to make attempts to advance slots that are to be copied
                self.s._advance.schedule({'foo': {'bar': 101}})
                self.assertEqual(self.s._advance._scheduled, {})
                self.s._advance.clean()

        with patch.object(SlotsAdvanceThread, 'sync_slots', Mock(side_effect=Exception)):
            self.s._advance._condition.wait = Mock()
            self.assertRaises(Exception, self.s._advance.run)

        with patch.object(SlotsHandler, 'get_local_connection_cursor', Mock(side_effect=Exception)):
            self.s._advance.schedule({'foo': {'bar': 100}})
            self.s._advance.sync_slots()

    def test_advance_physical_primary(self):
        self.p.name = self.me.name
        config = ClusterConfig(1, {'member_slots_ttl': 0, 'slots': {'test_1': {'type': 'physical'}}}, 1)
        cluster = Cluster(True, config, self.leader, Status(0, {}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        self.other.data['xlog_location'] = 12346
        global_config.update(cluster)

        # Should advance permanent physical slot on the primary for a node that is cascading from the other node
        with patch.object(SlotsHandler, '_query',
                          Mock(side_effect=[[('test_1', 'physical', None, 12345, None, None,
                                              None, None, None, 'reserved')], Exception])) as mock_query, \
                patch('patroni.postgresql.slots.logger.error') as mock_error:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(mock_query.call_args[0],
                             ("SELECT pg_catalog.pg_replication_slot_advance(%s, %s)", "test_1", '0/303A'))
            self.assertEqual(mock_error.call_args[0][0],
                             "Error while advancing replication slot %s to position '%s': %r")

        # Should drop permanent physical slot on the primary for a node
        # that is cascading from the other node if given slot has xmin set
        with patch.object(SlotsHandler, '_query',
                          Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                              None, None, None, 'reserved')], Exception])) as mock_query:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertTrue(mock_query.call_args[0][0].startswith('WITH slots AS (SELECT slot_name, active'))

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, 'role', PropertyMock(return_value=PostgresqlRole.REPLICA))
    def test_advance_physical_slots(self):
        config = ClusterConfig(1, {'slots': {'blabla': {'type': 'physical'}, 'leader': None}}, 1)
        cluster = Cluster(True, config, self.leader, Status(0, {'blabla': 12346}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        global_config.update(cluster)
        self.s.sync_replication_slots(cluster, self.tags)

        with patch.object(SlotsHandler, '_query',
                          Mock(side_effect=[[('blabla', 'physical', None, 12345, None, None,
                                              None, None, None, 'reserved')], Exception])) as mock_query, \
                patch('patroni.postgresql.slots.logger.error') as mock_error:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(mock_query.call_args[0],
                             ("SELECT pg_catalog.pg_replication_slot_advance(%s, %s)", "blabla", '0/303A'))
            self.assertEqual(mock_error.call_args[0][0],
                             "Error while advancing replication slot %s to position '%s': %r")

        with patch.object(SlotsHandler, '_query', Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                                                      None, None, None, 'reserved')], Exception])), \
                patch.object(SlotsHandler, '_drop_replication_slot', Mock(return_value=(True))):
            self.s.sync_replication_slots(cluster, self.tags)

        with patch.object(SlotsHandler, '_query', Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                                                      None, None, None, 'reserved')], Exception])), \
                patch.object(SlotsHandler, 'drop_replication_slot', Mock(return_value=(True, False))), \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(mock_warning.call_args_list[-1][0],
                             ("Unable to drop replication slot '%s', slot is active", 'test_1'))

        with patch.object(SlotsHandler, '_query', Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                                                      None, None, None, 'reserved')], Exception])), \
                patch.object(SlotsHandler, '_drop_replication_slot', Mock(return_value=(False))):
            self.s.sync_replication_slots(cluster, self.tags)

        with patch.object(SlotsHandler, '_query', Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                                                      None, None, None, 'reserved')], Exception])), \
                patch.object(Cluster, 'is_unlocked', Mock(return_value=True)), \
                patch.object(SlotsHandler, '_drop_replication_slot') as mock_drop:
            self.s.sync_replication_slots(cluster, self.tags)
            mock_drop.assert_not_called()

        # If the slot has no restart_lsn, we should not try to advance it, and only warn the user that this is not an
        # expected situation.
        with patch.object(SlotsHandler, '_query',
                          Mock(side_effect=[[('blabla', 'physical', None, None, None, None,
                                              None, None, None, 'reserved')], Exception])) as mock_query, \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning, \
                patch.object(SlotsHandler, '_drop_replication_slot') as mock_drop:
            self.s.sync_replication_slots(cluster, self.tags)
            for mock_call in mock_query.call_args_list:
                self.assertNotIn("pg_catalog.pg_replication_slot_advance", mock_call[0][0])
            self.assertEqual(mock_warning.call_args[0][0],
                             'Dropping physical replication slot %s because it has no restart_lsn. '
                             'This slot was probably not created by Patroni, but by an external agent.')
            self.assertEqual(mock_warning.call_args[0][1], 'blabla')
            mock_drop.assert_called_once_with('blabla')

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, 'role', PropertyMock(return_value=PostgresqlRole.REPLICA))
    @patch.object(TestTags, 'tags', PropertyMock(return_value={'nofailover': True}))
    def test_slots_nofailover_tag(self):
        self.p.name = self.leadermem.name
        cluster = Cluster(True, ClusterConfig(1, {}, 1), self.leader,
                          Status(0, {}, [self.leadermem.name, self.other.name, self.me.name], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        global_config.update(cluster)
        with patch.object(SlotsHandler, '_query',
                          Mock(side_effect=[[('test_1', 'physical', 1, 12345, None, None,
                                              None, None, None, 'reserved')], Exception])) as mock_query:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertTrue(mock_query.call_args[0][0].startswith('SELECT slot_name, slot_type AS type, xmin, '))

    def test__drop_replication_slot(self):
        """Test the :meth:~SlotsHandler._drop_replication_slot` method."""
        # Should log info and remove the slot from the list when the slot is dropped
        self.s._replication_slots['testslot'] = {'type': 'physical'}
        self.s._schedule_load_slots = False
        with patch.object(self.s, 'drop_replication_slot', return_value=(False, True)) as mock_drop, \
                patch('patroni.postgresql.slots.logger.info') as mock_info, \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning, \
                patch('patroni.postgresql.slots.logger.error') as mock_error:
            self.s._drop_replication_slot('testslot')
            mock_drop.assert_called_once_with('testslot')
            mock_info.assert_called_once_with("Dropped replication slot '%s'", 'testslot')
            mock_warning.assert_not_called()
            mock_error.assert_not_called()
            self.assertFalse(self.s._schedule_load_slots)
            self.assertNotIn('testslot', self.s._replication_slots)

        # Should log warning and keep slot in the list when the slot is active and not dropped
        self.s._replication_slots['testslot'] = {'type': 'physical'}
        self.s._schedule_load_slots = False
        with patch.object(self.s, 'drop_replication_slot', return_value=(True, False)) as mock_drop, \
                patch('patroni.postgresql.slots.logger.info') as mock_info, \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning, \
                patch('patroni.postgresql.slots.logger.error') as mock_error:
            self.s._drop_replication_slot('testslot')
            mock_drop.assert_called_once_with('testslot')
            mock_info.assert_not_called()
            mock_warning.assert_called_once_with("Unable to drop replication slot '%s', slot is active", 'testslot')
            mock_error.assert_not_called()
            self.assertTrue(self.s._schedule_load_slots)
            self.assertIn('testslot', self.s._replication_slots)

        # Should log error and keep the slot in the list when the slot is not active and not dropped
        self.s._replication_slots['testslot'] = {'type': 'physical'}
        self.s._schedule_load_slots = False
        with patch.object(self.s, 'drop_replication_slot', return_value=(False, False)) as mock_drop, \
                patch('patroni.postgresql.slots.logger.info') as mock_info, \
                patch('patroni.postgresql.slots.logger.warning') as mock_warning, \
                patch('patroni.postgresql.slots.logger.error') as mock_error:
            self.s._drop_replication_slot('testslot')
            mock_drop.assert_called_once_with('testslot')
            mock_info.assert_not_called()
            mock_warning.assert_not_called()
            mock_error.assert_called_once_with("Failed to drop replication slot '%s'", 'testslot')
            self.assertTrue(self.s._schedule_load_slots)
            self.assertIn('testslot', self.s._replication_slots)

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=170000))
    @patch.object(Postgresql, '_query',
                  Mock(return_value=[('ls', 'logical', 1, 104, 'b', 'a', 5, 12345, 105, 'reserved', True, False)]))
    def test__drop_incorrect_failover_synced_slots(self):
        config = ClusterConfig(1, {}, 1)
        cluster = Cluster(True, config, self.leader, Status(0, {}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        with patch('patroni.postgresql.slots.logger.info') as mock_info:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(mock_info.call_args_list[0][0],
                             ("Trying to drop logical replication slot '%s' with failover=true and synced=false", 'ls'))

    def test_update_synchronized_standby_slots(self):
        """Test update_synchronized_standby_slots method."""
        # Test: PostgreSQL version < 17 - should return False
        with patch.object(Postgresql, 'major_version', 160000):
            self.assertFalse(self.s.update_synchronized_standby_slots({'node1', 'node2'}))

        # Test: Feature disabled - should return False
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=False)):
            self.assertFalse(self.s.update_synchronized_standby_slots({'node1', 'node2'}))

        # Test: Feature enabled - empty members clears the parameter (no-op when already absent)
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.assertFalse(self.s.update_synchronized_standby_slots(set()))
            self.assertNotIn('synchronized_standby_slots', self.p.config._server_parameters)

        # Test: Feature enabled - wildcard enables strict mode
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.assertTrue(self.s.update_synchronized_standby_slots({'*'}))

        # Test: Feature enabled - specific members sets the parameter
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.assertTrue(self.s.update_synchronized_standby_slots({'node1', 'node2'}))
            slots = self.p.config._server_parameters['synchronized_standby_slots']
            self.assertIn('node1', slots)
            self.assertIn('node2', slots)

        # Test: Feature enabled with reload - should trigger reload
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)), \
             patch.object(Postgresql, 'state', PropertyMock(return_value=PostgresqlState.RUNNING)), \
             patch.object(ConfigHandler, 'write_postgresql_conf', Mock()), \
             patch.object(Postgresql, 'reload', Mock()) as mock_reload:
            self.p.config._server_parameters.pop('synchronized_standby_slots', None)
            self.assertTrue(self.s.update_synchronized_standby_slots({'node3'}, reload=True))
            mock_reload.assert_called_once()

        # Regression: member names with characters that require quoting (e.g. dashes) must
        # be converted to valid slot names via slot_name_from_member_name and NOT contain
        # any quote_standby_name artefacts (e.g. u0034 from encoded double quotes).
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.p.config._server_parameters.pop('synchronized_standby_slots', None)
            self.assertTrue(self.s.update_synchronized_standby_slots({'postgres-1', 'postgres-2'}))
            slots = self.p.config._server_parameters['synchronized_standby_slots']
            self.assertEqual(set(slots.split(',')), {'postgres_1', 'postgres_2'})
            self.assertNotIn('u0034', slots)
            self.assertNotIn('-', slots)

        # Test: Feature toggled off - should restore the user-configured value regardless of
        # which sync_members are passed in, and regardless of the calling code path (this is
        # detected internally on every call, not just when a dedicated toggle check is made).
        self.s._last_manage_sync_slots_enabled = True
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=False)), \
             patch.object(ConfigHandler, 'synchronized_standby_slots', PropertyMock(return_value='user_slot')):
            self.assertTrue(self.s.update_synchronized_standby_slots({'node1'}))
            self.assertEqual(self.p.config._server_parameters.get('synchronized_standby_slots'), 'user_slot')
            self.assertFalse(self.s._last_manage_sync_slots_enabled)

        # Test: Feature toggled off with no user-configured value - should clear the parameter
        self.p.config._server_parameters['synchronized_standby_slots'] = 'stale_value'
        self.s._last_manage_sync_slots_enabled = True
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=False)), \
             patch.object(ConfigHandler, 'synchronized_standby_slots', PropertyMock(return_value=None)):
            self.assertTrue(self.s.update_synchronized_standby_slots(set()))
            self.assertNotIn('synchronized_standby_slots', self.p.config._server_parameters)

        # Test: synchronous_mode_strict - empty members with num >= 1 sets the strict placeholder,
        # mirroring the behaviour of synchronous_standby_names.
        self.s._last_manage_sync_slots_enabled = True
        with patch.object(Postgresql, 'major_version', 170000), \
             patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            self.p.config._server_parameters.pop('synchronized_standby_slots', None)
            self.assertTrue(self.s.update_synchronized_standby_slots(set(), num=1))
            self.assertEqual(self.p.config._server_parameters.get('synchronized_standby_slots'),
                             '__patroni_strict_sync_replica_placeholder__')

    def test_handle_manage_sync_slots_toggle(self):
        """Test the dedicated toggle handler used by the "no-op" Ha call paths."""
        # PostgreSQL < 17 - should be a no-op
        with patch.object(Postgresql, 'major_version', 160000), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots') as mock_update:
            self.s.handle_manage_sync_slots_toggle({'node1'})
            mock_update.assert_not_called()

        # Feature state unchanged since last seen - should not touch the slots
        self.s._last_manage_sync_slots_enabled = True
        with patch.object(Postgresql, 'major_version', 170000), \
                patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                             PropertyMock(return_value=True)), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots') as mock_update:
            self.s.handle_manage_sync_slots_toggle({'node1'})
            mock_update.assert_not_called()

        # Feature state toggled - should forward the update (including num) with reload=True
        self.s._last_manage_sync_slots_enabled = False
        with patch.object(Postgresql, 'major_version', 170000), \
                patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                             PropertyMock(return_value=True)), \
                patch.object(SlotsHandler, 'update_synchronized_standby_slots') as mock_update:
            self.s.handle_manage_sync_slots_toggle({'node1'}, num=1)
            mock_update.assert_called_once_with({'node1'}, num=1, reload=True)

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=170000))
    @patch.object(Postgresql, '_query',
                  Mock(return_value=[('ls', 'logical', 1, 104, 'b', 'a', 5, 12345, 105, 'reserved', True, True),
                                     ('test_1', 'physical', 1, 12345, None, None, None, None, None, 'lost')]))
    def test__drop_incorrect_slots(self):
        config = ClusterConfig(1, {}, 1)
        cluster = Cluster(True, config, self.leader, Status(0, {}, [], None),
                          [self.me, self.other, self.leadermem], None, SyncState.empty(), None, None)
        with patch('patroni.postgresql.slots.logger.info') as mock_info:
            self.s.sync_replication_slots(cluster, self.tags)
            self.assertEqual(mock_info.call_args_list[0][0],
                             ("Trying to drop replication slot '%s' with wal_status=lost", 'test_1'))
