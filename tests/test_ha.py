import datetime
import os
import sys

from threading import Event, Thread
from unittest.mock import MagicMock, Mock, mock_open, patch, PropertyMock

import etcd

from patroni import global_config
from patroni.collections import CaseInsensitiveSet
from patroni.config import Config
from patroni.daemon import AbstractPatroniDaemon
from patroni.dcs import Cluster, ClusterConfig, Failover, get_dcs, \
    Leader, Member, RemoteMember, Status, SyncState, TimelineHistory
from patroni.dcs.etcd import AbstractEtcdClientWithFailover
from patroni.exceptions import DCSError, PatroniFatalException, PostgresConnectionException
from patroni.ha import _MemberStatus, Ha
from patroni.postgresql import Postgresql
from patroni.postgresql.bootstrap import Bootstrap
from patroni.postgresql.callback_executor import CallbackAction
from patroni.postgresql.cancellable import CancellableSubprocess
from patroni.postgresql.config import ConfigHandler
from patroni.postgresql.misc import PostgresqlRole, PostgresqlState
from patroni.postgresql.postmaster import PostmasterProcess
from patroni.postgresql.rewind import Rewind, REWIND_STATUS
from patroni.postgresql.slots import SlotsHandler
from patroni.postgresql.sync import _SyncState, parse_sync_standby_names
from patroni.thread_pool import PatroniThreadPoolExecutor
from patroni.utils import SyncCrossSiteMode, tzutc
from patroni.watchdog import Watchdog

from . import mock_available_gucs, MockPostmaster, PostgresInit, psycopg_connect, requests_get
from .test_etcd import etcd_read, etcd_write, socket_getaddrinfo
from .test_sync import checkpointer_jobs

SYSID = '12345678901'


def true(*args, **kwargs):
    return True


def false(*args, **kwargs):
    return False


def get_cluster(initialize, leader, members, failover, sync, cluster_config=None, failsafe=None):
    t = datetime.datetime.now().isoformat()
    history = TimelineHistory(1, '[[1,67197376,"no recovery target specified","' + t + '","foo"]]',
                              [(1, 67197376, 'no recovery target specified', t, 'foo')])
    cluster_config = cluster_config or ClusterConfig(1, {'check_timeline': True, 'member_slots_ttl': 0}, 1)
    return Cluster(initialize, cluster_config, leader,
                   Status(10, None, [], 'dc1'), members, failover, sync, history, failsafe)


def get_cluster_not_initialized_without_leader(cluster_config=None):
    return get_cluster(None, None, [], None, SyncState.empty(), cluster_config)


def get_cluster_bootstrapping_without_leader(cluster_config=None):
    return get_cluster("", None, [], None, SyncState.empty(), cluster_config)


def get_cluster_initialized_without_leader(leader=False, failover=None, sync=None, cluster_config=None, failsafe=False):
    m1 = Member(0, 'leader', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5435/postgres',
                                  'api_url': 'http://127.0.0.1:8008/patroni', 'xlog_location': 4,
                                  'role': PostgresqlRole.PRIMARY, 'state': 'running', 'site': 'dc1'})
    leader = Leader(0, 0, m1 if leader else Member(0, '', 28, {}))
    m2 = Member(0, 'other', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5436/postgres',
                                 'api_url': 'http://127.0.0.1:8011/patroni',
                                 'state': 'running',
                                 'site': 'dc1',
                                 'pause': True,
                                 'tags': {'clonefrom': True},
                                 'scheduled_restart': {'schedule': "2100-01-01 10:53:07.560445+00:00",
                                                       'postgres_version': '99.0.0'}})
    syncstate = SyncState(0 if sync else None, sync and sync[0],
                          sync and sync[1], sync[2] if sync and len(sync) > 2 else 0)
    failsafe = {m.name: m.api_url for m in (m1, m2)} if failsafe else None
    return get_cluster(SYSID, leader, [m1, m2], failover, syncstate, cluster_config, failsafe)


def get_cluster_initialized_with_leader(failover=None, sync=None):
    return get_cluster_initialized_without_leader(leader=True, failover=failover, sync=sync)


def get_cluster_initialized_with_only_leader(failover=None, cluster_config=None):
    leader = get_cluster_initialized_without_leader(leader=True, failover=failover).leader
    return get_cluster(True, leader, [leader.member], failover, SyncState.empty(), cluster_config)


def get_standby_cluster_initialized_with_only_leader(failover=None, sync=None):
    cluster = get_cluster_initialized_with_only_leader(
        cluster_config=ClusterConfig(1, {
            "standby_cluster": {
                "host": "localhost",
                "port": 5432,
                "primary_slot_name": None,
            }}, 1)
    )
    cluster.leader.data['role'] = PostgresqlRole.STANDBY_LEADER
    return cluster


def get_cluster_initialized_with_leader_and_failsafe():
    return get_cluster_initialized_without_leader(leader=True, failsafe=True,
                                                  cluster_config=ClusterConfig(1, {'failsafe_mode': True}, 1))


def _check_timeline_and_lsn(self, *args):
    self._state = REWIND_STATUS.NEED


def get_node_status(reachable=True, in_recovery=True, dcs_last_seen=0,
                    timeline=2, wal_position=10, nofailover=False,
                    watchdog_failed=False, failover_priority=1, sync_priority=1,
                    site='dc1', replay_lsn=None):
    def fetch_node_status(e):
        tags = {}
        if nofailover:
            tags['nofailover'] = True
        tags['failover_priority'] = failover_priority
        tags['sync_priority'] = sync_priority
        return _MemberStatus(e, reachable, in_recovery, wal_position,
                             {'tags': tags, 'watchdog_failed': watchdog_failed,
                              'dcs_last_seen': dcs_last_seen, 'timeline': timeline, 'site': site,
                              **({'wal': {'replayed_location': replay_lsn}} if replay_lsn is not None else {})})
    return fetch_node_status


future_restart_time = datetime.datetime.now(tzutc) + datetime.timedelta(days=5)
postmaster_start_time = datetime.datetime.now(tzutc)


class MockPatroni(object):

    received_sigterm = False
    check_shutdown = AbstractPatroniDaemon.check_shutdown

    def request_shutdown(self, *args, **kwargs):
        self.received_sigterm = True
        return True

    def __init__(self, p, d):
        os.environ[Config.PATRONI_CONFIG_VARIABLE] = """
restapi:
  listen: 0.0.0.0:8008
bootstrap:
postgresql:
  name: foo
  data_dir: data/postgresql0
  pg_rewind:
    username: postgres
    password: postgres
watchdog:
  mode: off
zookeeper:
  exhibitor:
    hosts: [localhost]
    port: 8181
"""
        # We rely on sys.argv in Config, so it's necessary to reset
        # all the extra values that are coming from py.test
        sys.argv = sys.argv[:1]

        self.config = Config(None)
        self.version = '1.5.7'
        self.postgresql = p
        self.dcs = d
        self.api = Mock()
        self.tags = {'foo': 'bar'}
        self.nofailover = None
        self.replicatefrom = None
        self.api.connection_string = 'http://127.0.0.1:8008'
        self.clonefrom = None
        self.nosync = False
        self.nostream = False
        self.scheduled_restart = {'schedule': future_restart_time,
                                  'postmaster_start_time': str(postmaster_start_time)}
        self.watchdog = Watchdog(self.config)
        self.shutdown_guard = Mock(owns_stop=Mock(return_value=False))
        self.request = lambda *args, **kwargs: requests_get(args[0].api_url, *args[1:], **kwargs)
        self.failover_priority = 1
        self.sync_priority = 1
        self.site = 'dc1'


def run_async(self, action, func, args=()):
    self.reset_scheduled_action()
    if args:
        func(*args)
    else:
        func()


@patch.object(Postgresql, 'is_running', Mock(return_value=MockPostmaster()))
@patch.object(Postgresql, 'is_primary', Mock(return_value=True))
@patch.object(Postgresql, 'timeline_wal_position', Mock(return_value=(1, 10, 1, 10, 10)))
@patch.object(Postgresql, '_cluster_info_state_get', Mock(return_value=10))
@patch.object(Postgresql, 'slots', Mock(return_value={'l': 100}))
@patch.object(Postgresql, 'data_directory_empty', Mock(return_value=False))
@patch.object(Postgresql, '_wait_for_connection_close', Mock())
@patch.object(Postgresql, 'controldata', Mock(return_value={
    'Database system identifier': SYSID,
    'Database cluster state': 'shut down',
    'Latest checkpoint location': '0/12345678',
    "Latest checkpoint's TimeLineID": '2'}))
@patch.object(SlotsHandler, 'load_replication_slots', Mock(side_effect=Exception))
@patch.object(ConfigHandler, 'pg_version', PropertyMock(return_value=190000))
@patch.object(ConfigHandler, 'append_pg_hba', Mock())
@patch.object(ConfigHandler, 'write_pgpass', Mock(return_value={}))
@patch.object(ConfigHandler, 'write_recovery_conf', Mock())
@patch.object(ConfigHandler, 'write_postgresql_conf', Mock())
@patch.object(Postgresql, 'available_gucs', mock_available_gucs)
@patch.object(Postgresql, 'query', Mock())
@patch.object(Postgresql, 'checkpoint', Mock())
@patch.object(CancellableSubprocess, 'call', Mock(return_value=0))
@patch.object(Postgresql, 'get_replica_timeline', Mock(return_value=2))
@patch.object(Postgresql, 'get_primary_timeline', Mock(return_value=2))
@patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
@patch.object(Postgresql, 'resume_wal_replay', Mock())
@patch.object(ConfigHandler, 'restore_configuration_files', Mock())
@patch.object(etcd.Client, 'write', etcd_write)
@patch.object(etcd.Client, 'read', etcd_read)
@patch.object(etcd.Client, 'delete', Mock(side_effect=etcd.EtcdException))
@patch('patroni.postgresql.polling_loop', Mock(return_value=range(1)))
@patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=False))
@patch('patroni.async_executor.AsyncExecutor.run_async', run_async)
@patch('patroni.thread_pool.get_executor', Mock(return_value=PatroniThreadPoolExecutor(max_workers=3)))
@checkpointer_jobs()  # checkpointer checks succeed at once
@patch('subprocess.call', Mock(return_value=0))
@patch('time.sleep', Mock())
@patch.object(Ha, '_FOLLOW_WAIT', 0)
class TestHa(PostgresInit):

    @patch('socket.getaddrinfo', socket_getaddrinfo)
    @patch('patroni.dcs.dcs_modules', Mock(return_value=['patroni.dcs.etcd']))
    @patch.object(etcd.Client, 'read', etcd_read)
    @patch.object(AbstractEtcdClientWithFailover, '_get_machines_list', Mock(return_value=['http://remotehost:2379']))
    @patch.object(Config, '_load_cache', Mock())
    def setUp(self):
        super(TestHa, self).setUp()
        self.p.set_state(PostgresqlState.RUNNING)
        self.p.set_role(PostgresqlRole.REPLICA)
        self.p.postmaster_start_time = MagicMock(return_value=str(postmaster_start_time))
        self.p.can_create_replica_without_replication_connection = MagicMock(return_value=False)
        self.e = get_dcs({'etcd': {'ttl': 30, 'host': 'ok:2379', 'scope': 'test',
                                   'name': 'foo', 'retry_timeout': 10},
                          'citus': {'database': 'citus', 'group': None}})
        self.ha = Ha(MockPatroni(self.p, self.e))
        self.ha.old_cluster = self.e.get_cluster()
        self.ha.cluster = get_cluster_initialized_without_leader()
        global_config.update(self.ha.cluster)
        self.ha.load_cluster_from_dcs = Mock()

    def test_update_lock(self):
        self.ha.is_failsafe_mode = true
        self.p.last_operation = Mock(side_effect=PostgresConnectionException(''))
        self.ha.dcs.update_leader = Mock(side_effect=[DCSError(''), Exception])
        self.assertRaises(DCSError, self.ha.update_lock)
        self.assertFalse(self.ha.update_lock(True))

        def interrupted_renewal(*args):
            self.ha.patroni.received_sigterm = True
            return False

        self.ha.set_is_leader(True)
        self.ha.dcs.update_leader.side_effect = interrupted_renewal
        self.assertRaises(SystemExit, self.ha.update_lock)
        self.assertFalse(self.ha.is_leader())

    @patch.object(Postgresql, 'received_timeline', Mock(return_value=None))
    def test_touch_member(self):
        self.p._major_version = 110000
        self.p.is_primary = false
        self.p.timeline_wal_position = Mock(return_value=(0, 1, 0, 1, 1))
        self.p.replica_cached_timeline = Mock(side_effect=Exception)
        with patch.object(Postgresql, '_cluster_info_state_get', Mock(return_value='streaming')):
            self.ha.touch_member()
        self.p.timeline_wal_position = Mock(return_value=(0, 1, 1, 1, 1))
        self.p.set_role(PostgresqlRole.STANDBY_LEADER)
        self.ha.touch_member()
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.ha.dcs.touch_member = true
        self.ha.touch_member()

    def test_is_leader(self):
        self.assertFalse(self.ha.is_leader())

    def test_shutdown_during_election(self):
        self.ha.watchdog = Mock(is_running=True)
        self.ha.is_healthiest_node = self.ha.patroni.request_shutdown
        self.e.acquire_leader_lock = Mock(side_effect=self.ha.patroni.request_shutdown)
        self.assertRaises(SystemExit, self.ha.process_unhealthy_cluster)
        self.e.acquire_leader_lock.assert_not_called()
        self.ha.patroni.received_sigterm = False
        executor, work = self.ha._async_executor, Mock()
        action = executor.schedule('restart')
        self.assertIs(action, executor.current_action)
        self.assertRaises(SystemExit, self.ha.acquire_lock)
        self.assertTrue(self.ha.is_leader())
        self.ha.watchdog.keepalive.assert_not_called()
        executor.run(action, work)
        self.assertIsNone(executor.current_action)
        self.assertIn('shutdown', executor.try_run_async('restart', work))
        work.assert_not_called()

    def test_start_as_replica(self):
        self.p.is_healthy = false
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')

    @patch('patroni.dcs.etcd.Etcd.initialize', return_value=True)
    def test_bootstrap_as_standby_leader(self, initialize):
        self.p.data_directory_empty = true
        self.ha.cluster = get_cluster_not_initialized_without_leader(
            cluster_config=ClusterConfig(1, {"standby_cluster": {"port": 5432, 'primary_slot_name': None}}, 1))
        self.assertEqual(self.ha.run_cycle(), 'trying to bootstrap a new standby leader')
        with self.ha._async_response:
            self.ha._async_response.complete(True)
        with patch.object(Watchdog, 'activate') as mock_activate:
            self.assertEqual(self.ha.run_cycle(), 'initialized a new cluster')
        mock_activate.assert_not_called()

    def test_bootstrap_waiting_for_standby_leader(self):
        self.p.data_directory_empty = true
        self.ha.cluster = get_cluster_initialized_without_leader()
        self.ha.cluster.config.data.update({'standby_cluster': {'port': 5432}})
        self.assertEqual(self.ha.run_cycle(), 'waiting for standby_leader to bootstrap')

    @patch.object(Cluster, 'get_clone_member',
                  Mock(return_value=Member(0, 'test', 1, {'api_url': 'http://127.0.0.1:8011/patroni',
                                                          'conn_url': 'postgres://127.0.0.1:5432/postgres'})))
    @patch.object(Bootstrap, 'create_replica', Mock(return_value=0))
    def test_start_as_cascade_replica_in_standby_cluster(self):
        self.p.data_directory_empty = true
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.assertEqual(self.ha.run_cycle(), "trying to bootstrap from replica 'test'")

    def test_recover_replica_failed(self):
        self.p.controldata = lambda: {'Database cluster state': 'in recovery', 'Database system identifier': SYSID}
        self.p.is_running = false
        self.p.follow = false
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')
        self.assertEqual(self.ha.run_cycle(), 'failed to start postgres')

    def test_recover_raft(self):
        self.p.controldata = lambda: {'Database cluster state': 'in recovery', 'Database system identifier': SYSID}
        self.p.is_running = false
        self.p.follow = true
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.ha.demote('offline')
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')
        self.p.is_running = true
        ha_dcs_orig_name = self.ha.dcs.__class__.__name__
        self.ha.dcs.__class__.__name__ = 'Raft'
        self.assertEqual(self.ha.run_cycle(), 'started as a secondary')
        self.ha.dcs.__class__.__name__ = ha_dcs_orig_name

    def test_recover_former_primary(self):
        self.p.follow = Mock(return_value=False)
        self.p.is_running = false
        self.p.name = 'leader'
        self.p.set_role(PostgresqlRole.DEMOTED)
        self.p.controldata = lambda: {'Database cluster state': 'shut down', 'Database system identifier': SYSID}
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha.run_cycle(), 'starting as readonly because i had the session lock')
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.ha.demote('offline')
        members = self.ha.cluster.members
        self.ha.cluster = get_cluster(SYSID, Leader(0, 0, members[1]), members, None, SyncState.empty())
        executor = self.ha._async_executor
        with patch.object(executor, 'run_async', return_value=None) as dispatch:
            self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')
        executor.run(*dispatch.call_args[0], **dispatch.call_args[1])
        self.p.follow.assert_called_with(self.ha.cluster.leader, PostgresqlRole.REPLICA, None)
        self.p.restart = true
        self.assertEqual(self.ha.restart({}), (False, 'offline demotion in progress'))
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('DCS unavailable'))
        self.p.follow.return_value = True
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary after offline demotion')

    def test_start_primary_after_failure(self):
        self.p.is_running = false
        self.p.name = 'leader'
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.p.controldata = lambda: {'Database cluster state': 'in production', 'Database system identifier': SYSID}
        self.ha.cluster = get_cluster_initialized_with_leader()
        executor = self.ha._async_executor
        executor.run_async = Mock(return_value=None)
        self.assertEqual(self.ha.run_cycle(), 'starting primary after failure')
        with executor.critical_task as task:
            task.complete(Mock(spec=PostmasterProcess))
        with patch.object(type(executor), 'busy', PropertyMock(return_value=True)), \
                patch.object(self.ha, 'update_lock', side_effect=DCSError('DCS unavailable')), \
                patch.object(self.p, 'terminate_starting_postmaster') as terminate:
            self.assertEqual(self.ha.run_cycle(), 'demoted self because DCS is not accessible and I was a leader')
            terminate.assert_called_once_with(postmaster=task.result)
        executor.reset_scheduled_action()
        self.assertEqual(self.ha.run_cycle(), 'removed leader key after trying and failing to start postgres')
        self.assertEqual(self.ha.restart({}, run_async=True), (False, 'offline demotion in progress'))
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('DCS unavailable'))
        self.p.follow = Mock(side_effect=[None, True])
        with patch.object(ConfigHandler, 'recovery_conf_exists', false):
            self.assertEqual(self.ha.run_cycle(), 'failed to configure a secondary after offline demotion')
        self.assertEqual(self.ha.restart({}, run_async=True), (False, 'offline demotion in progress'))
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary after offline demotion')
        self.p.follow.assert_called_with(None, PostgresqlRole.REPLICA)

    @patch.object(Rewind, 'ensure_clean_shutdown', Mock())
    def test_crash_recovery(self):
        self.ha.has_lock = true
        self.p.is_running = false
        self.p.controldata = lambda: {'Database cluster state': 'in production', 'Database system identifier': SYSID}
        self.assertEqual(self.ha.run_cycle(), 'doing crash recovery in a single user mode')
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)), \
                patch.object(Ha, 'check_timeline', Mock(return_value=False)):
            self.ha._async_executor.schedule('doing crash recovery in a single user mode')
            self.ha.state_handler.cancellable._process = Mock()
            self.ha.state_handler.cancellable._process.children.return_value = []
            self.ha._crash_recovery_started -= 600
            self.ha.cluster.config.data.update({'maximum_lag_on_failover': 10})
            self.assertEqual(self.ha.run_cycle(), 'terminated crash recovery because of startup timeout')

    @patch('patroni.ha.logger.info')
    def test_crash_recovery_skip_when_backup_label_exists(self, mock_logger_info):
        self.p.is_running = false
        self.p.follow = true
        self.p._major_version = 150000
        self.p.controldata = lambda: {'Database cluster state': 'in production', 'Database system identifier': SYSID}
        with patch('os.path.isfile', return_value=True):
            self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')
        mock_logger_info.assert_any_call('Skipping single-user crash recovery because backup_label exists;'
                                         ' PostgreSQL will handle it during normal startup')

    @patch.object(Rewind, 'ensure_clean_shutdown', Mock())
    @patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=True))
    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    def test_crash_recovery_before_rewind(self):
        self.p.is_primary = false
        self.p.is_running = false
        self.p.controldata = lambda: {'Database cluster state': 'in archive recovery',
                                      'Database system identifier': SYSID}
        executor = self.ha._async_executor
        with patch.object(type(executor), 'busy', PropertyMock(return_value=True)):
            self.ha.demote('offline')
        self.ha.cluster = get_cluster_initialized_with_leader()
        with patch.object(executor, 'run_async', return_value=None) as dispatch:
            self.assertEqual(self.ha.run_cycle(), 'doing crash recovery in a single user mode')
        executor.run(*dispatch.call_args[0], **dispatch.call_args[1])
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('DCS unavailable'))
        self.p.follow = Mock()
        self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
        self.p.follow.assert_not_called()

    @patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=True))
    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    @patch('os.listdir', Mock(return_value=[]))
    @patch('patroni.postgresql.rewind.fsync_dir', Mock())
    def test_recover_with_rewind(self):
        self.p.is_running = false
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.cluster.leader.member.data.update(version='2.0.2', role=PostgresqlRole.PRIMARY)
        self.ha._rewind.pg_rewind = true
        self.ha._rewind.check_leader_is_not_in_recovery = true
        with patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'running pg_rewind from leader')
        with patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=False)), \
                patch.object(Ha, 'is_synchronous_mode', Mock(return_value=True)):
            self.p.follow = true
            self.assertEqual(self.ha.run_cycle(), 'starting as a secondary')
            self.p.is_running = true
            self.ha.follow = Mock(return_value='fake')
            self.assertEqual(self.ha.run_cycle(), 'fake')

    @patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=True))
    @patch.object(Rewind, 'should_remove_data_directory_on_diverged_timelines', PropertyMock(return_value=True))
    @patch.object(Bootstrap, 'create_replica', Mock(return_value=1))
    def test_recover_with_reinitialize(self):
        self.p.is_running = false
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha.run_cycle(), 'reinitializing due to diverged timelines')

    @patch('sys.exit', return_value=1)
    @patch('patroni.ha.Ha.sysid_valid', MagicMock(return_value=True))
    def test_sysid_no_match(self, exit_mock):
        self.p.controldata = lambda: {'Database cluster state': 'in recovery', 'Database system identifier': '123'}
        self.ha.run_cycle()
        exit_mock.assert_called_once_with(1)

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_start_as_readonly(self):
        self.p.is_primary = false
        self.p.is_healthy = true
        self.ha.has_lock = true
        self.p.controldata = lambda: {'Database cluster state': 'in production', 'Database system identifier': SYSID}
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader because I had the session lock')

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_acquire_lock_as_primary(self):
        with patch.object(Watchdog, 'keepalive') as mock_keepalive:
            self.assertEqual(self.ha.run_cycle(), 'acquired session lock as a leader')
            mock_keepalive.assert_called_once_with()
            # primary_race_backoff doesn't postpone the keepalive
            with patch.object(global_config.__class__, 'primary_race_backoff', PropertyMock(return_value=3)):
                self.assertEqual(self.ha.run_cycle(), 'acquired session lock as a leader')
            self.assertEqual(mock_keepalive.call_count, 2)

    def test_leader_race_with_deferred_watchdog_config(self):
        # After running as a primary with the watchdog mode off the watchdog stays active without a device,
        # therefore switching to the required mode is deferred
        self.assertTrue(self.ha.watchdog.activate())
        self.ha.watchdog.reload_config({'ttl': 30, 'loop_wait': 10, 'watchdog': {'mode': 'required'}})
        # a device with a fixed timeout that is too long for the ttl
        device = Mock(is_null=False, is_running=False, can_be_disabled=True)
        device.has_set_timeout.return_value = False
        device.get_timeout.return_value = 60
        device.open.side_effect = lambda: setattr(device, 'is_running', True)
        device.close.side_effect = lambda: setattr(device, 'is_running', False)
        # the watchdog isn't healthy, but a manual failover candidate skips the check
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', self.p.name, None, None))
        with patch('patroni.watchdog.base.WatchdogConfig.get_impl', Mock(return_value=device)):
            self.assertEqual(self.ha.run_cycle(), 'Not promoting self because watchdog could not be activated')
        self.assertFalse(device.is_running)

    def test_leader_race_stale_primary(self):
        with patch.object(Postgresql, 'get_primary_timeline', Mock(return_value=1)), \
                patch('patroni.ha.logger.warning') as mock_logger:
            self.assertEqual(self.ha.run_cycle(), 'demoting self because i am not the healthiest node')
            self.assertEqual(mock_logger.call_args[0][0], 'My timeline %s is behind last known cluster timeline %s')

    def test_promoted_by_acquiring_lock(self):
        self.ha.is_healthiest_node = true
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')

    def test_promotion_cancelled_after_pre_promote_failed(self):
        self.p.is_primary = false
        self.p._pre_promote = false
        self.ha._is_healthiest_node = true
        with patch.object(Watchdog, 'disable') as mock_disable:
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
            mock_disable.assert_not_called()
            self.assertEqual(self.ha.run_cycle(), 'Promotion cancelled because the pre-promote script failed')
            # the leader key is released, nobody feeds the watchdog anymore
            mock_disable.assert_called_once()
            self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

    def test_pre_promote_failed_keeps_watchdog_on_primary(self):
        self.p.is_primary = false
        self.p._pre_promote = false
        self.ha._is_healthiest_node = true
        with patch.object(Watchdog, 'disable') as mock_disable:
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
            self.p.is_primary = true
            self.assertEqual(self.ha.run_cycle(), 'Promotion cancelled because the pre-promote script failed')
            mock_disable.assert_not_called()

    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_lost_leader_lock_during_promote(self):
        self.p.is_primary = false
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)), \
                patch.object(Watchdog, 'disable') as mock_disable:
            self.ha._async_executor.schedule('promote')
            self.assertEqual(self.ha.run_cycle(), 'lost leader before promote')
            mock_disable.assert_called_once_with()
            # too late to cancel, the watchdog must stay armed
            with self.ha._async_response:
                self.ha._async_response.complete(True)
            self.assertEqual(self.ha.run_cycle(), 'promote in progress')
            mock_disable.assert_called_once_with()
            # PostgreSQL was promoted manually, a primary without the leader key must stay fenced
            self.p.is_primary = true
            with self.ha._async_response:
                self.ha._async_response.reset()
            self.assertEqual(self.ha.run_cycle(), 'lost leader before promote')
            mock_disable.assert_called_once_with()

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_long_promote(self):
        self.ha.has_lock = true
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock'
                                              + ', in recovery (promotion has not completed)')

    def test_demote_after_failing_to_obtain_lock(self):
        self.ha.acquire_lock = false
        self.assertEqual(self.ha.run_cycle(), 'demoted self after trying and failing to obtain lock')

    def test_follow_new_leader_after_failing_to_obtain_lock(self):
        self.ha.is_healthiest_node = true
        self.ha.acquire_lock = false
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'following new leader after trying and failing to obtain lock')

    def test_demote_because_not_healthiest(self):
        self.ha.is_healthiest_node = false
        self.assertEqual(self.ha.run_cycle(), 'demoting self because i am not the healthiest node')

    def test_follow_new_leader_because_not_healthiest(self):
        self.ha.is_healthiest_node = false
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_promote_because_have_lock(self):
        self.ha.has_lock = true
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader because I had the session lock')

    def test_promote_without_watchdog(self):
        self.ha.has_lock = true
        self.p.is_primary = true
        with patch.object(Watchdog, 'activate', Mock(return_value=False)):
            self.assertEqual(self.ha.run_cycle(), 'Demoting self because watchdog could not be activated')
            self.p.is_primary = false
            with patch.object(Watchdog, 'disable') as mock_disable:
                self.assertEqual(self.ha.run_cycle(), 'Not promoting self because watchdog could not be activated')
            # a device with a too long timeout stays armed after a failed activation, and the next cycle would promote
            mock_disable.assert_called_once_with()

    def test_leader_with_lock(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

    def test_coordinator_leader_with_lock(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_demote_because_not_having_lock(self):
        with patch.object(Watchdog, 'is_running', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'demoting self because I do not have the lock and I was a leader')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_demote_because_update_lock_failed(self):
        self.ha.has_lock = true
        self.ha.update_lock = false
        self.assertEqual(self.ha.run_cycle(), 'demoted self because failed to update leader lock in DCS')
        with patch.object(Ha, '_get_node_to_follow', Mock(side_effect=DCSError('foo'))):
            self.assertEqual(self.ha.run_cycle(), 'demoted self because failed to update leader lock in DCS')
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'not promoting because failed to update leader lock in DCS')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_disable_watchdog_when_not_promoting_because_update_lock_failed(self):
        self.ha.has_lock = true
        self.ha.update_lock = false
        self.p.is_primary = false
        with patch.object(Watchdog, 'disable') as mock_disable:
            self.assertEqual(self.ha.run_cycle(), 'not promoting because failed to update leader lock in DCS')
            mock_disable.assert_called_once_with()
            self.p.set_role(PostgresqlRole.PROMOTED)
            self.assertEqual(self.ha.run_cycle(), 'not promoting because failed to update leader lock in DCS')
            mock_disable.assert_called_once_with()

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_disable_watchdog_without_lock(self):
        self.p.is_primary = false
        with patch.object(Watchdog, 'disable') as mock_disable:
            self.assertEqual(self.ha.run_cycle(),
                             'no action. I am (postgresql0), a secondary, and following a leader ()')
            mock_disable.assert_called_once_with()
            # the promotion has not completed yet, see test_long_promote
            for role in (PostgresqlRole.PRIMARY, PostgresqlRole.PROMOTED):
                self.p.set_role(role)
                self.ha.run_cycle()
                mock_disable.assert_called_once_with()
            # e.g. pg_ctl stop failed during demote and is_primary() fell back to the cached role
            self.p.set_role(PostgresqlRole.DEMOTED)
            self.ha._disable_watchdog_unless_primary()
            mock_disable.assert_called_once_with()
            self.p.set_role(PostgresqlRole.REPLICA)
            self.p.is_primary = true
            self.ha._disable_watchdog_unless_primary()
            mock_disable.assert_called_once_with()

    def test_get_node_to_follow_nostream(self):
        self.ha.patroni.nostream = True
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha._get_node_to_follow(self.ha.cluster), None)

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_follow(self):
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), a secondary, and following a leader ()')
        self.ha.patroni.replicatefrom = "foo"
        self.p.config.check_recovery_conf = Mock(return_value=(True, True))
        with patch('patroni.async_executor.AsyncExecutor.try_run_async') as mock_try_run_async:
            self.ha.run_cycle()
            self.assertEqual(mock_try_run_async.call_args[0][0],
                             'changing replication-related parameters and restarting')
        self.p.config.check_recovery_conf = Mock(return_value=(True, False))
        self.ha.cluster.config.data.update({'slots': {'l': {'database': 'a', 'plugin': 'b'}}})
        self.ha.cluster.members[1].data['tags']['replicatefrom'] = 'postgresql0'
        self.ha.patroni.nofailover = True
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), a secondary, and following a leader ()')
        del self.ha.cluster.config.data['slots']
        self.ha.cluster.config.data.update({'postgresql': {'use_slots': False}})
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), a secondary, and following a leader ()')
        del self.ha.cluster.config.data['postgresql']['use_slots']

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_follow_in_pause(self):
        self.ha.is_paused = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: continue to run as primary without lock')
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: no action. I am (postgresql0)')

    @patch.object(Rewind, '_check_timeline_and_lsn', _check_timeline_and_lsn)
    @patch.object(ConfigHandler, 'check_recovery_conf', Mock(return_value=(False, False)))
    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    def test_follow_triggers_rewind(self):
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.p.timeline_wal_position = Mock(return_value=(0, 1, 0, 1, 1))
        self.ha._leader_timeline = 11
        self.assertEqual(self.ha.run_cycle(), 'running pg_rewind from leader')

    def test_no_dcs_connection_primary_demote(self):
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        executor = self.ha._async_executor
        executor.schedule('restart')
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.p.follow = Mock()
        self.p.stop = Mock()
        with patch.object(type(executor), 'busy', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'demoted self because DCS is not accessible and I was a leader')
            self.assertEqual(self.p.stop.call_args[0], ('fast',))
            self.assertTrue(executor.critical_task.is_cancelled)
            self.p.is_running = false
            self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
            self.p.follow.assert_not_called()
        executor.reset_scheduled_action()
        self.p.set_role(PostgresqlRole.PRIMARY)  # start() can set the role before it notices cancellation.
        self.p.restart = true
        self.assertEqual(self.ha.restart({}), (False, 'offline demotion in progress'))
        self.assertEqual(self.ha.run_cycle(), 'starting as a secondary after offline demotion')
        self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
        self.p.follow.assert_called_once_with(None, PostgresqlRole.REPLICA)
        self.assertEqual(self.ha.restart({}), (True, 'restarted successfully'))

    @patch('patroni.ha.time.monotonic', Mock(return_value=100))
    def test_check_failsafe_topology(self):
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.ha.cluster = get_cluster_initialized_with_leader_and_failsafe()
        global_config.update(self.ha.cluster)
        self.ha.dcs._last_failsafe = self.ha.cluster.failsafe
        self.p.follow = Mock()
        self.assertEqual(self.ha.run_cycle(), 'demoted self because DCS is not accessible and I was a leader')
        self.p.follow.assert_called_once_with(None, PostgresqlRole.REPLICA)
        self.ha.state_handler.name = self.ha.cluster.leader.name
        self.assertFalse(self.ha.failsafe_is_active())
        self.assertEqual(self.ha.run_cycle(),
                         'continue to run as a leader because failsafe mode is enabled and all members are accessible')
        self.assertTrue(self.ha.failsafe_is_active())
        with patch.object(Postgresql, 'slots', Mock(side_effect=Exception)):
            self.ha.patroni.request = Mock(side_effect=Exception)
            self.assertEqual(self.ha.run_cycle(), 'demoted self because DCS is not accessible and I was a leader')
            self.assertFalse(self.ha.failsafe_is_active())
        self.ha.dcs._last_failsafe.clear()
        self.ha.dcs._last_failsafe[self.ha.cluster.leader.name] = self.ha.cluster.leader.member.api_url
        self.assertEqual(self.ha.run_cycle(),
                         'continue to run as a leader because failsafe mode is enabled and all members are accessible')

    def test_no_dcs_connection_primary_failsafe(self):
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.ha.cluster = get_cluster_initialized_with_leader_and_failsafe()
        for m in self.ha.cluster.members:
            if m.name != self.ha.cluster.leader.name:
                m.data['tags']['replicatefrom'] = 'test'
        global_config.update(self.ha.cluster)
        self.ha.dcs._last_failsafe = self.ha.cluster.failsafe
        self.ha.state_handler.name = self.ha.cluster.leader.name
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.ha._async_executor.schedule('restart')
        self.assertEqual(self.ha.run_cycle(),
                         'continue to run as a leader because failsafe mode is enabled and all members are accessible')
        self.ha.is_paused = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: DCS is not accessible')
        self.assertFalse(self.ha._async_executor.critical_task.is_cancelled)

    def test_readonly_dcs_primary_failsafe(self):
        self.ha.cluster = get_cluster_initialized_with_leader_and_failsafe()
        self.ha.dcs.update_leader = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.ha.dcs._last_failsafe = self.ha.cluster.failsafe
        self.ha.state_handler.name = self.ha.cluster.leader.name
        self.assertEqual(self.ha.run_cycle(),
                         'continue to run as a leader because failsafe mode is enabled and all members are accessible')

    def test_no_dcs_connection_replica_failsafe(self):
        self.p.last_operation = Mock(side_effect=PostgresConnectionException(''))
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.ha.cluster = get_cluster_initialized_with_leader_and_failsafe()
        global_config.update(self.ha.cluster)
        self.ha.update_failsafe({'name': 'leader', 'api_url': 'http://127.0.0.1:8008/patroni',
                                 'conn_url': 'postgres://127.0.0.1:5432/postgres', 'slots': {'foo': 1000}})
        self.p.is_primary = false
        with patch('patroni.ha.logger.debug') as mock_logger:
            self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
            self.assertEqual(mock_logger.call_args_list[0][0][0], 'Failed to fetch current wal lsn: %r')

        del self.ha.load_cluster_from_dcs
        self.ha.dcs.get_cluster = Mock(return_value=get_cluster_initialized_without_leader())
        with patch.object(self.ha, '_do_reinitialize') as reinitialize:
            self.assertIsNone(self.ha.reinitialize(from_leader=True))
        self.assertEqual(reinitialize.call_args[0][0].leader.name, 'leader')

    def test_no_dcs_connection_replica_failsafe_not_enabled_but_active(self):
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.update_failsafe({'name': 'leader', 'api_url': 'http://127.0.0.1:8008/patroni',
                                 'conn_url': 'postgres://127.0.0.1:5432/postgres', 'slots': {'foo': 1000}})
        self.p.is_primary = false
        self.ha._async_executor.schedule('restart')
        self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
        self.assertFalse(self.ha._async_executor.critical_task.is_cancelled)

    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_no_dcs_connection_replica_disables_watchdog(self):
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.p.is_primary = false
        with patch.object(Watchdog, 'disable') as mock_disable:
            self.ha._async_executor.schedule('promote')
            # in failsafe mode the promotion might succeed
            with patch.object(Ha, 'is_failsafe_mode', true):
                self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
            # too late to cancel it
            self.ha._async_response.complete(True)
            self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
            mock_disable.assert_not_called()
            self.ha._async_response.reset()
            self.assertEqual(self.ha.run_cycle(), 'cancelled promotion because DCS is not accessible')
            self.assertTrue(self.ha._async_response.is_cancelled)
            self.assertTrue(self.p.cancellable.is_cancelled)
            mock_disable.assert_called_once_with()
            self.ha._async_executor.reset_scheduled_action()
            self.ha._async_response.reset()
            self.p.cancellable.reset_is_cancelled()
            with patch('subprocess.call', return_value=1):
                self.assertIs(self.p.promote(0, self.ha._async_response), False)
            self.assertEqual(self.ha.run_cycle(), 'DCS is not accessible')
            self.assertEqual(mock_disable.call_count, 2)

    def test_update_failsafe(self):
        self.assertRaises(Exception, self.ha.update_failsafe, {})
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.assertEqual(self.ha.update_failsafe({}), 'Running as a leader')

    def test_call_failsafe_member(self):
        member = Member(0, 'test', 1, {'api_url': 'http://localhost:8011/patroni'})
        self.ha.patroni.request = Mock()
        self.ha.patroni.request.return_value.data = b'Accepted'
        self.ha.patroni.request.return_value.status = 200
        with patch('patroni.ha.logger.info') as mock_logger:
            ret = self.ha.call_failsafe_member({}, member)
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('Got response from %s %s: %s', 'test', 'http://localhost:8011/failsafe', 'Accepted'))
            self.assertTrue(ret.accepted)

        e = Exception('request failed')
        self.ha.patroni.request.side_effect = e
        with patch('patroni.ha.logger.warning') as mock_logger:
            ret = self.ha.call_failsafe_member({}, member)
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('Request failed to %s: POST %s (%s)', 'test', 'http://localhost:8011/failsafe', e))
            self.assertFalse(ret.accepted)

    def test_sigterm_during_demotion(self):
        def stop(*args, **callbacks):
            if callbacks['on_shutdown'] is None:
                self.ha.patroni.request_shutdown()
            else:
                callbacks['on_safepoint']()
                callbacks['on_shutdown'](128, 64)

        self.ha._rewind.rewind_or_reinitialize_needed_and_possible = false
        self.p.stop = stop
        self.p.follow = Mock(side_effect=AssertionError)
        self.assertFalse(self.ha.demote('offline'))
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.touch_member = Mock()
        self.ha.watchdog = Mock(is_running=True)
        self.p.latest_checkpoint_locations = Mock(return_value=(128, 64))
        self.ha.set_is_leader(True)
        self.ha.dcs.delete_leader = Mock()
        self.ha.is_failover_possible = Mock(side_effect=self.ha.patroni.request_shutdown)
        with patch.object(self.ha, 'release_leader_key_voluntarily', side_effect=AssertionError):
            self.assertFalse(self.ha.demote('graceful'))
            self.ha.is_failover_possible.assert_not_called()
            self.ha.patroni.received_sigterm = False
            self.assertFalse(self.ha.demote('graceful'))
            self.ha.is_failover_possible.assert_called_once_with(cluster_lsn=128)
        self.assertEqual(self.ha.watchdog.disable.call_count, 2)
        self.ha.dcs.delete_leader.assert_not_called()
        self.assertRaises(SystemExit, self.ha.release_leader_key_voluntarily)
        self.assertTrue(self.ha.is_leader())

        self.p.stop = Mock()
        self.p.is_running = Mock(side_effect=[True, False])
        self.ha.shutdown()
        self.ha.dcs.delete_leader.assert_not_called()
        self.ha.shutdown()
        self.ha.dcs.delete_leader.assert_called_once_with(self.ha.cluster.leader, 64)

    @patch('time.sleep', Mock())
    def test_bootstrap_from_another_member(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha.bootstrap(), 'trying to bootstrap from replica \'other\'')

    def test_bootstrap_waiting_for_leader(self):
        self.ha.cluster = get_cluster_initialized_without_leader()
        self.assertEqual(self.ha.bootstrap(), 'waiting for leader to bootstrap')

    def test_bootstrap_without_leader(self):
        self.ha.cluster = get_cluster_initialized_without_leader()
        self.p.can_create_replica_without_replication_connection = MagicMock(return_value=True)
        self.assertEqual(self.ha.bootstrap(), 'trying to bootstrap (without leader)')

    def test_bootstrap_not_running_concurrently(self):
        self.ha.cluster = get_cluster_bootstrapping_without_leader()
        self.p.can_create_replica_without_replication_connection = MagicMock(return_value=True)
        self.assertEqual(self.ha.bootstrap(), 'waiting for leader to bootstrap')

    def test_bootstrap_initialize_lock_failed(self):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.assertEqual(self.ha.bootstrap(), 'failed to acquire initialize lock')

    def test_bootstrap_from_local_member(self):
        me = Member(0, 'postgresql0', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5434/postgres',
                    'state': PostgresqlState.RUNNING, 'site': 'dc1', 'tags': {'clonefrom': True}})
        one = Member(0, 'one', 28, {'xlog_location': 100, 'state': PostgresqlState.RUNNING,
                                    'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5435/postgres',
                                    'site': 'dc1', 'tags': {'clonefrom': True}})
        another = Member(0, 'another', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                            'state': PostgresqlState.RUNNING, 'site': 'dc1',
                                            'tags': {'clonefrom': True}})
        yetanother = Member(0, 'yetanother', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                                  'state': PostgresqlState.RUNNING, 'site': 'dc2',
                                                  'tags': {'clonefrom': True}})
        self.ha.cluster = Cluster(True, {}, Leader(-1, 28, one), Status(0, {}, [], 'dc1'),
                                  [me, one, another, yetanother], None, SyncState.empty(), None, None, None)
        global_config.update(self.ha.cluster)
        self.assertEqual(self.ha.bootstrap(), "trying to bootstrap from replica 'another'")

        # only leader is left locally
        self.ha.cluster.members[2].data['site'] = 'dc2'
        global_config.update(self.ha.cluster)
        self.assertEqual(self.ha.bootstrap(), "trying to bootstrap from leader 'one'")

        # all are remote
        self.ha.cluster.members[1].data['site'] = 'dc2'
        self.ha.cluster.members.pop(2)
        self.assertEqual(self.ha.bootstrap(), "trying to bootstrap from replica 'yetanother'")

        # I do not have site, choose replica with site specified instead of leader with no site
        self.ha.patroni.site = None
        self.ha.cluster.members[2].data['site'] = None
        self.assertEqual(self.ha.bootstrap(), "trying to bootstrap from replica 'yetanother'")

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.quote_ident', Mock())
    @patch.object(Postgresql, 'connection', Mock(return_value=None))
    def test_bootstrap_initialized_new_cluster(self):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.e.initialize = true
        self.assertEqual(self.ha.bootstrap(), 'trying to bootstrap a new cluster')
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'waiting for end of recovery after bootstrap')
        self.p.is_primary = true
        self.ha.is_synchronous_mode = true
        with patch.object(self.ha.dcs, 'write_sync_state',
                          return_value=SyncState(1, self.p.name, None, 0)):
            self.assertEqual(self.ha.run_cycle(), 'running post_bootstrap')
            self.assertEqual(self.ha.run_cycle(), 'initialized a new cluster')

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.quote_ident', Mock())
    @patch.object(Postgresql, 'connection', Mock(return_value=None))
    def test_bootstrap_writes_sync_state(self):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.e.initialize = true
        self.assertEqual(self.ha.bootstrap(), 'trying to bootstrap a new cluster')
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(), 'waiting for end of recovery after bootstrap')
        self.p.is_primary = true
        self.ha.is_synchronous_mode = true
        with patch.object(self.ha.dcs, 'write_sync_state',
                          return_value=SyncState(1, self.p.name, None, 0)) as write_sync_state:
            self.assertEqual(self.ha.run_cycle(), 'running post_bootstrap')
            self.assertEqual(self.ha.run_cycle(), 'initialized a new cluster')
            write_sync_state.assert_called_once_with(self.ha.state_handler.name, [], 0, version=None)

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.quote_ident', Mock())
    @patch.object(Postgresql, 'connection', Mock(return_value=None))
    def test_bootstrap_does_not_write_sync_state(self):
        for sync_mode, quorum_commit in ((false, false), (true, true)):
            self.ha.cluster = get_cluster_not_initialized_without_leader()
            self.e.initialize = true
            self.assertEqual(self.ha.bootstrap(), 'trying to bootstrap a new cluster')
            self.p.is_primary = false
            self.assertEqual(self.ha.run_cycle(), 'waiting for end of recovery after bootstrap')
            self.p.is_primary = true
            self.ha.is_synchronous_mode = sync_mode
            self.ha.is_quorum_commit_mode = quorum_commit
            with patch.object(self.ha.dcs, 'write_sync_state', Mock(return_value=True)) as write_sync_state:
                self.assertEqual(self.ha.run_cycle(), 'running post_bootstrap')
                self.assertEqual(self.ha.run_cycle(), 'initialized a new cluster')
                write_sync_state.assert_not_called()
            # reset the state so the next iteration of the loop starts from scratch
            self.ha.set_is_leader(False)

    def test_bootstrap_sync_write_failure(self):
        self.ha.cluster = get_cluster_bootstrapping_without_leader()
        self.ha.is_synchronous_mode = true
        self.ha.is_quorum_commit_mode = false
        self.p.is_running = true
        self.p.bootstrapping = True
        self.ha._async_response.complete(True)
        with patch.object(self.ha.dcs, 'write_sync_state', return_value=None) as write, \
                patch.object(self.ha.dcs, 'get_cluster', return_value=self.ha.cluster) as read, \
                patch.object(self.ha.dcs, 'initialize') as initialize, \
                patch.object(self.ha.dcs, 'set_config_value') as set_config, \
                patch.object(self.ha.dcs, 'take_leader') as take_leader, \
                patch.object(self.ha.dcs, 'cancel_initialization') as cancel, \
                patch.object(self.p, 'stop') as stop, patch.object(self.p, 'move_data_directory') as move, \
                patch.object(self.p, 'call_nowait') as callback:
            self.assertRaises(PatroniFatalException, self.ha.post_bootstrap)
            self.assertEqual(write.call_count, 2)
            self.assertEqual(read.call_count, 2)
            cancel.assert_called_once()
            stop.assert_called_once()
            move.assert_called_once()
            initialize.assert_not_called()
            set_config.assert_not_called()
            take_leader.assert_not_called()
            callback.assert_not_called()

    def test_bootstrap_cancel_preserves_initialize_key_if_stop_fails(self):
        with patch.object(self.p, 'stop', return_value=False) as stop, \
                patch.object(self.ha.dcs, 'cancel_initialization') as cancel, \
                patch.object(self.p, 'move_data_directory') as move:
            self.assertRaises(PatroniFatalException, self.ha.cancel_initialization)
            stop.assert_called_once()
            cancel.assert_not_called()
            move.assert_not_called()

    def test_bootstrap_cancel_stops_postgres_before_releasing_initialize_key(self):
        operations = Mock()
        operations.stop.return_value = True
        operations.cancel.side_effect = DCSError('unavailable')
        with patch.object(self.p, 'stop', side_effect=lambda *args, **kwargs: operations.stop()), \
                patch.object(self.p, 'move_data_directory', side_effect=lambda: operations.move()), \
                patch.object(self.ha.dcs, 'cancel_initialization', side_effect=lambda: operations.cancel()):
            self.assertRaises(PatroniFatalException, self.ha.cancel_initialization)
            self.assertEqual([c[0] for c in operations.mock_calls], ['stop', 'move', 'cancel'])

    def test_bootstrap_watchdog_failure_cleans_confirmed_sync_state(self):
        self.ha.cluster = get_cluster_bootstrapping_without_leader()
        self.ha.is_synchronous_mode = true
        self.ha.is_quorum_commit_mode = false
        self.p.is_running = true
        self.p.bootstrapping = True
        self.ha._async_response.complete(True)
        sync = SyncState(1, self.p.name, None, 0)
        operations = Mock()
        operations.stop.return_value = True
        with patch.object(self.ha.dcs, 'write_sync_state', return_value=sync), \
                patch.object(self.ha.watchdog, 'activate', return_value=False), \
                patch.object(self.p, 'stop', side_effect=lambda *args, **kwargs: operations.stop()), \
                patch.object(self.p, 'move_data_directory', side_effect=lambda: operations.move()), \
                patch.object(self.ha.dcs, 'delete_sync_state',
                             side_effect=lambda version: operations.delete(version)), \
                patch.object(self.ha.dcs, 'cancel_initialization', side_effect=lambda: operations.cancel()), \
                patch.object(self.ha.dcs, 'take_leader') as leader:
            self.assertRaises(PatroniFatalException, self.ha.post_bootstrap)
            leader.assert_not_called()
            self.assertEqual([c[0] for c in operations.mock_calls], ['stop', 'move', 'delete', 'cancel'])
            operations.delete.assert_called_once_with(sync.version)

    def test_bootstrap_sync_dcs_failure(self):
        self.ha.cluster = get_cluster_bootstrapping_without_leader()
        self.ha.is_synchronous_mode = true
        self.ha.is_quorum_commit_mode = false
        self.p.is_running = true
        self.p.bootstrapping = True
        self.ha._async_response.complete(True)
        with patch.object(self.ha.dcs, 'write_sync_state', side_effect=DCSError('unavailable')), \
                patch.object(self.ha.dcs, 'take_leader') as leader, \
                patch.object(self.ha.dcs, 'cancel_initialization', side_effect=DCSError('unavailable')), \
                patch.object(self.p, 'stop', return_value=True) as stop, \
                patch.object(self.p, 'move_data_directory') as move:
            self.assertRaises(PatroniFatalException, self.ha.post_bootstrap)
            leader.assert_not_called()
            stop.assert_called_once()
            move.assert_called_once()

    def test_bootstrap_sync_uses_existing_version(self):
        self.ha.cluster = get_cluster("", None, [], None, SyncState.empty('old-resource-version'))
        self.ha.is_synchronous_mode = true
        self.ha.is_quorum_commit_mode = false
        self.p.is_running = true
        self.p.bootstrapping = True
        self.ha._async_response.complete(True)
        with patch.object(self.ha.dcs, 'write_sync_state',
                          return_value=SyncState('new-resource-version', self.p.name, None, 0)) as write:
            self.assertEqual(self.ha.post_bootstrap(), 'initialized a new cluster')
            write.assert_called_once_with(self.p.name, [], 0, version='old-resource-version')

    def test_bootstrap_cancel_removes_unacknowledged_sync_state_conditionally(self):
        confirmed = get_cluster("", None, [], None, SyncState('observed-version', self.p.name, None, 0))
        with patch.object(self.p, 'stop', return_value=True), \
                patch.object(self.p, 'move_data_directory'), \
                patch.object(self.ha.dcs, 'get_cluster', return_value=confirmed), \
                patch.object(self.ha.dcs, 'delete_sync_state') as delete, \
                patch.object(self.ha.dcs, 'cancel_initialization'):
            self.assertRaises(PatroniFatalException, self.ha.cancel_initialization, sync_attempted=True)
            delete.assert_called_once_with('observed-version')

    def test_bootstrap_sync_unacknowledged_write(self):
        self.ha.cluster = get_cluster_bootstrapping_without_leader()
        self.ha.is_synchronous_mode = true
        self.ha.is_quorum_commit_mode = false
        self.p.is_running = true
        self.p.bootstrapping = True
        self.ha._async_response.complete(True)
        operations = Mock()
        with patch.object(self.ha.dcs, 'write_sync_state', side_effect=lambda *a, **kw: operations.write(*a, **kw)), \
                patch.object(self.ha.dcs, 'get_cluster', side_effect=lambda: operations.read()), \
                patch.object(self.ha.dcs, 'initialize', side_effect=lambda **kw: operations.initialize()), \
                patch.object(self.ha.dcs, 'set_config_value', side_effect=lambda *a: operations.configure()), \
                patch.object(self.ha.dcs, 'take_leader', side_effect=lambda: operations.leader()), \
                patch.object(self.p, 'call_nowait', side_effect=lambda *a: operations.callback(*a)):
            operations.write.side_effect = [None, SyncState(2, self.p.name, None, 0)]
            operations.read.return_value = get_cluster("", None, [], None, SyncState(1, self.p.name, None, 0))
            self.assertEqual(self.ha.post_bootstrap(), 'initialized a new cluster')
            self.assertEqual([c[0] for c in operations.mock_calls],
                             ['write', 'read', 'write', 'initialize', 'configure', 'leader', 'callback'])
            self.assertEqual(operations.write.call_args_list[-1].kwargs['version'], 1)

    def test_bootstrap_release_initialize_key_on_failure(self):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.e.initialize = true
        self.ha.bootstrap()
        self.p.is_running = false
        self.assertRaises(PatroniFatalException, self.ha.post_bootstrap)

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.connect', psycopg_connect)
    @patch('patroni.postgresql.mpp.citus.quote_ident', Mock())
    @patch.object(Postgresql, 'connection', Mock(return_value=None))
    def test_bootstrap_release_initialize_key_on_watchdog_failure(self):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.e.initialize = true
        self.ha.bootstrap()
        self.p.is_primary = true
        with patch.object(Watchdog, 'activate', Mock(return_value=False)), \
                patch('patroni.ha.logger.error') as mock_logger:
            self.assertEqual(self.ha.post_bootstrap(), 'running post_bootstrap')
            self.assertRaises(PatroniFatalException, self.ha.post_bootstrap)
            mock_logger.assert_any_call('Cancelling bootstrap because watchdog activation failed')

    @patch('patroni.psycopg.connect', psycopg_connect)
    def test_reinitialize(self):
        self.assertIsNotNone(self.ha.reinitialize())

        self.ha.cluster = get_cluster_initialized_with_leader()
        with patch.object(self.ha, 'load_cluster_from_dcs') as load:
            self.assertIsNone(self.ha.reinitialize(True, True))
            load.assert_called_once_with()
        self.ha._async_executor.schedule('reinitialize')
        self.assertIsNotNone(self.ha.reinitialize())

        # multi-site reinit
        me = Member(0, 'postgresql0', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5434/postgres',
                                           'state': PostgresqlState.RUNNING, 'site': 'dc1',
                                           'tags': {'clonefrom': True}})
        one = Member(0, 'one', 28, {'xlog_location': 100, 'state': PostgresqlState.RUNNING,
                                    'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5435/postgres',
                                    'site': 'dc1', 'tags': {'clonefrom': True}})
        another = Member(0, 'another', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                            'state': PostgresqlState.RUNNING, 'site': 'dc1',
                                            'tags': {'clonefrom': True}})
        yetanother = Member(0, 'yetanother', 28, {'conn_url': 'postgres://replicator:rep-pass@127.0.0.1:5433/postgres',
                                                  'state': PostgresqlState.RUNNING, 'site': 'dc2',
                                                  'tags': {'clonefrom': True}})
        self.ha.cluster = Cluster(True, {}, Leader(-1, 28, one), Status(0, {}, [], 'dc1'),
                                  [me, one, another, yetanother], None, SyncState.empty(), None, None, None)
        global_config.update(self.ha.cluster)
        self.ha._async_executor._scheduled_action = None
        with patch('patroni.ha.logger.info') as mock_info:
            # local replica
            self.assertIsNone(self.ha.reinitialize())
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('bootstrapped %s', "from replica 'another'"))

            # only leader is left locally
            mock_info.reset_mock()
            self.ha.cluster.members[2].data['site'] = 'dc2'
            self.assertIsNone(self.ha.reinitialize())
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('bootstrapped %s', "from leader 'one'"))

            # all are remote
            mock_info.reset_mock()
            self.ha.cluster.members[1].data['site'] = 'dc2'
            self.ha.cluster.members.pop(2)
            self.assertIsNone(self.ha.reinitialize())
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('bootstrapped %s', "from replica 'yetanother'"))

        self.ha.state_handler.name = self.ha.cluster.leader.name
        self.assertIsNotNone(self.ha.reinitialize())

    def test_reinitialize_checks_shutdown_before_load(self):
        with patch.object(self.ha, '_async_executor') as executor:
            executor.__enter__.side_effect = self.ha.patroni.request_shutdown
            for _ in range(2):
                self.assertEqual(self.ha.reinitialize(force=True), 'shutdown already in progress')
            executor.__enter__.assert_called_once_with()
        self.ha.load_cluster_from_dcs.assert_not_called()

    def test_force_reinitialize_waits_without_executor_lock(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        executor = self.ha._async_executor
        action = executor.schedule('restart')
        started, release = Event(), Event()

        def work():
            started.set()
            release.wait(5)

        worker = Thread(target=executor.run, args=(action, work), daemon=True)
        request = Thread(target=self.ha.reinitialize, args=(True,), daemon=True)
        self.addCleanup(release.set)
        with patch.object(executor._cancellable, 'cancel', release.set), patch.object(executor, 'run_async') as run:
            worker.start()
            self.assertTrue(started.wait(3))
            request.start()
            request.join(3)
            self.assertFalse(request.is_alive(), 'forced reinitialize did not finish')
            run.assert_called_once()

    @patch('time.sleep', Mock())
    def test_restart(self):
        self.assertEqual(self.ha.restart({}), (True, 'restarted successfully'))
        self.p.restart = Mock(return_value=None)
        self.assertEqual(self.ha.restart({}), (False, 'postgres is still starting'))
        self.p.restart = false
        self.assertEqual(self.ha.restart({}), (False, PostgresqlState.RESTART_FAILED))
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha._async_executor.schedule('reinitialize')
        self.assertEqual(self.ha.restart({}), (False, 'reinitialize already in progress'))
        with patch.object(self.ha, "restart_matches", return_value=False):
            self.assertEqual(self.ha.restart({'foo': 'bar'}), (False, "restart conditions are not satisfied"))

    def test_force_reinitialize_before_restart_dispatch(self):
        before = get_cluster_initialized_with_leader()
        after = get_cluster(SYSID, Leader(0, 0, before.members[1]), before.members, None, SyncState.empty())
        del self.ha.load_cluster_from_dcs
        self.ha.dcs.get_cluster = Mock(side_effect=[before, after])
        executor = self.ha._async_executor
        run = executor.run

        def reinitialize_then_run(*args):
            self.assertIsNone(self.ha.reinitialize(force=True, from_leader=True))
            return run(*args)

        with patch.object(executor, 'run', reinitialize_then_run), patch.object(executor, 'run_async') as dispatch, \
                patch.object(self.p, 'restart') as restart, patch.object(self.ha, '_do_reinitialize') as reinitialize:
            self.assertFalse(self.ha.restart({})[0])
            restart.assert_not_called()
            self.assertEqual(executor.scheduled_action, 'reinitialize')
            run(*dispatch.call_args[0], **dispatch.call_args[1])
            reinitialize.assert_called_once_with(after, True)

    def test_force_reinitialize_during_election(self):
        before = get_cluster_initialized_with_leader()
        local = before.members[1]
        self.p.name = local.name
        after = get_cluster(SYSID, Leader(0, 0, local), before.members, None, SyncState.empty())
        del self.ha.load_cluster_from_dcs  # Use the real load for both cluster views.
        self.ha.dcs.get_cluster = Mock(side_effect=[before, after])
        executor = self.ha._async_executor
        restart, cancel = executor.schedule('restart'), executor.cancel

        def elect_then_cancel(*args):
            executor.run(restart, false)
            executor.schedule('promote')
            cancel(*args)

        with patch.object(executor, 'cancel', elect_then_cancel), patch.object(executor, 'run_async') as dispatch:
            self.assertEqual(self.ha.reinitialize(force=True), 'I am the leader, can not reinitialize')
            dispatch.assert_not_called()
        self.assertEqual(executor.scheduled_action, 'promote')

        promotion = executor.current_action
        self.ha.dcs.get_cluster = Mock(return_value=before)
        with patch.object(executor, 'schedule', side_effect=AssertionError), \
                patch.object(executor, 'cancel', side_effect=AssertionError):
            for force in (False, True):
                self.ha.dcs.get_cluster.reset_mock()
                self.assertEqual(self.ha.reinitialize(force=force), 'promote already in progress')
                self.ha.dcs.get_cluster.assert_called_once_with()
        self.assertIs(executor.current_action, promotion)

    @patch('time.sleep', Mock())
    @patch.object(ConfigHandler, 'replace_pg_hba', Mock())
    @patch.object(ConfigHandler, 'replace_pg_ident', Mock())
    @patch.object(PostmasterProcess, 'start', Mock(return_value=MockPostmaster()))
    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_worker_restart(self):
        self.ha.has_lock = true
        self.ha.patroni.request = Mock()
        self.p.is_running = Mock(side_effect=[Mock(), False])
        self.assertEqual(self.ha.restart({}), (True, 'restarted successfully'))
        self.ha.patroni.request.assert_called()
        self.assertEqual(self.ha.patroni.request.call_args_list[0][0][3]['type'], 'before_demote')
        self.assertEqual(self.ha.patroni.request.call_args_list[1][0][3]['type'], 'after_promote')

    @patch('os.kill', Mock())
    def test_restart_in_progress(self):
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.ha._async_executor.schedule('restart')
            self.assertTrue(self.ha.restart_scheduled())
            self.assertEqual(self.ha.run_cycle(), 'restart in progress')

            self.ha.cluster = get_cluster_initialized_with_leader()
            self.assertEqual(self.ha.run_cycle(), 'restart in progress')

            self.ha.has_lock = true
            self.assertEqual(self.ha.run_cycle(), 'updated leader lock during restart')

            self.ha.update_lock = false
            self.p.set_role(PostgresqlRole.PRIMARY)
            with patch('patroni.async_executor.CriticalTask.cancel', Mock(return_value=False)), \
                    patch('patroni.async_executor.CriticalTask.result',
                          PropertyMock(return_value=PostmasterProcess(os.getpid())), create=True), \
                    patch('patroni.postgresql.Postgresql.terminate_starting_postmaster') as mock_terminate:
                self.assertEqual(self.ha.run_cycle(), 'lost leader lock during restart')
                mock_terminate.assert_called()

            self.ha.is_paused = true
            self.assertEqual(self.ha.run_cycle(), 'PAUSE: restart in progress')

    @patch.object(Watchdog, 'is_running', PropertyMock(return_value=True))
    def test_disable_watchdog_during_long_action_without_lock(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.p.is_primary = false
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)), \
                patch.object(Watchdog, 'disable') as mock_disable:
            # e.g. a forced reinitialize cancelled the promotion before the HA loop noticed the lost leader key
            self.ha._async_executor.schedule('reinitialize')
            self.assertEqual(self.ha.run_cycle(), 'reinitialize in progress')
            mock_disable.assert_called_once_with()

            # too late to cancel, the watchdog must stay armed
            self.ha._async_executor.reset_scheduled_action()
            self.ha._async_executor.schedule('promote')
            with self.ha._async_response:
                self.ha._async_response.complete(True)
            self.assertEqual(self.ha.run_cycle(), 'promote in progress')
            mock_disable.assert_called_once_with()

    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_manual_failover_from_leader(self):
        self.ha.has_lock = true  # I am the leader

        # to me
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, '', self.p.name, None, None))
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            mock_warning.assert_called_with('%s: I am already the leader, no need to %s', 'manual failover', 'failover')

        # to a site with no members
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, '', 'dc3', None, None))
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

        # to a non-existent candidate
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, '', 'blabla', None, None))
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            mock_warning.assert_called_with(
                '%s: no healthy members found, %s is not possible', 'manual failover', 'failover')

        # to an existent candidate
        self.ha.fetch_node_status = get_node_status()
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, '', 'b', None, None))
        self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        self.assertEqual(self.ha.run_cycle(), 'manual failover: demoting myself')

        # to a candidate on an older timeline
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(timeline=1)
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('Timeline %s of member %s is behind the cluster timeline %s', 1, 'b', 2))

        # to a lagging candidate
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(wal_position=1)
            self.ha.cluster.config.data.update({'maximum_lag_on_failover': 5})
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('Member %s exceeds maximum replication lag', 'b'))
            self.ha.cluster.members.pop()

    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_manual_switchover_from_leader(self):
        self.ha.has_lock = true  # I am the leader

        self.ha.fetch_node_status = get_node_status()

        # different leader specified in failover key, no candidate
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, 'blabla', '', None, None))
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            mock_warning.assert_called_with(
                '%s: leader name does not match: %s != %s', 'switchover', 'blabla', 'postgresql0')

        # to a site with no members
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'dc3', None, None))
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

        # no candidate
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, '', None, None))
        self.assertEqual(self.ha.run_cycle(), 'switchover: demoting myself')

        self.ha._rewind.rewind_or_reinitialize_needed_and_possible = true
        self.assertEqual(self.ha.run_cycle(), 'switchover: demoting myself')

        # other members with failover_limitation_s
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.cluster.members[0].data['api_url'] = None  # to test is_eligible
            self.ha.fetch_node_status = get_node_status(nofailover=True)
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0][0::2], ('Member %s is %s', 'not allowed to promote'))
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(watchdog_failed=True)
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0][0::2], ('Member %s is %s', 'not watchdog capable'))
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(timeline=1)
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0][0],
                             'Timeline %s of member %s is behind the cluster timeline %s')
            self.assertEqual(mock_info.call_args_list[0][0][1::2], (1, 2))
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(wal_position=1)
            self.ha.cluster.config.data.update({'maximum_lag_on_failover': 5})
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertEqual(mock_info.call_args_list[0][0][0], 'Member %s exceeds maximum replication lag')

    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_scheduled_switchover_from_leader(self):
        self.ha.has_lock = true  # I am the leader

        self.ha.fetch_node_status = get_node_status()

        # switchover scheduled time must include timezone
        with patch('patroni.ha.logger.warning') as mock_warning:
            scheduled = datetime.datetime.now()
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'blabla', scheduled, None))
            self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')
            self.assertIn('Incorrect value of scheduled_at: %s', mock_warning.call_args_list[0][0])

        # scheduled now
        scheduled = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=tzutc)
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'b', scheduled, None))
        self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        self.assertEqual('switchover: demoting myself', self.ha.run_cycle())

        # scheduled in the future
        with patch('patroni.ha.logger.info') as mock_info:
            scheduled = scheduled + datetime.timedelta(seconds=30)
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'blabla', scheduled, None))
            self.assertEqual('no action. I am (postgresql0), the leader with the lock', self.ha.run_cycle())
            self.assertIn('Awaiting %s at %s (in %.0f seconds)', mock_info.call_args_list[0][0])

        # stale value
        with patch('patroni.ha.logger.warning') as mock_warning:
            scheduled = scheduled + datetime.timedelta(seconds=-600)
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'b', scheduled, None))
            self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
            self.assertEqual('no action. I am (postgresql0), the leader with the lock', self.ha.run_cycle())
            self.assertIn('Found a stale %s value, cleaning up: %s', mock_warning.call_args_list[0][0])

    def test_manual_switchover_from_leader_in_pause(self):
        self.ha.has_lock = true  # I am the leader
        self.ha.is_paused = true

        # no candidate
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, '', None, None))
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.assertEqual('PAUSE: no action. I am (postgresql0), the leader with the lock', self.ha.run_cycle())
            mock_warning.assert_called_with(
                '%s is possible only to a specific candidate in a paused state', 'Switchover')

    def test_manual_failover_from_leader_in_pause(self):
        self.ha.has_lock = true
        self.ha.fetch_node_status = get_node_status()
        self.ha.is_paused = true

        # failover from me, candidate is healthy
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, None, 'b', None, None))
        self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        self.assertEqual('PAUSE: manual failover: demoting myself', self.ha.run_cycle())
        self.ha.cluster.members.pop()

    def test_manual_failover_from_leader_in_synchronous_mode(self):
        self.ha.is_synchronous_mode = true
        self.ha.process_sync_replication = Mock()
        self.ha.fetch_node_status = get_node_status()

        # I am the leader
        self.p.is_primary = true
        self.ha.has_lock = true

        # the candidate is not in sync members but we allow failover to an async candidate
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, None, 'b', None, None),
                                                              sync=(self.p.name, 'a'))
        self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        self.assertEqual('manual failover: demoting myself', self.ha.run_cycle())
        self.ha.cluster.members.pop()

    def test_manual_switchover_from_leader_in_synchronous_mode(self):
        self.ha.is_synchronous_mode = true
        self.ha.process_sync_replication = Mock()

        # I am the leader
        self.p.is_primary = true
        self.ha.has_lock = true

        # candidate specified is not in sync members
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'a', None, None),
                                                                  sync=(self.p.name, 'blabla'))
            self.assertEqual('no action. I am (postgresql0), the leader with the lock', self.ha.run_cycle())
            self.assertEqual(mock_warning.call_args_list[0][0],
                             ('%s candidate=%s does not match with sync_standbys=%s', 'Switchover', 'a', 'blabla'))

        # the candidate is in sync members and is healthy
        self.ha.fetch_node_status = get_node_status(wal_position=305419896)
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, self.p.name, 'a', None, None),
                                                              sync=(self.p.name, 'a'))
        self.ha.cluster.members.append(Member(0, 'a', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        self.assertEqual('switchover: demoting myself', self.ha.run_cycle())

        # the candidate is in sync members but is not healthy
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(nofailover=true)
            self.assertEqual('no action. I am (postgresql0), the leader with the lock', self.ha.run_cycle())
            self.assertEqual(mock_info.call_args_list[0][0], ('Member %s is %s', 'a', 'not allowed to promote'))

    def test_manual_failover_process_no_leader(self):
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)

        # failover to another member, fetch_node_status for candidate fails
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'leader', None, None))
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
            self.assertEqual(mock_warning.call_args_list[1][0],
                             ('%s: member %s is %s', 'manual failover', 'leader', 'not reachable'))

        # failover to another member, candidate is accessible, in_recovery
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.fetch_node_status = get_node_status()
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # set nofailover flag to True for all members of the cluster
        # this should elect the current member, as we are not going to call the API for it.
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'other', None, None))
        self.ha.fetch_node_status = get_node_status(nofailover=True)
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')

        # failover to me but I am set to nofailover. In no case I should be elected as a leader
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'postgresql0', None, None))
        self.ha.patroni.nofailover = True
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because I am not allowed to promote')

        self.ha.patroni.nofailover = False

        # failover to another member that is on an older timeline (only failover_limitation() is checked)
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'b', None, None))
            self.ha.cluster.members.append(Member(0, 'b', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
            self.ha.fetch_node_status = get_node_status(timeline=1)
            self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')
            mock_info.assert_called_with('%s: to %s, i am %s', 'manual failover', 'b', 'postgresql0')

        # failover to another member lagging behind the cluster_lsn (only failover_limitation() is checked)
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.cluster.config.data.update({'maximum_lag_on_failover': 5})
            self.ha.fetch_node_status = get_node_status(wal_position=1)
            self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')
            mock_info.assert_called_with('%s: to %s, i am %s', 'manual failover', 'b', 'postgresql0')

    def test_manual_switchover_process_no_leader(self):
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)

        # I was the leader, other members are healthy
        self.ha.fetch_node_status = get_node_status()
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, self.p.name, '', None, None))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # I was the leader, I am the only healthy member
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(reachable=False)  # inaccessible, in_recovery
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
            self.assertEqual(mock_info.call_args_list[0][0][0::2], ('Member %s is %s', 'not reachable'))

        # same but with no members in target failover site
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.fetch_node_status = get_node_status(reachable=False)
            self.p.set_role(PostgresqlRole.REPLICA)
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, self.p.name, '', None, 'dc2'))
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')

        # switchover to a different site
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc2'))
            self.ha.cluster.members[1].data['site'] = 'dc2'
            self.ha.fetch_node_status = get_node_status(site='dc2')
            self.p.set_role(PostgresqlRole.REPLICA)
            self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')
            mock_info.assert_called_with('%s to the requested site %s is possible, while my site is %s',
                                         'Switchover', 'dc2', 'dc1')

        # switchover to my site
        with patch('patroni.ha.logger.info') as mock_info:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc1'))
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')

    def test_manual_failover_process_no_leader_in_synchronous_mode(self):
        self.ha.is_synchronous_mode = true
        self.p.is_primary = false
        self.ha.fetch_node_status = get_node_status(nofailover=True)  # other nodes are not healthy

        # manual failover when our name (postgresql0) isn't in the /sync key and the candidate node is not available
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'other', None, None),
                                                                 sync=('leader1', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # to my site, but my name is not in sync nodes list
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', None, None, 'dc1'),
                                                                 sync=('leader1', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # manual failover when the candidate node isn't available but our name is in the /sync key
        # while other sync node is nofailover
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'other', None, None),
                                                                     sync=('leader1', 'postgresql0'))
            self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
            self.assertEqual(mock_warning.call_args_list[0][0],
                             ('%s: member %s is %s', 'manual failover', 'other', 'not allowed to promote'))

        # manual failover to our node (postgresql0),
        # which name is not in sync nodes list (some sync nodes are available)
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'postgresql0', None, None),
                                                                 sync=('leader1', 'other'))
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')

    def test_manual_switchover_process_no_leader_in_synchronous_mode(self):
        self.ha.is_synchronous_mode = true
        self.p.is_primary = false

        # to a specific node, which name doesn't match our name (postgresql0)
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', 'other', None, None),
                                                                 sync=('leader1', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # to my site, but my name is not in sync nodes list
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc1'),
                                                                 sync=('leader1', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # to our node (postgresql0), which name is not in sync nodes list
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', 'postgresql0',
                                                                                   None, None),
                                                                 sync=('leader1', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # without candidate, our name (postgresql0) is not in the sync nodes list
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', '', None, None),
                                                                 sync=('leader', 'blabla'))
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because i am not the healthiest node')

        # switchover from a specific leader, but the only sync node (us, postgresql0) has nofailover tag
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', '', None, None),
                                                                 sync=('postgresql0', None))
        self.ha.patroni.nofailover = True
        self.assertEqual(self.ha.run_cycle(), 'following a different leader because I am not allowed to promote')

    def test_manual_failover_process_no_leader_in_pause(self):
        self.ha.is_paused = true

        # I am running as primary, cluster is unlocked, the candidate is allowed to promote
        # but we are in pause
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, '', 'other', None, None))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: continue to run as primary without lock')

    def test_manual_switchover_process_no_leader_in_pause(self):
        self.ha.is_paused = true

        # I am running as primary, cluster is unlocked, no candidate specified
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', '', None, None))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: continue to run as primary without lock')

        # the candidate is not running
        with patch('patroni.ha.logger.warning') as mock_warning:
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', 'blabla',
                                                                                       None, None))
            self.assertEqual('PAUSE: acquired session lock as a leader', self.ha.run_cycle())
            self.assertEqual(
                mock_warning.call_args_list[0][0],
                ('%s: removing failover key because failover candidate is not running', 'switchover'))

        # switchover to me, I am not leader
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', self.p.name,
                                                                                   None, None))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: promoted self to leader by acquiring session lock')

        # to my site
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.patroni.site = 'dc2'
        self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc2'))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: no action. I am (postgresql0)')

    def test_is_healthiest_node(self):
        self.ha.is_failsafe_mode = true
        self.ha.state_handler.is_primary = false
        self.ha.patroni.nofailover = False
        self.ha.fetch_node_status = get_node_status()
        self.ha.dcs._last_failsafe = {'foo': ''}
        self.assertFalse(self.ha.is_healthiest_node())
        self.ha.dcs._last_failsafe = {'postgresql0': ''}
        self.assertTrue(self.ha.is_healthiest_node())
        self.ha.dcs._last_failsafe = None
        with patch.object(Watchdog, 'is_healthy', PropertyMock(return_value=False)):
            self.assertFalse(self.ha.is_healthiest_node())
        with patch('patroni.postgresql.Postgresql.is_starting', return_value=True):
            self.assertFalse(self.ha.is_healthiest_node())
        self.ha.is_paused = true
        self.assertFalse(self.ha.is_healthiest_node())

    def test__is_healthiest_node(self):
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('postgresql1', self.p.name))
        global_config.update(self.ha.cluster)
        self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        self.ha.fetch_node_status = get_node_status()  # accessible, in_recovery
        self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        self.ha.fetch_node_status = get_node_status(in_recovery=False)  # accessible, not in_recovery
        self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        self.ha.fetch_node_status = get_node_status(failover_priority=2)  # accessible, in_recovery, higher priority
        self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        # if there is a higher-priority node but it has a lower WAL position then this node should race
        self.ha.fetch_node_status = get_node_status(failover_priority=6, wal_position=9)
        self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        # if the old leader is a higher-priority node on the same WAL position then this node should race
        self.ha.fetch_node_status = get_node_status(failover_priority=6)
        self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members, leader=self.ha.old_cluster.leader))
        self.ha.fetch_node_status = get_node_status(wal_position=11)  # accessible, in_recovery, wal position ahead
        self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        with patch.object(Ha, 'is_synchronous_mode', Mock(return_value=True)):
            # in synchronous_mode consider us healthy if the former leader is accessible in read-only and ahead of us
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            self.ha.cluster = get_cluster_initialized_without_leader(sync=('postgresql1', self.p.name + ',other'))
            self.ha.fetch_node_status = get_node_status(failover_priority=10, wal_position=10)
            # in synchronous_mode we need to respect failover_priority
            with patch('patroni.ha.logger.info') as mock_info:
                self.assertFalse(self.ha._is_healthiest_node(self.ha.cluster.members))
                self.assertEqual(
                    mock_info.call_args_list[0][0][0],
                    '%s has equally tolerable WAL position and priority %s, while this node has priority %s')
                self.assertEqual(mock_info.call_args_list[0][0][2:], (10, 1))
        self.ha.fetch_node_status = get_node_status(wal_position=11)  # accessible, in_recovery, wal position ahead
        self.ha.cluster.config.data.update({'maximum_lag_on_failover': 5})
        global_config.update(self.ha.cluster)
        with patch('patroni.postgresql.Postgresql.last_operation', return_value=1):
            self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        with patch('patroni.postgresql.Postgresql.replica_cached_timeline', return_value=None):
            self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        with patch('patroni.postgresql.Postgresql.replica_cached_timeline', return_value=1):
            self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        self.ha.patroni.nofailover = True
        self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        self.ha.patroni.nofailover = None
        self.ha.patroni.failover_priority = 0
        self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
        # multisite
        with patch('patroni.ha.logger.info') as mock_info, \
             patch('patroni.postgresql.Postgresql.last_operation', return_value=12):
            # local failover to my site (other node is nofailover)
            self.ha.fetch_node_status = get_node_status(wal_position=12, nofailover=True)
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            mock_info.reset_mock()

            self.ha.patroni.site = 'dc2'
            # no eligible local memebers (local node is nofailover)
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('No members in the current site. Performing cross-site %s', 'failover'))
            mock_info.reset_mock()
            # local node is behind some remote node (me), lag is tolerable
            self.ha.fetch_node_status = get_node_status(wal_position=10)
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('No members in the current site. Performing cross-site %s', 'failover'))
            mock_info.reset_mock()
            # local failover possible (although my failover priority is higher)
            self.ha.patroni.failover_priority = 2
            self.ha.fetch_node_status = get_node_status(wal_position=12, failover_priority=1)
            self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('Local %s in the current site %s is possible, while my site is %s',
                              'failover', 'dc1', 'dc2'))
            # manual switchover to a site
            # to my site
            mock_info.reset_mock()
            self.ha.fetch_node_status = get_node_status(wal_position=12, site='dc2')
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc2'))
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            # to a remote site with no eligible members, while I am in another remote site
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc3'))
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            # to a remote site, while I am in the last leader's site
            self.ha.patroni.site = 'dc1'
            self.assertFalse(self.ha._is_healthiest_node(self.ha.old_cluster.members))
            self.assertEqual(mock_info.call_args_list[0][0],
                             ('%s to the requested site %s is not possible, I am in the last leader\'s site '
                              '%s, prefer failover to a remote site', 'switchover', 'dc3', 'dc1'))
            # to the last leader's site with no eligible members, while I am in a remote site
            self.ha.patroni.site = 'dc2'
            self.ha.cluster = get_cluster_initialized_without_leader(failover=Failover(0, 'leader', None, None, 'dc1'))
            self.assertTrue(self.ha._is_healthiest_node(self.ha.old_cluster.members))

    def test__is_healthiest_node_peer_on_older_timeline(self):
        self.p.is_primary = false
        history = TimelineHistory(1, '[]', [(1, 5, 'x'), (2, 8, 'x')])
        self.ha.cluster = get_cluster_initialized_without_leader()
        global_config.update(self.ha.cluster)
        members = self.ha.old_cluster.members
        with patch.object(Cluster, 'timeline', PropertyMock(return_value=3)), \
                patch.object(Cluster, 'history', PropertyMock(return_value=history)), \
                patch('patroni.postgresql.Postgresql.replica_cached_timeline', return_value=3):
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=9)
            with patch('patroni.ha.logger.info') as mock_info:
                self.assertTrue(self.ha._is_healthiest_node(members))
                self.assertIn('Ignoring %s being ahead of us', mock_info.call_args_list[0][0][0])
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=8)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=3, replay_lsn=11)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=0)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=None)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=9)
            with patch.object(Ha, 'check_timeline', Mock(return_value=False)):
                self.assertFalse(self.ha._is_healthiest_node(members))

            self.ha.fetch_node_status = get_node_status(timeline=2, failover_priority=2, replay_lsn=9)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, failover_priority=2, replay_lsn=8)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=3, failover_priority=2)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=None, failover_priority=2)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, failover_priority=2, replay_lsn=9)
            with patch.object(Ha, 'check_timeline', Mock(return_value=False)):
                self.assertFalse(self.ha._is_healthiest_node(members))

            self.ha.fetch_node_status = get_node_status(in_recovery=False, timeline=2, replay_lsn=9)
            self.assertFalse(self.ha._is_healthiest_node(members))

            self.ha.patroni.site = 'dc2'
            self.ha.fetch_node_status = get_node_status(timeline=3)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, replay_lsn=9)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, replay_lsn=8)
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.cluster = get_cluster_initialized_without_leader(
                failover=Failover(0, 'leader', None, None, 'dc1'))
            self.ha.fetch_node_status = get_node_status(timeline=3, site='dc1')
            self.assertFalse(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, site='dc1', replay_lsn=9)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(timeline=2, site='dc1', replay_lsn=8)
            self.assertFalse(self.ha._is_healthiest_node(members))

    def test__is_healthiest_node_peer_switchpoint_unknown(self):
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_without_leader()
        global_config.update(self.ha.cluster)
        members = self.ha.old_cluster.members
        with patch.object(Cluster, 'timeline', PropertyMock(return_value=3)), \
                patch('patroni.postgresql.Postgresql.replica_cached_timeline', return_value=3):
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=11)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=10)
            self.assertFalse(self.ha._is_healthiest_node(members))
            bad_history = TimelineHistory(1, '[]', [('a', 'b')])
            with patch.object(Cluster, 'history', PropertyMock(return_value=bad_history)):
                self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=11)
                self.assertTrue(self.ha._is_healthiest_node(members))

    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    @patch.object(Postgresql, 'supports_multiple_sync', PropertyMock(return_value=True))
    def test__is_healthiest_node_quorum_vote_from_older_timeline(self):
        self.p.is_primary = false
        history = TimelineHistory(1, '[]', [(1, 5, 'x'), (2, 8, 'x')])
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('leader', self.p.name + ',other', 1))
        global_config.update(self.ha.cluster)
        members = self.ha.cluster.members
        with patch.object(Cluster, 'timeline', PropertyMock(return_value=3)), \
                patch.object(Cluster, 'history', PropertyMock(return_value=history)), \
                patch('patroni.postgresql.Postgresql.replica_cached_timeline', return_value=3):
            self.ha.fetch_node_status = get_node_status(wal_position=9, timeline=2, replay_lsn=9)
            with patch('patroni.ha.logger.info') as mock_info:
                self.assertTrue(self.ha._is_healthiest_node(members))
                self.assertIn('Got quorum vote from %s', [c[0][0] for c in mock_info.call_args_list])
            # diverged voter ahead of us still votes, but only if the divergence is proven by a known switchpoint
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=9)
            self.assertTrue(self.ha._is_healthiest_node(members))
            self.ha.fetch_node_status = get_node_status(wal_position=11, timeline=2, replay_lsn=11)
            with patch.object(Cluster, 'history', PropertyMock(return_value=None)):
                self.assertFalse(self.ha._is_healthiest_node(members))

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    def test__is_healthiest_node_respects_quorum_in_sync_key(self):
        # synchronous_mode was switched from quorum to on, but /sync key still contains a non-zero quorum
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('leader', self.p.name + ',other', 1))
        global_config.update(self.ha.cluster)
        self.ha.fetch_node_status = get_node_status(reachable=False)
        self.assertFalse(self.ha._is_healthiest_node(self.ha.cluster.members))
        self.ha.fetch_node_status = get_node_status()
        self.assertTrue(self.ha._is_healthiest_node(self.ha.cluster.members))

    def test_fetch_node_status(self):
        member = Member(0, 'test', 1, {'api_url': 'http://127.0.0.1:8011/patroni'})
        self.ha.fetch_node_status(member)
        member = Member(0, 'test', 1, {'api_url': 'http://localhost:8011/patroni'})
        self.ha.patroni.request = Mock()
        self.ha.patroni.request.return_value.data = b'{"wal":{"location":1},"role":"primary"}'
        ret = self.ha.fetch_node_status(member)
        self.assertFalse(ret.in_recovery)

    @patch.object(Rewind, 'pg_rewind', true)
    @patch.object(Rewind, 'check_leader_is_not_in_recovery', true)
    @patch('os.listdir', Mock(return_value=[]))
    @patch('patroni.postgresql.rewind.fsync_dir', Mock())
    @patch.object(Postgresql, 'call_nowait')
    def test_post_recover(self, mock_call_nowait):
        self.p.is_running = false
        self.ha.has_lock = true
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.assertEqual(self.ha.post_recover(), 'removed leader key after trying and failing to start postgres')
        self.assertEqual(self.p.role, PostgresqlRole.DEMOTED)
        mock_call_nowait.assert_called_once_with(CallbackAction.ON_ROLE_CHANGE)
        self.ha.has_lock = false
        self.assertEqual(self.ha.post_recover(), 'failed to start postgres')
        leader = Leader(0, 0, Member(0, 'l', 2, {"version": "1.6", "conn_url": "postgres://a", "role": "primary"}))
        self.ha._rewind.execute(leader)
        self.p.is_running = true
        self.assertIsNone(self.ha.post_recover())

    def test_schedule_future_restart(self):
        def finish_previous_restart():
            self.p.postmaster_start_time.return_value = 'new postmaster'
            self.ha.patroni.scheduled_restart = {}

        with patch.object(self.ha, '_async_executor') as lock:
            lock.__enter__.side_effect = finish_previous_restart
            self.assertTrue(self.ha.schedule_future_restart({'schedule': future_restart_time}))
        self.assertEqual(self.ha.patroni.scheduled_restart['postmaster_start_time'], 'new postmaster')
        self.assertFalse(self.ha.schedule_future_restart({'schedule': future_restart_time}))
        self.assertTrue(self.ha.delete_future_restart())
        with patch.object(self.p, 'postmaster_start_time', side_effect=self.ha.patroni.request_shutdown) as query:
            for _ in range(2):
                self.assertIs(self.ha.schedule_future_restart({'schedule': future_restart_time}), False)
            query.assert_called_once_with()
        self.assertEqual(self.ha.patroni.scheduled_restart, {})

    def test_restart_requests_after_sigterm(self):
        for method, args, expected in ((self.ha.restart, ({},), (False, 'shutdown already in progress')),
                                       (self.ha.schedule_future_restart, ({'schedule': future_restart_time},), False),
                                       (self.ha.delete_future_restart, (), False)):
            self.ha.patroni.received_sigterm = False
            with self.subTest(method=method.__name__), \
                    patch.object(self.ha, '_async_executor', wraps=self.ha._async_executor) as executor:
                executor.__enter__.side_effect = self.ha.patroni.request_shutdown
                for _ in range(2):
                    self.assertEqual(method(*args), expected)
                executor.__enter__.assert_called_once_with()
        self.p.postmaster_start_time.assert_not_called()
        self.assertEqual(self.ha.patroni.scheduled_restart['schedule'], future_restart_time)

    def test_evaluate_scheduled_restart(self):
        self.p.postmaster_start_time = Mock(return_value=str(postmaster_start_time))
        # restart already in progress
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.assertIsNone(self.ha.evaluate_scheduled_restart())
        # restart while the postmaster has been already restarted, fails
        with patch.object(self.ha,
                          'future_restart_scheduled',
                          Mock(return_value={'postmaster_start_time':
                                             str(postmaster_start_time - datetime.timedelta(days=1)),
                                             'schedule': str(future_restart_time)})):
            self.assertIsNone(self.ha.evaluate_scheduled_restart())
        with patch.object(self.ha,
                          'future_restart_scheduled',
                          Mock(return_value={'postmaster_start_time': str(postmaster_start_time),
                                             'schedule': str(future_restart_time)})):
            with patch.object(self.ha,
                              'should_run_scheduled_action', Mock(return_value=True)):
                # restart in the future, ok
                self.assertIsNotNone(self.ha.evaluate_scheduled_restart())
                with patch.object(self.ha, 'restart', Mock(return_value=(False, "Test"))):
                    # restart in the future, bit the actual restart failed
                    self.assertIsNone(self.ha.evaluate_scheduled_restart())

    def test_scheduled_restart(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        with patch.object(self.ha, "evaluate_scheduled_restart", Mock(return_value="restart scheduled")):
            self.assertEqual(self.ha.run_cycle(), "restart scheduled")

    def test_restart_matches(self):
        self.p._role = PostgresqlRole.REPLICA
        self.p._connection.server_version = 90500
        self.p._pending_restart = True
        self.assertFalse(self.ha.restart_matches("primary", "9.5.0", True))
        self.assertFalse(self.ha.restart_matches("replica", "9.4.3", True))
        self.p._pending_restart = False
        self.assertFalse(self.ha.restart_matches("replica", "9.5.2", True))
        self.assertTrue(self.ha.restart_matches("replica", "9.5.2", False))

    def test_process_healthy_cluster_in_pause(self):
        self.p.is_primary = false
        self.ha.is_paused = true
        self.p.name = 'leader'
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: removed leader lock because postgres is not running as primary')
        self.ha.cluster = get_cluster_initialized_with_leader(Failover(0, '', self.p.name, None, None))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: waiting to become primary after promote...')

    @patch('patroni.postgresql.mtime', Mock(return_value=1588316884))
    @patch('builtins.open', mock_open(read_data='1\t0/40159C0\tno recovery target specified\n'))
    def test_process_healthy_standby_cluster_as_standby_leader(self):
        self.p.is_primary = false
        self.p.name = 'leader'
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.p.config.check_recovery_conf = Mock(return_value=(False, False))
        self.ha._leader_timeline = 1
        self.assertEqual(self.ha.run_cycle(), 'promoted self to a standby leader because i had the session lock')
        self.ha.load_cluster_from_dcs.reset_mock()
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (leader), the standby leader with the lock')
        self.ha.load_cluster_from_dcs.assert_called_once_with()
        self.p.set_role(PostgresqlRole.REPLICA)
        self.p.config.check_recovery_conf = Mock(return_value=(True, False))
        self.assertEqual(self.ha.run_cycle(), 'promoted self to a standby leader because i had the session lock')

    def test_process_healthy_standby_cluster_as_cascade_replica(self):
        self.p.is_primary = false
        self.p.name = 'replica'
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.assertEqual(self.ha.run_cycle(),
                         'no action. I am (replica), a secondary, and following a standby leader (leader)')
        with patch.object(Leader, 'conn_url', PropertyMock(return_value='')):
            self.assertEqual(self.ha.run_cycle(), 'continue following the old known standby leader')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=True))
    def test_process_unhealthy_standby_cluster_as_standby_leader(self):
        self.p.is_primary = false
        self.p.name = 'leader'
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.ha.sysid_valid = true
        self.p._sysid = True
        self.assertEqual(self.ha.run_cycle(), 'promoted self to a standby leader by acquiring session lock')
        # at the beginning of the HA loop and after acquiring the leader lock
        self.assertEqual(self.ha.load_cluster_from_dcs.call_count, 2)

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=True))
    def test_process_unhealthy_standby_cluster_as_standby_leader_in_pause(self):
        self.ha.is_paused = true
        self.p.is_primary = false
        self.p.name = 'leader'
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        global_config.update(self.ha.cluster)
        self.ha.sysid_valid = true
        self.p._sysid = True
        with patch.object(ConfigHandler, 'recovery_params_match', Mock(return_value=False)):
            self.assertFalse(self.ha.is_healthiest_node())
        with patch.object(ConfigHandler, 'recovery_params_match', Mock(return_value=True)) as mock_match:
            self.ha.patroni.nostream = True
            self.assertFalse(self.ha.is_healthiest_node())
            self.ha.patroni.nostream = False
            self.p._sysid = '1'
            self.assertFalse(self.ha.is_healthiest_node())
            self.p._sysid = True
            self.assertEqual(self.ha.run_cycle(), 'PAUSE: promoted self to a standby leader by acquiring session lock')
            self.assertIsInstance(mock_match.call_args[0][0], RemoteMember)

    @patch.object(Rewind, 'rewind_or_reinitialize_needed_and_possible', Mock(return_value=True))
    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    def test_process_unhealthy_standby_cluster_as_cascade_replica(self):
        self.p.is_primary = false
        self.p.name = PostgresqlRole.REPLICA
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.assertTrue(self.ha.run_cycle().startswith('running pg_rewind from remote_member:'))

    def test_recover_unhealthy_leader_in_standby_cluster(self):
        self.p.is_primary = false
        self.p.name = 'leader'
        self.p.is_running = false
        self.p.follow = false
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.assertEqual(self.ha.run_cycle(), 'starting as a standby leader because i had the session lock')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=True))
    def test_recover_unhealthy_unlocked_standby_cluster(self):
        self.p.is_primary = false
        self.p.name = 'leader'
        self.p.is_running = false
        self.p.follow = false
        self.ha.cluster = get_standby_cluster_initialized_with_only_leader()
        self.ha.has_lock = false
        self.assertEqual(self.ha.run_cycle(), 'trying to follow a remote member because standby cluster is unhealthy')

    def test_failed_to_update_lock_in_pause(self):
        self.ha.update_lock = false
        self.ha.is_paused = true
        self.p.name = 'leader'
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.assertEqual(self.ha.run_cycle(),
                         'PAUSE: continue to run as primary after failing to update leader lock in DCS')

    def test_postgres_unhealthy_in_pause(self):
        self.p.is_primary = false
        self.ha.is_paused = true
        with patch.object(Postgresql, 'cb_called', PropertyMock(return_value=True)), \
                patch.object(Rewind, 'trigger_check_diverged_lsn') as mock_rewind_check:
            self.ha.patroni.nofailover = True
            self.assertEqual(self.ha.run_cycle(), 'PAUSE: no action. I am (postgresql0)')
            mock_rewind_check.assert_not_called()
        self.p.is_healthy = false
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: postgres is not running')
        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: removed leader lock because postgres is not running')

    def test_no_etcd_connection_in_pause(self):
        self.ha.is_paused = true
        self.ha.load_cluster_from_dcs = Mock(side_effect=DCSError('Etcd is not responding properly'))
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: DCS is not accessible')

    @patch('patroni.ha.Ha.update_lock', return_value=True)
    @patch('patroni.ha.Ha.demote')
    def test_starting_timeout(self, demote, update_lock):
        def check_calls(seq):
            for mock, called in seq:
                if called:
                    mock.assert_called_once()
                else:
                    mock.assert_not_called()
                mock.reset_mock()
        self.ha.has_lock = true
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.p.check_for_startup = true
        self.p.time_in_state = lambda: 30
        self.assertEqual(self.ha.run_cycle(), 'PostgreSQL is still starting up, 270 seconds until timeout')
        check_calls([(update_lock, True), (demote, False)])

        self.p.time_in_state = lambda: 350
        self.ha.fetch_node_status = get_node_status(reachable=False)  # inaccessible, in_recovery
        self.assertEqual(self.ha.run_cycle(),
                         'primary start has timed out, but continuing to wait because failover is not possible')
        check_calls([(update_lock, True), (demote, False)])

        self.ha.fetch_node_status = get_node_status()  # accessible, in_recovery
        self.assertEqual(self.ha.run_cycle(), 'stopped PostgreSQL because of startup timeout')
        check_calls([(update_lock, True), (demote, True)])

        update_lock.return_value = False
        self.assertEqual(self.ha.run_cycle(), 'stopped PostgreSQL while starting up because leader key was lost')
        check_calls([(update_lock, True), (demote, True)])

        self.ha.has_lock = false
        self.p.is_primary = false
        self.assertEqual(self.ha.run_cycle(),
                         'no action. I am (postgresql0), a secondary, and following a leader (leader)')
        check_calls([(update_lock, False), (demote, False)])

    def test_manual_failover_while_starting(self):
        self.ha.has_lock = true
        self.p.check_for_startup = true
        f = Failover(0, self.p.name, '', None, None)
        self.ha.cluster = get_cluster_initialized_with_leader(f)
        self.ha.fetch_node_status = get_node_status()  # accessible, in_recovery
        self.assertEqual(self.ha.run_cycle(), 'switchover: demoting myself')

    @patch('patroni.ha.Ha.demote')
    def test_failover_immediately_on_zero_primary_start_timeout(self, demote):
        self.p.is_running = false
        self.ha.cluster = get_cluster_initialized_with_leader(sync=(self.p.name, 'other'))
        self.ha.cluster.config.data.update({'synchronous_mode': True, 'primary_start_timeout': 0})
        self.ha.has_lock = true
        self.ha.update_lock = true
        self.ha.fetch_node_status = get_node_status()  # accessible, in_recovery
        self.assertEqual(self.ha.run_cycle(), 'stopped PostgreSQL to fail over after a crash')
        demote.assert_called_once()

    def test_primary_stop_timeout(self):
        self.assertEqual(self.ha.primary_stop_timeout(), None)
        self.ha.cluster.config.data.update({'primary_stop_timeout': 30})
        global_config.update(self.ha.cluster)
        with patch.object(self.p, 'shutdown_fence', return_value=None) as fence, \
                patch.object(self.ha.watchdog, 'try_disable', return_value=True):
            for sync, timeout in ((True, 30), (False, None)):
                with patch.object(Ha, 'is_synchronous_mode', return_value=sync):
                    self.ha.shutdown_fence()
                    fence.assert_called_with(timeout)
        self.ha.cluster.config.data['primary_stop_timeout'] = None
        global_config.update(self.ha.cluster)
        self.assertIsNone(self.ha.primary_stop_timeout())

    @patch('patroni.postgresql.Postgresql.follow')
    def test_demote_immediate(self, follow):
        self.ha.has_lock = true
        self.e.get_cluster = Mock(return_value=get_cluster_initialized_without_leader())
        self.ha.demote('immediate')
        follow.assert_called_once_with(None, PostgresqlRole.REPLICA)

    @patch.object(Rewind, 'archive_shutdown_checkpoint_wal')
    @patch.object(Postgresql, 'follow')
    @patch.object(Postgresql, 'latest_checkpoint_locations', Mock(return_value=(7, 7)))
    @patch.object(Postgresql, 'get_guc_value',
                  Mock(side_effect=['off', 'command %f'] * 3 + ['on', 'command %f'] * 2))
    def test_demote_cluster(self, follow_mock, archive_mock):
        self.ha.has_lock = true
        self.p.name = 'leader'
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.e.get_cluster = Mock(return_value=self.ha.cluster)
        global_config.update(self.ha.cluster)
        self.p.set_role(PostgresqlRole.PRIMARY)
        self.ha.cluster.config.data.update({'standby_cluster': {'port': 5432}})

        # archiving is off
        self.assertEqual(self.ha.run_cycle(), 'cannot be a real primary in standby cluster')
        self.assertEqual(follow_mock.call_args[0][1], PostgresqlRole.STANDBY_LEADER)
        self.assertIsInstance(follow_mock.call_args[0][0], RemoteMember)
        archive_mock.assert_not_called()

        # archiving is off, long shut down, failover is not possible
        self.ha.is_failover_possible = false
        self.assertEqual(self.ha.run_cycle(), 'cannot be a real primary in standby cluster')
        self.assertEqual(follow_mock.call_args[0][1], PostgresqlRole.STANDBY_LEADER)
        self.assertIsInstance(follow_mock.call_args[0][0], RemoteMember)
        archive_mock.assert_not_called()

        # archiving is off, long shut down, failover is possible
        new_leader = Leader(0, 0,
                            Member(0, 'l', 2, {"version": "1.6", "conn_url": "postgres://a", "role": "primary"}))
        self.e.get_cluster.return_value = get_cluster(SYSID, new_leader, [new_leader], None, None)
        self.p.controldata = lambda: {'Database cluster state': 'shut down',
                                      'Database system identifier': SYSID, "Latest checkpoint's TimeLineID": '7'}
        self.ha.is_failover_possible = true
        self.assertEqual(self.ha.run_cycle(), 'cannot be a real primary in standby cluster')
        self.assertEqual(follow_mock.call_args[0], (new_leader, PostgresqlRole.REPLICA))
        archive_mock.assert_not_called()

        # archiving is on
        self.e.get_cluster.return_value = self.ha.cluster
        self.assertEqual(self.ha.run_cycle(), 'cannot be a real primary in standby cluster')
        self.assertEqual(follow_mock.call_args[0][1], PostgresqlRole.STANDBY_LEADER)
        self.assertIsInstance(follow_mock.call_args[0][0], RemoteMember)
        archive_mock.assert_called_once()
        archive_mock.reset_mock()

        self.ha.cluster.config.data.update({'standby_cluster': {'restore_command': 'foo', 'port': None}})
        self.assertEqual(self.ha.run_cycle(), 'cannot be a real primary in standby cluster')
        self.assertEqual(follow_mock.call_args[0][1], PostgresqlRole.STANDBY_LEADER)
        self.assertIsInstance(follow_mock.call_args[0][0], RemoteMember)
        archive_mock.assert_called_once()

    def test__process_multisync_replication(self):
        self.ha.has_lock = true
        mock_set_sync = self.p.sync_handler.set_synchronous_standby_names = Mock()
        mock_cfg_set_sync = self.p.config.set_synchronous_standby_names = Mock()
        self.p.name = 'leader'

        # Test sync key removed when sync mode disabled
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        with patch.object(self.ha.dcs, 'delete_sync_state') as mock_delete_sync:
            self.ha.run_cycle()
            mock_delete_sync.assert_called_once()
            mock_set_sync.assert_called_once_with(CaseInsensitiveSet())
            mock_cfg_set_sync.assert_called_once()

        mock_set_sync.reset_mock()
        mock_cfg_set_sync.reset_mock()
        # Test sync key not touched when not there
        self.ha.cluster = get_cluster_initialized_with_leader()
        with patch.object(self.ha.dcs, 'delete_sync_state') as mock_delete_sync:
            self.ha.run_cycle()
            mock_delete_sync.assert_not_called()
            mock_set_sync.assert_not_called()
            mock_cfg_set_sync.assert_called_once()

        mock_set_sync.reset_mock()
        mock_cfg_set_sync.reset_mock()

        self.ha.is_synchronous_mode = true

        # Test sync standby not touched when picking the same node
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1,
                                                                         CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(['other'])))
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        self.ha.run_cycle()
        mock_set_sync.assert_not_called()

        mock_set_sync.reset_mock()

        # Test sync standby is replaced when switching standbys
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 0, CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet(['other2'])))
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.ha.run_cycle()
        mock_set_sync.assert_called_once_with(CaseInsensitiveSet(['other2']))
        mock_cfg_set_sync.assert_not_called()

        # Test sync standby is replaced when new standby is joined
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1,
                                                                         CaseInsensitiveSet(['other2']),
                                                                         CaseInsensitiveSet(['other2']),
                                                                         CaseInsensitiveSet(['other2', 'other3'])))
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.ha.run_cycle()
        self.assertEqual(mock_set_sync.call_args_list[0][0], (CaseInsensitiveSet(['other2']),))
        self.assertEqual(mock_set_sync.call_args_list[1][0], (CaseInsensitiveSet(['other2', 'other3']),))
        mock_cfg_set_sync.assert_not_called()

        mock_set_sync.reset_mock()
        # Test sync standby is not disabled when updating dcs fails
        self.ha.dcs.write_sync_state = Mock(return_value=None)
        self.ha.run_cycle()
        mock_set_sync.assert_not_called()
        mock_cfg_set_sync.assert_not_called()

        mock_set_sync.reset_mock()
        # Test changing sync standby
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.ha.dcs.get_cluster = Mock(return_value=get_cluster_initialized_with_leader(sync=('leader', 'other')))
        # self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1,
                                                                         CaseInsensitiveSet(['other2']),
                                                                         CaseInsensitiveSet(['other2']),
                                                                         CaseInsensitiveSet(['other2'])))
        self.ha.run_cycle()
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 2)

        # Test updating sync standby key failed due to race
        self.ha.dcs.write_sync_state = Mock(side_effect=[SyncState.empty(), None])
        self.ha.run_cycle()
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 2)

        # Test updating sync standby key failed due to DCS being not accessible
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.ha.dcs.get_cluster = Mock(side_effect=DCSError('foo'))
        self.ha.run_cycle()

        # Test changing sync standby failed due to race
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.ha.dcs.get_cluster = Mock(return_value=get_cluster_initialized_with_leader(sync=('somebodyelse', None)))
        self.ha.run_cycle()
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 2)

        # Test that we stick with last known sync node when synchronous_mode_strict and no nodes available
        mock_set_sync.reset_mock()
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1, CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(), CaseInsensitiveSet()))
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.ha.run_cycle()
        mock_set_sync.assert_not_called()

        # Test sync set to '__patroni_strict_sync_replica_placeholder__' when synchronous_mode_strict is enabled
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', None))
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.ha.run_cycle()
        mock_set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)

        # Test ANY 1 (foo) -> foo transition
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('quorum', 1,
                                                                         CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo'])))
        self.ha.dcs.write_sync_state.reset_mock()
        mock_set_sync.reset_mock()
        self.ha.run_cycle()
        self.ha.dcs.write_sync_state.assert_not_called()
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0][0], CaseInsensitiveSet(['foo']))

        # strict mode, no nodes available, switching to local_only keeps the sync standby from the same site
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1,
                                                                         CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet()))
        self.ha.dcs.write_sync_state.reset_mock()
        mock_set_sync.reset_mock()
        self.p._site = 'dc1'
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
             patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)):
            self.ha.run_cycle()
            self.ha.dcs.write_sync_state.assert_not_called()
            mock_set_sync.assert_not_called()

            # and removes it when it is in another site
            self.ha.cluster.members[1].data['site'] = 'dc2'
            self.ha.run_cycle()
        self.ha.dcs.write_sync_state.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
        mock_set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)

        # in priority mode every voter has every commit, so only the one from another site is removed
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other,remote'))
        self.ha.cluster.members.append(Member(0, 'remote', 28, {'site': 'dc2'}))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 2,
                                                                         CaseInsensitiveSet(['other', 'remote']),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet()))
        self.ha.dcs.write_sync_state.reset_mock()
        mock_set_sync.reset_mock()
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
             patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)):
            self.ha.run_cycle()
            self.ha.dcs.write_sync_state.assert_called_once_with('leader', CaseInsensitiveSet(['other']), 0, version=0)
            mock_set_sync.assert_called_once_with(CaseInsensitiveSet(['other']), 1)

            # but not with a quorum left over from quorum mode, a commit might exist only on the removed one
            self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other,remote', 1))
            self.ha.cluster.members.append(Member(0, 'remote', 28, {'site': 'dc2'}))
            self.ha.dcs.write_sync_state.reset_mock()
            mock_set_sync.reset_mock()
            self.ha.run_cycle()
            self.ha.dcs.write_sync_state.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
            mock_set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)

            # and if /sync can't be updated, only the placeholder is safe
            self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other,remote'))
            self.ha.cluster.members.append(Member(0, 'remote', 28, {'site': 'dc2'}))
            self.ha.dcs.write_sync_state = Mock(return_value=None)
            mock_set_sync.reset_mock()
            self.ha.run_cycle()
            self.ha.dcs.write_sync_state.assert_called_once_with('leader', CaseInsensitiveSet(['other']), 0, version=0)
            mock_set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())

        # Test the value configured by the user for synchronous_standby_names is used when synchronous mode is disabled
        self.ha.is_synchronous_mode = false

        mock_set_sync.reset_mock()
        mock_cfg_set_sync.reset_mock()
        ssn_mock = PropertyMock(return_value="SOME_SSN")
        with patch('patroni.postgresql.config.ConfigHandler.synchronous_standby_names', ssn_mock):
            self.ha.run_cycle()
            mock_set_sync.assert_not_called()
            mock_cfg_set_sync.assert_called_once_with("SOME_SSN")

    def test_sync_replication_become_primary(self):
        self.ha.is_synchronous_mode = true

        mock_set_sync = self.p.sync_handler.set_synchronous_standby_names = Mock()
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.has_lock = true
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        self.p.name = 'leader'
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('other', None))

        # When we just became primary nobody is sync
        self.assertEqual(self.ha.enforce_primary_role('msg', 'promote msg'), 'promote msg')
        mock_set_sync.assert_called_once_with(CaseInsensitiveSet(), None)
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)

        mock_set_sync.reset_mock()

        # When we just became primary nobody is sync
        self.p.set_role(PostgresqlRole.REPLICA)
        mock_write_sync.return_value = False
        self.assertTrue(self.ha.enforce_primary_role('msg', 'promote msg') != 'promote msg')
        mock_set_sync.assert_not_called()

    def test_unhealthy_sync_mode(self):
        self.ha.is_synchronous_mode = true

        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        self.p.name = 'other'
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('leader', 'other2'))
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        mock_acquire = self.ha.acquire_lock = Mock(return_value=True)
        mock_follow = self.p.follow = Mock()
        mock_promote = self.p.promote = Mock()

        # If we don't match the sync replica we are not allowed to acquire lock
        self.ha.run_cycle()
        mock_acquire.assert_not_called()
        mock_follow.assert_called_once()
        self.assertEqual(mock_follow.call_args[0][0], None)
        mock_write_sync.assert_not_called()

        mock_follow.reset_mock()
        # If we do match we will try to promote
        self.ha._is_healthiest_node = true

        self.ha.cluster = get_cluster_initialized_without_leader(sync=('leader', 'other'))
        self.ha.run_cycle()
        mock_acquire.assert_called_once()
        mock_follow.assert_not_called()
        mock_promote.assert_called_once()
        mock_write_sync.assert_called_once_with('other', CaseInsensitiveSet(), 0, version=0)

    def test_disable_sync_when_restarting(self):
        self.ha.is_synchronous_mode = true

        self.p.name = 'other'
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        mock_restart = self.p.restart = Mock(return_value=True)
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        self.ha.touch_member = Mock(return_value=True)
        self.ha.dcs.get_cluster = Mock(side_effect=[
            get_cluster_initialized_with_leader(sync=('leader', syncstandby))
            for syncstandby in ['other', None]])

        with patch('time.sleep') as mock_sleep:
            self.ha.restart({})
            mock_restart.assert_called_once()
            mock_sleep.assert_called()

        # Restart is still called when DCS connection fails
        mock_restart.reset_mock()
        self.ha.dcs.get_cluster = Mock(side_effect=DCSError("foo"))
        self.ha.restart({})

        mock_restart.assert_called_once()

        # We don't try to fetch the cluster state when touch_member fails
        mock_restart.reset_mock()
        self.ha.dcs.get_cluster.reset_mock()
        self.ha.touch_member = Mock(return_value=False)

        self.ha.restart({})

        mock_restart.assert_called_once()
        self.ha.dcs.get_cluster.assert_not_called()

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_enable_synchronous_mode(self):
        self.ha.is_synchronous_mode = true
        self.ha.has_lock = true
        self.p.name = 'leader'
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 0, CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet(), CaseInsensitiveSet()))
        self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
        with patch('patroni.ha.logger.info') as mock_logger:
            self.ha.run_cycle()
            self.assertEqual(mock_logger.call_args_list[0][0][0], 'Enabled synchronous replication')
        self.ha.dcs.write_sync_state = Mock(return_value=None)
        with patch('patroni.ha.logger.warning') as mock_logger:
            self.ha.run_cycle()
            self.assertEqual(mock_logger.call_args[0][0], 'Updating sync state failed')

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_inconsistent_synchronous_state(self):
        self.ha.is_synchronous_mode = true
        self.ha.has_lock = true
        self.p.name = 'leader'
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('leader', 'a'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 0, CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet(), CaseInsensitiveSet('a')))
        for leader_name in ('other', 'leader'):
            with self.subTest(leader_name=leader_name):
                self.p.name = leader_name
                self.ha.dcs.write_sync_state = Mock(return_value=SyncState.empty())
                mock_set_sync = self.p.sync_handler.set_synchronous_standby_names = Mock()
                with patch('patroni.ha.logger.warning') as mock_logger:
                    self.ha.run_cycle()
                    mock_set_sync.assert_called_once()
                    self.assertTrue(mock_logger.call_args_list[0][0][0].startswith('Inconsistent state '))
                self.ha.dcs.write_sync_state = Mock(return_value=None)
                with patch('patroni.ha.logger.warning') as mock_logger:
                    self.ha.run_cycle()
                    self.assertEqual(mock_logger.call_args[0][0], 'Updating sync state failed')

    def test_effective_tags(self):
        self.ha._disable_sync = True
        self.assertEqual(self.ha.get_effective_tags(), {'foo': 'bar', 'nosync': True, 'sync_priority': 0})
        self.ha._disable_sync = False
        self.assertEqual(self.ha.get_effective_tags(), {'foo': 'bar'})

    @patch('patroni.postgresql.mtime', Mock(return_value=1588316884))
    @patch('builtins.open', Mock(side_effect=Exception))
    def test_restore_cluster_config(self):
        self.ha.cluster.config.data.clear()
        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

    @patch.object(global_config.__class__, 'primary_race_backoff', PropertyMock(return_value=3))
    def test_primary_race_backoff(self):
        self.p.is_primary = false
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.run_cycle()
        self.assertEqual(self.ha.run_cycle(),
                         'no action. I am (postgresql0), a secondary, and following a leader (leader)')
        self.ha.cluster = get_cluster_initialized_without_leader()
        with patch('patroni.postgresql.Postgresql.replication_state', return_value='streaming'), \
                patch('patroni.postgresql.Postgresql.last_operation', return_value=11), \
                patch('patroni.dcs.AbstractDCS.watch', Mock()):
            self.assertTrue(self.ha.run_cycle().startswith('My (postgresql0) wal position moved'))
            self.ha.watch(10)

    def test_watch(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.watch(0)
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.ha.watch(0)

    def test_notify_new_leader(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.p.name = 'leader'
        self.ha.cluster.members.append(Member(0, 'no-api', 0, {}))
        peer = self.ha.cluster.members[1]
        for name, tags in (
            ('archive-only', {'nostream': True}),
            ('cascading', {'replicatefrom': peer.name}),
            ('explicit-leader', {'replicatefrom': self.p.name}),
            ('missing-upstream', {'replicatefrom': 'missing'}),
            ('self-upstream', {'replicatefrom': 'self-upstream'}),
        ):
            self.ha.cluster.members.append(Member(0, name, 0, {'api_url': peer.api_url, 'tags': tags}))

        with patch('patroni.thread_pool.get_executor') as executor, \
                patch.object(self.ha.patroni, 'request') as request:
            self.ha._notify_new_leader()
            wakeups = [args for args, _ in executor.return_value.submit.call_args_list]
            self.assertCountEqual([member.name for _, member in wakeups],
                                  [peer.name, 'explicit-leader', 'missing-upstream', 'self-upstream'])
            request.assert_not_called()
            for send, member in wakeups:
                send(member)
                request.assert_called_with(member, 'POST', 'wakeup', timeout=2, retries=0)
            request.side_effect = Exception('connection refused')
            send(member)  # errors are only logged

    def test_wakeup(self):
        self.ha.wakeup()

    def test_new_leader_wakeup(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.new_leader_wakeup()
        self.assertTrue(self.e.event.is_set())
        with patch('patroni.async_executor.AsyncExecutor.busy', PropertyMock(return_value=True)):
            self.ha.run_cycle()
        self.assertTrue(self.ha._new_leader_wakeup.is_set())  # an asynchronous demote could be waiting for it

        self.ha.load_cluster_from_dcs.side_effect = self.ha.new_leader_wakeup
        self.ha.run_cycle()
        self.assertTrue(self.ha._new_leader_wakeup.is_set())  # the DCS read could miss the new leader

        self.ha.load_cluster_from_dcs.side_effect = None
        self.ha.run_cycle()
        self.assertFalse(self.ha._new_leader_wakeup.is_set())

    def test_shutdown_leaves_paused_or_aborted_node_alone(self):
        self.p.stop = self.p.shutdown_fence = self.ha.watchdog.disable = Mock(side_effect=AssertionError)
        self.ha.watchdog.try_disable = Mock(return_value=True)
        self.ha.patroni.shutdown_guard.claim_normal.return_value = False
        self.ha.is_paused = lambda: not self.ha._join_aborted
        for aborted in (True, False):
            self.ha._join_aborted = aborted
            self.ha.shutdown()
            self.ha.shutdown_fence()
        self.assertEqual(self.ha.patroni.shutdown_guard.claim_normal.call_count, 2)
        self.ha.watchdog.try_disable.assert_called_once_with()

    def test_shutdown(self):
        self.p.is_running = false
        self.ha.is_leader = true

        def stop(*args, **kwargs):
            kwargs['on_shutdown'](123, 120)

        self.p.stop = stop
        self.ha.shutdown()

        self.ha.is_failover_possible = true
        self.ha.shutdown()

    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_shutdown_citus_worker(self):
        self.ha.is_leader = true
        self.p.is_running = Mock(side_effect=[Mock(), False])
        self.ha.patroni.request = Mock()
        self.ha.shutdown()
        self.ha.patroni.request.assert_called()
        self.assertEqual(self.ha.patroni.request.call_args[0][2], 'citus')
        self.assertEqual(self.ha.patroni.request.call_args[0][3]['type'], 'before_demote')

    @patch('time.sleep', Mock())
    def test_leader_with_not_accessible_data_directory(self):
        self.ha.cluster = get_cluster_initialized_with_leader()
        self.ha.has_lock = true
        self.p.data_directory_empty = Mock(side_effect=OSError(5, "Input/output error: '{}'".format(self.p.data_dir)))
        self.assertEqual(self.ha.run_cycle(),
                         'released leader key voluntarily as data dir not accessible and currently leader')
        self.assertEqual(self.p.role, PostgresqlRole.UNINITIALIZED)

        # as has_lock is mocked out, we need to fake the leader key release
        self.ha.has_lock = false
        # will not say bootstrap because data directory is not accessible
        self.assertEqual(self.ha.run_cycle(),
                         "data directory is not accessible: [Errno 5] Input/output error: '{}'".format(self.p.data_dir))

    @patch('patroni.postgresql.mtime', Mock(return_value=1588316884))
    @patch('builtins.open', mock_open(read_data=('1\t0/40159C0\tno recovery target specified\n\n'
                                                 '2\t1/40159C0\tno recovery target specified\n')))
    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_update_cluster_history(self):
        self.ha.has_lock = true
        with patch('patroni.thread_pool.get_executor', Mock()):
            for tl in (1, 3):
                self.p.get_primary_timeline = Mock(return_value=tl)
                self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

    @patch('sys.exit', return_value=1)
    def test_abort_join(self, exit_mock):
        self.ha.cluster = get_cluster_not_initialized_without_leader()
        self.p.is_primary = false
        self.ha.run_cycle()
        exit_mock.assert_called_once_with(1)
        self.p.set_role(PostgresqlRole.REPLICA)
        self.ha.dcs.initialize = Mock()
        with patch.object(Postgresql, 'cb_called', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.ha.dcs.initialize.assert_not_called()

    @patch.object(Cluster, 'is_unlocked', Mock(return_value=False))
    def test_after_pause(self):
        self.ha.has_lock = true
        self.ha.is_paused = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: no action. I am (postgresql0), the leader with the lock')
        self.ha.is_paused = false
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (postgresql0), the leader with the lock')

    @patch('patroni.psycopg.connect', psycopg_connect)
    def test_permanent_logical_slots_after_promote(self):
        self.p._major_version = 110000
        config = ClusterConfig(1, {'slots': {'l': {'database': 'postgres', 'plugin': 'test_decoding'}}}, 1)
        self.p.name = 'other'
        self.ha.cluster = get_cluster_initialized_without_leader(cluster_config=config)
        self.assertEqual(self.ha.run_cycle(), 'acquired session lock as a leader')
        self.ha.cluster = get_cluster_initialized_without_leader(leader=True, cluster_config=config)
        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'no action. I am (other), the leader with the lock')

    @patch.object(Cluster, 'has_member', true)
    def test_run_cycle(self):
        self.ha.dcs.touch_member = Mock(side_effect=DCSError('foo'))
        self.assertEqual(self.ha.run_cycle(), 'Unexpected exception raised, please report it as a BUG')
        self.ha.dcs.touch_member = Mock(side_effect=PatroniFatalException('foo'))
        self.assertRaises(PatroniFatalException, self.ha.run_cycle)

    def test_empty_directory_in_pause(self):
        self.ha.is_paused = true
        self.p.data_directory_empty = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: running with empty data directory')
        self.assertEqual(self.p.role, PostgresqlRole.UNINITIALIZED)

    @patch('patroni.ha.Ha.sysid_valid', MagicMock(return_value=True))
    def test_sysid_no_match_in_pause(self):
        self.ha.is_paused = true
        self.p.controldata = lambda: {'Database cluster state': 'in recovery', 'Database system identifier': '123'}
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: continue to run as primary without lock')

        self.ha.has_lock = true
        self.assertEqual(self.ha.run_cycle(), 'PAUSE: released leader key voluntarily due to the system ID mismatch')

    @patch('patroni.psycopg.connect', psycopg_connect)
    @patch('os.path.exists', Mock(return_value=True))
    @patch('shutil.rmtree', Mock())
    @patch('os.makedirs', Mock())
    @patch('os.open', Mock())
    @patch('os.fsync', Mock())
    @patch('os.close', Mock())
    @patch('os.chmod', Mock())
    @patch('os.rename', Mock())
    @patch('patroni.postgresql.Postgresql.is_starting', Mock(return_value=False))
    @patch('builtins.open', mock_open())
    @patch.object(ConfigHandler, 'check_recovery_conf', Mock(return_value=(False, False)))
    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=130000))
    @patch.object(SlotsHandler, 'sync_replication_slots', Mock(return_value=['ls']))
    def test_follow_copy(self):
        self.ha.cluster.config.data['slots'] = {'ls': {'database': 'a', 'plugin': 'b'}}
        self.p.is_primary = false
        self.assertTrue(self.ha.run_cycle().startswith('Copying logical slots'))

    def test_acquire_lock(self):
        self.ha.dcs.attempt_to_acquire_leader = Mock(side_effect=[DCSError('foo'), Exception])
        self.assertRaises(DCSError, self.ha.acquire_lock)
        self.assertFalse(self.ha.acquire_lock())

    @patch('patroni.postgresql.mpp.AbstractMPPHandler.is_coordinator', Mock(return_value=False))
    def test_notify_citus_coordinator(self):
        self.ha.patroni.request = Mock()
        self.ha.notify_mpp_coordinator('before_demote')
        self.ha.patroni.request.assert_called_once()
        self.assertEqual(self.ha.patroni.request.call_args[1]['timeout'], 30)
        self.ha.patroni.request = Mock(side_effect=Exception)
        with patch('patroni.ha.logger.warning') as mock_logger:
            self.ha.notify_mpp_coordinator('before_promote')
            self.assertEqual(self.ha.patroni.request.call_args[1]['timeout'], 2)
            mock_logger.assert_called()
            self.assertTrue(mock_logger.call_args[0][0].startswith('Request to %s coordinator leader'))
            self.assertEqual(mock_logger.call_args[0][1], 'Citus')

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    def test__process_multisync_prepromote(self):
        self.p._major_version = 90500
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('other', self.p.name + ',foo'))
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=None)
        # Postgres 9.5, write_sync_state to DCS failed
        self.assertEqual(self.ha.run_cycle(),
                         'Postponing promotion because synchronous replication state was updated by somebody else')
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 1)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, CaseInsensitiveSet(), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})

        mock_set_sync = self.p.config.set_synchronous_standby_names = Mock()
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=True)
        # Postgres 9.5, our name is written to leader of the /sync key, while voters list and ssn is empty
        self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 1)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, CaseInsensitiveSet(), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], (None,))

        mock_set_sync.reset_mock()
        mock_write_sync.reset_mock()
        self.p.set_role(PostgresqlRole.REPLICA)
        # Postgres 9.5, with synchronous_mode_strict, our name is written to leader of the /sync key.
        # Old leader name is written to the /sync key and synchronous_standby_names.
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(self.ha.dcs.write_sync_state.call_count, 1)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, CaseInsensitiveSet(['other']), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('other',))

        self.p._major_version = 90600
        mock_set_sync.reset_mock()
        mock_write_sync.reset_mock()
        self.p.set_role(PostgresqlRole.REPLICA)
        # Postgres 9.6, with synchronous_mode_strict, our name is written to leader of the sync key.
        # Voters and synchronous_standby_names are set based on the old value of /sync key.
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, CaseInsensitiveSet(['foo', 'other']), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('2 (foo,other)',))

        self.p._major_version = 150000
        mock_set_sync.reset_mock()
        mock_write_sync.reset_mock()
        self.p.set_role(PostgresqlRole.REPLICA)
        self.p.name = 'nonsync'
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('other', 'postgresql0,foo'),
                                                                 failover=Failover(0, None, self.p.name, None, None))
        self.ha.fetch_node_status = get_node_status()
        # Postgres 15, Non-sync node promoted manually. Our name is written to leader of the sync key.
        # Voters and synchronous_standby_names are set based on the old value of /sync key.
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(mock_write_sync.call_args_list[0][0],
                         (self.p.name, CaseInsensitiveSet(['foo', 'other', 'postgresql0']), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('3 (foo,other,postgresql0)',))

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    def test__process_quorum_prepromote(self):
        self.p._major_version = 90600
        self.ha.cluster = get_cluster_initialized_without_leader(sync=('other', self.p.name + ',foo'))
        self.p.is_primary = false
        self.p.set_role(PostgresqlRole.REPLICA)
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=None)
        mock_set_sync = self.p.config.set_synchronous_standby_names = Mock()

        # Postgres 9.6, with quorum commit we avoid updating /sync key and put some nodes to ssn
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
                patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='2 (foo,other)')):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(mock_write_sync.call_count, 0)
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('2 (foo,other)',))

        self.p._major_version = 150000
        mock_set_sync.reset_mock()
        self.p.set_role(PostgresqlRole.REPLICA)
        self.p.name = 'nonsync'
        self.ha.fetch_node_status = get_node_status()
        # Postgres 15, with quorum commit. Non-sync node promoted we avoid updating /sync key and put some nodes to ssn
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
                patch.object(Postgresql, 'synchronous_standby_names',
                             Mock(return_value='3 ANY (foo,other,postgresql0)')):
            self.assertEqual(self.ha.run_cycle(), 'promoted self to leader by acquiring session lock')
        self.assertEqual(mock_write_sync.call_count, 0)
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('ANY 3 (foo,other,postgresql0)',))

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    def test__process_quorum_replication(self):
        self.p._major_version = 150000
        self.ha.has_lock = true
        mock_set_sync = self.p.config.set_synchronous_standby_names = Mock()
        self.p.name = 'leader'

        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=None)
        # Test /sync key is attempted to set and failed when missing or invalid
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('quorum', 1, CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(['other'])))
        self.ha.run_cycle()
        self.assertEqual(mock_write_sync.call_count, 1)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, None, 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': None})
        self.assertEqual(mock_set_sync.call_count, 0)

        mock_write_sync = self.ha.dcs.write_sync_state = Mock(side_effect=[SyncState(None, self.p.name, None, 0), None])
        # Test /sync key is attempted to set and succeed when missing or invalid
        with patch.object(SyncState, 'is_empty', Mock(side_effect=[True, False])):
            self.ha.run_cycle()
        self.assertEqual(mock_write_sync.call_count, 2)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, None, 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': None})
        self.assertEqual(mock_write_sync.call_args_list[1][0], (self.p.name, CaseInsensitiveSet(['other']), 0))
        self.assertEqual(mock_write_sync.call_args_list[1][1], {'version': None})
        self.assertEqual(mock_set_sync.call_count, 0)

        self.p.sync_handler.current_state = Mock(side_effect=[_SyncState('quorum', 1, CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet(['other'])),
                                                              _SyncState('quorum', 1, CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo']))])
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=SyncState(1, 'leader', 'foo', 0))
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo'))
        # Test the sync node is removed from voters, added to ssn
        with patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='other')), \
                patch('time.sleep', Mock()):
            self.ha.run_cycle()
        self.assertEqual(mock_write_sync.call_count, 1)
        self.assertEqual(mock_write_sync.call_args_list[0][0], (self.p.name, CaseInsensitiveSet(), 0))
        self.assertEqual(mock_write_sync.call_args_list[0][1], {'version': 0})
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('ANY 1 (other)',))

        # Test that we stick with last known sync node when synchronous_mode_strict and no nodes available
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('quorum', 1,
                                                                         CaseInsensitiveSet(['other', 'foo']),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet()))
        mock_write_sync.reset_mock()
        mock_set_sync.reset_mock()
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
                patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='ANY 1 (foo)')):
            self.ha.run_cycle()
        mock_write_sync.assert_not_called()
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('ANY 1 (foo)',))

        # Test ANY 1 (__patroni_strict_sync_replica_placeholder__) when synchronous_mode_strict and no nodes available
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', None))
        mock_write_sync.reset_mock()
        mock_set_sync.reset_mock()
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
            self.ha.run_cycle()
        mock_write_sync.assert_not_called()
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('ANY 1 (__patroni_strict_sync_replica_placeholder__)',))

        # Test that _process_quorum_replication doesn't take longer than loop_wait
        with patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='ANY 1 (foo)')), \
                patch('time.monotonic', Mock(side_effect=[30, 60, 90, 120, 150])):
            self.ha.process_sync_replication()

        # Test foo -> ANY 1 (foo) transition
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('priority', 1,
                                                                         CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo']),
                                                                         CaseInsensitiveSet(['foo'])))
        mock_write_sync.reset_mock()
        mock_set_sync.reset_mock()
        with patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='ANY 1 (foo)')):
            self.ha.run_cycle()
        mock_write_sync.assert_not_called()
        self.assertEqual(mock_set_sync.call_count, 1)
        self.assertEqual(mock_set_sync.call_args_list[0][0], ('ANY 1 (foo)',))

        # strict mode, no nodes available, switching to local_only keeps the voter from the same site
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'other'))
        self.p.sync_handler.current_state = Mock(return_value=_SyncState('quorum', 1,
                                                                         CaseInsensitiveSet(['other']),
                                                                         CaseInsensitiveSet(),
                                                                         CaseInsensitiveSet()))
        mock_write_sync.reset_mock()
        mock_set_sync.reset_mock()
        self.p._site = 'dc1'
        with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)), \
             patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)), \
             patch.object(Postgresql, 'synchronous_standby_names', Mock(return_value='ANY 1 (other)')):
            self.ha.run_cycle()
            mock_write_sync.assert_not_called()
            mock_set_sync.assert_not_called()

            # and removes it when it is in another site
            self.ha.cluster.members[1].data['site'] = 'dc2'
            self.ha.run_cycle()
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
        mock_set_sync.assert_called_once_with('ANY 1 (__patroni_strict_sync_replica_placeholder__)')

        # A voter that becomes local after failover no longer satisfies remote_only.
        self.p.name = 'leader'
        self.p._site = 'dc2'
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'local_replica,old_primary,other', 1))
        self.ha.cluster.members[0].data['site'] = 'dc2'
        self.ha.cluster.members.extend([
            Member(0, 'old_primary', 28, {'site': 'dc1'}),
            Member(0, 'local_replica', 28, {'site': 'dc2'}),
        ])
        dcs_state = SyncState(0, 'leader', 'local_replica,old_primary,other', 1)
        set_sync = self.p.sync_handler.set_synchronous_standby_names = Mock()
        replication_state = _SyncState('quorum', 1, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        mock_write_sync.reset_mock()

        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.REMOTE_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)), \
                patch('patroni.ha.logger.warning') as mock_warning:
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)

        # all voters are removed, so quorum and numsync no longer depend on them
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
        set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)
        mock_warning.assert_any_call(
            "Synchronous standbys %s don't satisfy synchronous_cross_site=%s, %s %s from /sync",
            ['local_replica'], 'remote_only', 'removed', ['local_replica', 'old_primary', 'other'])

        # A siteless primary uses the effective any mode, regardless of configuration.
        self.p._site = None
        mock_write_sync.reset_mock()
        dcs_state = SyncState(0, 'leader', 'old_primary', 0)
        replication_state = _SyncState('quorum', 1, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.REMOTE_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)):
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_not_called()

        # A voter whose member key expired is kept by remote_only, its site is unknown.
        self.p._site = 'dc2'
        set_sync.reset_mock()
        dcs_state = SyncState(0, 'leader', 'old_primary,expired', 1)
        replication_state = _SyncState('quorum', 1, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.REMOTE_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)):
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_not_called()
        set_sync.assert_not_called()

        # The same for local_only.
        dcs_state = SyncState(0, 'leader', 'local_replica,expired', 1)
        replication_state = _SyncState('quorum', 1, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)):
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_not_called()
        set_sync.assert_not_called()

        # A voter that is still a member but from another site makes local_only drop all voters.
        dcs_state = SyncState(0, 'leader', 'old_primary,expired', 1)
        replication_state = _SyncState('quorum', 1, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)):
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
        set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)

        # If /sync can't be updated, the placeholder is still set and the next cycle retries.
        mock_write_sync.reset_mock()
        mock_write_sync.return_value = None
        set_sync.reset_mock()
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)), \
                patch('patroni.ha.logger.warning') as mock_warning:
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(), 0, version=0)
        set_sync.assert_called_once_with(CaseInsensitiveSet(), 1)
        mock_warning.assert_any_call(
            "Synchronous standbys %s don't satisfy synchronous_cross_site=%s, %s %s from /sync",
            ['old_primary'], 'local_only', 'failed to remove', ['expired', 'old_primary'])

        # With quorum 0 every voter has every commit, so in quorum mode only the voter from another site is removed.
        mock_write_sync.reset_mock()
        mock_write_sync.return_value = SyncState(1, 'leader', 'local_replica', 0)
        set_sync.reset_mock()
        dcs_state = SyncState(0, 'leader', 'local_replica,old_primary', 0)
        replication_state = _SyncState('quorum', 2, CaseInsensitiveSet(dcs_state.voters),
                                       CaseInsensitiveSet(), CaseInsensitiveSet())
        with patch.object(global_config.__class__, 'sync_cross_site_mode',
                          PropertyMock(return_value=SyncCrossSiteMode.LOCAL_ONLY)), \
                patch.object(global_config.__class__, 'min_synchronous_nodes', PropertyMock(return_value=1)), \
                patch.object(self.ha, 'quorum_commit_mode_is_active', Mock(return_value=True)):
            self.ha._handle_synchronous_strict_mode(dcs_state, replication_state)
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet(['local_replica']), 0, version=0)
        set_sync.assert_called_once_with(CaseInsensitiveSet(['local_replica']), 1)

    def _setup_quorum_replication(self, voters, quorum, synchronous_standby_names):
        self.p._major_version = 150000
        self.p.name = 'leader'
        leader = Leader(0, 0, Member(0, 'leader', 28, {'state': PostgresqlState.RUNNING}))
        members = [leader.member] + [Member(0, name, 28, {'state': PostgresqlState.RUNNING}) for name in voters]
        self.ha.cluster = get_cluster(SYSID, leader, members, None,
                                      SyncState(0, 'leader', ','.join(voters), quorum))
        state = {'synchronous_standby_names': synchronous_standby_names, 'synchronous_commit': 'on'}

        def set_synchronous_standby_names(value):
            state['synchronous_standby_names'] = value  # PostgreSQL applies it immediately
            return True

        self.p.config.set_synchronous_standby_names = Mock(side_effect=set_synchronous_standby_names)
        patcher = patch.object(ConfigHandler, 'requested_synchronous_standby_names',
                               PropertyMock(side_effect=lambda: state['synchronous_standby_names']))
        self.addCleanup(patcher.stop)
        patcher.start()
        self.ha.dcs.write_sync_state = Mock(side_effect=lambda leader, voters, quorum, version:
                                            SyncState(1, leader, ','.join(sorted(voters)), quorum))
        return state

    @staticmethod
    def _quorum_replicas(**flush_lsn):
        return [{'pid': ord(name), 'application_name': name, 'sync_state': 'quorum', 'flush_lsn': lsn}
                for name, lsn in flush_lsn.items()]

    @staticmethod
    def _walsenders(state):
        def cluster_info_state_get(name):
            if name != 'pg_stat_replication':
                return state.get(name)
            ssn = parse_sync_standby_names(state['synchronous_standby_names'])  # walsenders apply it at once
            sync_state = 'quorum' if ssn.sync_type == 'quorum' else 'sync'
            return [dict(r, sync_state=sync_state if r['application_name'] in ssn.members else 'async')
                    for r in state['pg_stat_replication']]
        return patch.object(Postgresql, '_cluster_info_state_get', side_effect=cluster_info_state_get)

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'synchronous_node_count', PropertyMock(return_value=2))
    def test__process_quorum_replication_stricter_names(self):
        state = self._setup_quorum_replication('abcd', 2, 'ANY 2 (a,b,c,d)')
        state.update(wal_position=100, pg_stat_replication=self._quorum_replicas(a=100, b=100, c=100, d=100))
        with patch.object(Postgresql, '_cluster_info_state_get', side_effect=lambda name: state.get(name)):
            self.ha.process_sync_replication()  # all nodes confirmed ANY 2 (a,b,c,d)

            # A commit at 160 was acknowledged by a and b only, and they are gone.
            state.update(wal_position=170, pg_stat_replication=self._quorum_replicas(c=105, d=110))
            self.ha.process_sync_replication()
            self.p.config.set_synchronous_standby_names.assert_called_once_with('ANY 2 (c,d)')
            # c and d didn't receive the commit, neither of them may win the leader race alone
            self.ha.dcs.write_sync_state.assert_not_called()

            # After restart Patroni doesn't know that synchronous_standby_names became stricter
            self.p.sync_handler.reset_state()
            self.ha.process_sync_replication()
            self.ha.dcs.write_sync_state.assert_not_called()

            # e joined before c and d caught up
            self.ha.cluster.members.append(Member(0, 'e', 28, {'state': PostgresqlState.RUNNING}))
            state.update(wal_position=200, pg_stat_replication=self._quorum_replicas(c=150, d=150, e=150))
            self.ha.process_sync_replication()
            self.p.config.set_synchronous_standby_names.assert_called_with('ANY 2 (c,d,e)')
            self.ha.dcs.write_sync_state.assert_called_once_with('leader', CaseInsensitiveSet('abcde'), 3, version=0)
            self.ha.cluster = get_cluster(SYSID, self.ha.cluster.leader, self.ha.cluster.members, None,
                                          SyncState(1, 'leader', 'a,b,c,d,e', 3))

            state.update(wal_position=210, pg_stat_replication=self._quorum_replicas(c=170, d=165, e=150))
            self.ha.process_sync_replication()
            self.ha.dcs.write_sync_state.assert_called_once()

            # ANY 2 (c,d,e) is less strict, c and d don't have to reach the position at which it was noticed
            state.update(wal_position=220, pg_stat_replication=self._quorum_replicas(c=175, d=170, e=150))
            self.ha.process_sync_replication()
            self.assertEqual(self.ha.dcs.write_sync_state.call_args_list,
                             [(('leader', CaseInsensitiveSet('abcde'), 3), {'version': 0}),
                              (('leader', CaseInsensitiveSet('cde'), 1), {'version': 1})])

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'synchronous_node_count', PropertyMock(return_value=2))
    def test__process_quorum_replication_stricter_first_to_any(self):
        def cluster_info_state_get(name):
            if name == 'pg_stat_replication':  # PostgreSQL reports the sync_state 'quorum' only under ANY
                sync_state = 'quorum' if state['synchronous_standby_names'].startswith('ANY ') else 'potential'
                return [dict(r, sync_state=sync_state) for r in state['pg_stat_replication']]
            return state.get(name)

        # The quorum 2 of (a,b) is too high to add another voter, the third standby is either c or a new one
        for standby in ('c', 'd'):
            with self.subTest(standby=standby):
                self.p.sync_handler.reset_state()
                state = self._setup_quorum_replication('ab', 2, 'FIRST 2 (a,b,c)')
                self.ha.cluster.members.append(Member(0, standby, 28, {'state': PostgresqlState.RUNNING}))
                state.update(wal_position=100,
                             pg_stat_replication=self._quorum_replicas(a=100, b=100, **{standby: 100}))
                with patch.object(Postgresql, '_cluster_info_state_get', side_effect=cluster_info_state_get):
                    self.ha.process_sync_replication()
                # FIRST is replaced before the retry, also when the names and the count don't change
                self.p.config.set_synchronous_standby_names.assert_called_once_with(f'ANY 2 (a,b,{standby})')
                self.assertEqual(self.ha.dcs.write_sync_state.call_args_list,
                                 [(('leader', CaseInsensitiveSet(), 0), {'version': 0}),
                                  (('leader', CaseInsensitiveSet('ab' + standby), 1), {'version': 1})])

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    def test__process_multisync_replication_first_admission_after_quorum(self):
        # With emulated quorum commit b reached its target as a potential standby, but a acknowledged commits alone.
        # PostgreSQL applied 1 (b), requested with quorum commit after a was gone, before quorum commit was disabled.
        state = self._setup_quorum_replication('', 0, '')
        self.p._major_version = 90600
        leader = self.ha.cluster.leader
        members = self.ha.cluster.members + [Member(0, name, 28, {'state': PostgresqlState.RUNNING}) for name in 'ab']
        self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(0, 'leader', None, 0))
        mock_write_sync = self.ha.dcs.write_sync_state = Mock(return_value=None)  # someone else updated it
        quorum_commit = PropertyMock(return_value=True)
        with patch.object(global_config.__class__, 'is_quorum_commit_mode', quorum_commit), \
                patch.object(Postgresql, '_cluster_info_state_get', side_effect=lambda name: state.get(name)):
            state.update(wal_position=100, pg_stat_replication=[
                {'pid': 97, 'application_name': 'a', 'sync_state': 'sync', 'flush_lsn': 100},
                {'pid': 98, 'application_name': 'b', 'sync_state': 'potential', 'flush_lsn': 100}])
            self.ha.process_sync_replication()
            self.p.config.set_synchronous_standby_names.assert_called_once_with('1 (a,b)')

            # Without quorum commit the sync standby b has to reach a new target
            quorum_commit.return_value = False
            state.update(synchronous_standby_names='1 (b)', wal_position=200, pg_stat_replication=[
                {'pid': 98, 'application_name': 'b', 'sync_state': 'sync', 'flush_lsn': 100}])
            self.ha.process_sync_replication()
            self.p.config.set_synchronous_standby_names.assert_called_with('b')
            state['pg_stat_replication'][0]['flush_lsn'] = 150
            self.ha.process_sync_replication()
        mock_write_sync.assert_called_once_with('leader', CaseInsensitiveSet('ab'), 1, version=0)

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'synchronous_node_count', PropertyMock(return_value=2))
    def test__process_multisync_replication_first_admission_recheck(self):
        state = self._setup_quorum_replication('', 0, '')
        state['synchronous_commit'] = 'remote_write'
        leader = self.ha.cluster.leader
        members = self.ha.cluster.members + [Member(0, name, 28, {'state': PostgresqlState.RUNNING}) for name in 'ab']
        self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(0, 'leader', None, 0))
        mock_write_sync = self.ha.dcs.write_sync_state
        a = {'pid': 97, 'application_name': 'a', 'write_lsn': 100, 'flush_lsn': 100}
        b = {'pid': 98, 'application_name': 'b', 'write_lsn': 100, 'flush_lsn': 100}
        with self._walsenders(state):
            state.update(wal_position=100, pg_stat_replication=[a, b])
            self.ha.process_sync_replication()
            self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(1, 'leader', 'a,b', 0))

            # b was restored at 200 and is removed from the /sync key. It writes WAL up to its target before the
            # recheck, but adding it back is rejected, because someone else updated the /sync key.
            state['wal_position'] = 200
            a.update(write_lsn=200, flush_lsn=200)
            b.update(pid=99, write_lsn=150)
            accept = mock_write_sync.side_effect
            mock_write_sync.side_effect = [SyncState(2, 'leader', 'a', 0), None]
            with patch('time.sleep', side_effect=lambda *args: b.update(write_lsn=200)):
                self.ha.process_sync_replication()
            mock_write_sync.side_effect = accept
            self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(2, 'leader', 'a', 0))

            # b has to flush WAL up to its target
            state.update(synchronous_commit='on', wal_position=210)
            self.ha.process_sync_replication()
        self.assertEqual(mock_write_sync.call_args_list,
                         [(('leader', CaseInsensitiveSet('ab'), 0), {'version': 0}),
                          (('leader', CaseInsensitiveSet('a'), 0), {'version': 1}),
                          (('leader', CaseInsensitiveSet('ab'), 0), {'version': 2})])

    @patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True))
    @patch.object(global_config.__class__, 'synchronous_node_count', PropertyMock(return_value=4))
    def test__process_quorum_replication_first_admission_restored(self):
        state = self._setup_quorum_replication('', 0, '')
        leader = self.ha.cluster.leader
        members = self.ha.cluster.members + [Member(0, name, 28, {'state': PostgresqlState.RUNNING}) for name in 'abcd']
        self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(0, 'leader', None, 0))
        mock_write_sync = self.ha.dcs.write_sync_state
        with self._walsenders(state):
            state.update(wal_position=100, pg_stat_replication=self._quorum_replicas(a=100, b=90, c=90, d=90))
            self.ha.process_sync_replication()
            self.ha.cluster = get_cluster(SYSID, leader, members, None, SyncState(1, 'leader', 'a,b,c,d', 3))
            state.update(wal_position=110, pg_stat_replication=self._quorum_replicas(b=95, c=95, d=95))
            self.ha.process_sync_replication()

            # b, c, and d reached their targets, but the /sync key still has the quorum of a single admitted replica
            accept = mock_write_sync.side_effect
            mock_write_sync.side_effect = lambda *args, **kwargs: None  # someone else updated the /sync key
            state.update(wal_position=120, pg_stat_replication=self._quorum_replicas(b=100, c=100, d=100))
            self.ha.process_sync_replication()
            mock_write_sync.side_effect = accept

            # d is gone, c was restored and lacks WAL, it must not win the leader race alone
            replicas = self._quorum_replicas(b=150, c=95)
            replicas[1]['pid'] = 1
            state.update(wal_position=150, pg_stat_replication=replicas)
            self.ha.process_sync_replication()
            self.assertEqual(mock_write_sync.call_count, 2)

            replicas[1]['flush_lsn'] = 150
            state['wal_position'] = 160
            self.ha.process_sync_replication()
        self.assertEqual(mock_write_sync.call_args_list,
                         [(('leader', CaseInsensitiveSet('abcd'), 3), {'version': 0}),
                          (('leader', CaseInsensitiveSet('bcd'), 0), {'version': 1}),
                          (('leader', CaseInsensitiveSet('bc'), 0), {'version': 1})])

    def test_is_failover_possible(self):
        self.p._major_version = 140000  # supports_multiple_sync
        self.p.name = 'leader'
        self.ha.fetch_node_status = get_node_status()
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo,other', 1),
                                                              failover=Failover(0, 'leader', 'other', None, None))
        self.ha.cluster.members.append(Member(0, 'foo', 28, {'api_url': 'http://127.0.0.1:8011/patroni'}))
        # switchover when synchronous_mode = off
        self.assertTrue(self.ha.is_failover_possible())

        with patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True)):
            # switchover to synchronous node when synchronous_mode = on
            self.assertTrue(self.ha.is_failover_possible())
            with patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True)):
                # switchover to synchronous node when synchronous_mode = quorum
                self.assertTrue(self.ha.is_failover_possible())  # success, despite the fact that quorum is low
                # failover candidate is unhealthy, we are checking if there are other good candidates, but quorum is low
                self.assertFalse(self.ha.is_failover_possible(exclude_failover_candidate=True))
                # now we satisfy quorum requirements
                with patch.object(SyncState, 'quorum', PropertyMock(return_value=0)):
                    self.assertTrue(self.ha.is_failover_possible(exclude_failover_candidate=True))

        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo,other', 1),
                                                              failover=Failover(0, '', 'foo', None, None))
        # failover to missing node foo
        self.assertFalse(self.ha.is_failover_possible())

        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo,other', 1),
                                                              failover=Failover(0, 'leader', '', None, None))
        # switchover from leader when synchronous_mode = off
        self.assertTrue(self.ha.is_failover_possible())

        with patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True)):
            # switchover from leader when synchronous_mode = on
            self.assertTrue(self.ha.is_failover_possible())
            with patch.object(global_config.__class__, 'is_quorum_commit_mode', PropertyMock(return_value=True)):
                # switchover from leader when synchronous_mode = quorum
                self.assertFalse(self.ha.is_failover_possible())  # failure, because quorum is low

        # switchover to a site with no members
        self.ha.cluster = get_cluster_initialized_with_leader(sync=('leader', 'foo,other', 1),
                                                              failover=Failover(0, 'leader', '', None, 'dc3'))
        self.ha.fetch_node_status = get_node_status(site='dc2')
        self.assertFalse(self.ha.is_failover_possible(filter_failover_site=True))
