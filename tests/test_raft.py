import os
import tempfile
import time
import unittest

from threading import Event
from unittest.mock import Mock, patch, PropertyMock

from pysyncobj import FAIL_REASON, SyncObjConf

from patroni.dcs import get_dcs
from patroni.dcs.raft import _PYSYNCOBJ_TIMEOUT_PARAMS, _TCPTransport, Cluster, \
    DynMemberSyncObj, KVStoreTTL, Raft, RaftError, SyncObjUtility, TCPTransport
from patroni.postgresql.mpp import get_mpp


def remove_files(prefix):
    for f in ('journal', 'journal.meta', 'dump'):
        f = prefix + f
        if os.path.isfile(f):
            for i in range(0, 15):
                try:
                    if os.path.isfile(f):
                        os.unlink(f)
                        break
                    else:
                        break
                except Exception:
                    time.sleep(1.0)


class TestTCPTransport(unittest.TestCase):

    @patch.object(TCPTransport, '__init__', Mock())
    @patch.object(TCPTransport, 'setOnUtilityMessageCallback', Mock())
    @patch.object(TCPTransport, '_connectIfNecessarySingle', Mock(side_effect=Exception))
    def test__connectIfNecessarySingle(self):
        t = _TCPTransport(Mock(), None, [])
        self.assertFalse(t._connectIfNecessarySingle(None))


@patch('pysyncobj.tcp_server.TcpServer.bind', Mock())
class TestDynMemberSyncObj(unittest.TestCase):

    @patch('pysyncobj.tcp_server.TcpServer.bind', Mock())
    def setUp(self):
        self.conf = SyncObjConf(appendEntriesUseBatch=False, dynamicMembershipChange=True, autoTick=False)
        self.so = DynMemberSyncObj('127.0.0.1:1234', ['127.0.0.1:1235'], self.conf)

    @patch.object(SyncObjUtility, 'executeCommand')
    def test_add_member(self, mock_execute_command):
        mock_execute_command.return_value = [{'addr': '127.0.0.1:1235'}, {'addr': '127.0.0.1:1236'}]
        mock_execute_command.ver = 0
        DynMemberSyncObj('127.0.0.1:1234', ['127.0.0.1:1235'], self.conf)
        self.conf.dynamicMembershipChange = False
        DynMemberSyncObj('127.0.0.1:1234', ['127.0.0.1:1235'], self.conf)

    def test_getMembers(self):
        mock_conn = Mock()
        self.so._SyncObj__transport._onIncomingMessageReceived(mock_conn, ['members'])

    def test__SyncObj__doChangeCluster(self):
        self.so._SyncObj__doChangeCluster(['add', '127.0.0.1:1236'])


@patch('time.sleep', Mock())
@patch.object(SyncObjConf, 'fullDumpFile', PropertyMock(return_value=None), create=True)
@patch.object(SyncObjConf, 'journalFile', PropertyMock(return_value=None), create=True)
class TestKVStoreTTL(unittest.TestCase):

    @patch.object(SyncObjConf, 'fullDumpFile', PropertyMock(return_value=None), create=True)
    @patch.object(SyncObjConf, 'journalFile', PropertyMock(return_value=None), create=True)
    def setUp(self):
        self.ready = Event()
        self.deleted = Event()
        callback = Mock()
        callback.replicated = False
        self.so = KVStoreTTL(self.ready.set, callback, lambda key: self.deleted.set(), self_addr='127.0.0.1:1234')
        self.so.startAutoTick()
        self.so.set_retry_timeout(10)

    def tearDown(self):
        if self.so:
            self.so.destroy()

    @patch.object(DynMemberSyncObj, '__init__', return_value=None)
    def test_snapshot_fork(self, init):
        for hooks in ([], ['register_at_fork']):
            with patch('patroni.dcs.raft.os', spec=['name', 'path'] + hooks):
                KVStoreTTL(None, None, None)
            self.assertEqual(init.call_args[0][2].useFork, bool(hooks))

    def test_set(self):
        self.assertTrue(self.ready.wait(10))
        self.assertTrue(self.so.set('foo', 'bar', prevExist=False, ttl=30))
        self.assertFalse(self.so.set('foo', 'bar', prevExist=False, ttl=30))
        self.assertFalse(self.so.retry(self.so._set, 'foo', {'value': 'buz', 'created': 1, 'updated': 1}, prevValue=''))
        self.assertTrue(self.so.retry(self.so._set, 'foo', {'value': 'buz', 'created': 1, 'updated': 1}))
        with patch.object(KVStoreTTL, 'retry', Mock(side_effect=RaftError(''))):
            self.assertFalse(self.so.set('foo', 'bar'))
            self.assertRaises(RaftError, self.so.set, 'foo', 'bar', handle_raft_error=False)

    def test_delete(self):
        self.so.autoTickPeriod = 0.2
        self.assertTrue(self.ready.wait(10))
        self.so.set('foo', 'bar')
        self.so.set('fooo', 'bar')
        self.assertFalse(self.so.delete('foo', prevValue='buz'))
        self.assertTrue(self.so.delete('foo', recursive=True))
        self.assertFalse(self.so.retry(self.so._delete, 'foo', prevValue=''))
        with patch.object(KVStoreTTL, 'retry', Mock(side_effect=RaftError(''))):
            self.assertFalse(self.so.delete('foo'))

    @patch('time.time', Mock(return_value=0))
    def test_expire(self):
        self.assertTrue(self.ready.wait(10))
        self.so.set('foo', 'bar', ttl=1)
        self.assertIsNotNone(self.so.get('foo'))
        with patch('time.time', Mock(return_value=1)):
            self.assertTrue(self.deleted.wait(10))
        self.assertIsNone(self.so.get('foo'))
        self.assertEqual(self.so.get('foo', recursive=True), {})

    @patch('time.sleep', Mock())
    def test_retry(self):
        return_values = [FAIL_REASON.QUEUE_FULL] * 2 + [FAIL_REASON.SUCCESS, FAIL_REASON.REQUEST_DENIED]

        def test(callback):
            callback(True, return_values.pop(0))

        with patch('time.monotonic', Mock(side_effect=[1, 100])):
            self.assertRaises(RaftError, self.so.retry, test)

        self.assertTrue(self.so.retry(test))
        self.assertFalse(self.so.retry(test))

    def test_on_ready_override(self):
        self.assertTrue(self.ready.wait(10))
        self.assertTrue(self.so.set('foo', 'bar'))
        self.so.destroy()
        self.so = None
        so = KVStoreTTL(Mock(), None, None, self_addr='127.0.0.1:1234',
                        partner_addrs=['127.0.0.1:1235'], patronictl=True)
        so.doTick(0)
        so.destroy()

    def test_custom_pysyncobj_timeouts(self):
        self.so.destroy()
        self.so = None
        custom_config = {
            'self_addr': '127.0.0.1:1234',
            'min_timeout': 5.0,
            'max_timeout': 10.0,
            'connection_timeout': 15.0,
            'append_entries_period': 1.0,
            'connection_retry_time': 10.0,
            'leader_fallback_timeout': 60.0,
        }
        so = KVStoreTTL(None, None, None, **custom_config)
        for patroni_key, syncobj_key in _PYSYNCOBJ_TIMEOUT_PARAMS.items():
            self.assertEqual(getattr(so.conf, syncobj_key), custom_config[patroni_key])
        so.destroy()

    def test_default_pysyncobj_timeouts(self):
        """Verify defaults are unchanged when no custom timeouts are provided."""
        defaults = {
            'raftMinTimeout': 0.4,
            'raftMaxTimeout': 1.4,
            'connectionTimeout': 3.5,
            'appendEntriesPeriod': 0.1,
            'connectionRetryTime': 5.0,
            'leaderFallbackTimeout': 30.0,
        }
        for syncobj_key, default_value in defaults.items():
            self.assertEqual(getattr(self.so.conf, syncobj_key), default_value)

    def test_pysyncobj_timeout_ordering_validation(self):
        """Verify Patroni rejects invalid timeout ordering with a clear error."""
        self.so.destroy()
        self.so = None
        # min_timeout > max_timeout violates ordering constraint; verify "(default)" annotation in message
        self.assertRaisesRegex(RaftError, r'max_timeout \(5\.0\) must be > min_timeout \(10\.0\)',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', min_timeout=10.0, max_timeout=5.0)
        # min_timeout must be > 3 * append_entries_period
        self.assertRaisesRegex(RaftError, r'min_timeout .* must be > 3 \* append_entries_period',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', append_entries_period=0.5, min_timeout=1.0)
        # Verify "(default)" annotation appears for unset params
        self.assertRaisesRegex(RaftError, r'max_timeout \(1\.4 \(default\)\) must be > min_timeout \(1\.4\)',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', min_timeout=1.4)
        # connection_timeout must be >= max_timeout; verify "(default)" for unset params
        self.assertRaisesRegex(RaftError, r'connection_timeout \(5\.0\) must be >= max_timeout \(10\.0\)',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', max_timeout=10.0, connection_timeout=5.0)
        # min_timeout == 3 * append_entries_period (exact boundary, strict >)
        self.assertRaisesRegex(RaftError, r'min_timeout .* must be > 3 \* append_entries_period',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', append_entries_period=1.0, min_timeout=3.0)
        # leader_fallback_timeout must be > append_entries_period
        self.assertRaisesRegex(RaftError, r'leader_fallback_timeout .* must be > append_entries_period',
                               KVStoreTTL, None, None, None,
                               self_addr='127.0.0.1:1234', append_entries_period=50.0,
                               min_timeout=200.0, max_timeout=300.0,
                               connection_timeout=400.0, leader_fallback_timeout=30.0)

    def test_partial_pysyncobj_timeouts(self):
        """Only some timeouts set -- verify defaults fill in correctly."""
        self.so.destroy()
        self.so = None
        # Only set append_entries_period, rest should use defaults
        so = KVStoreTTL(None, None, None, self_addr='127.0.0.1:1234', append_entries_period=0.05)
        self.assertEqual(so.conf.appendEntriesPeriod, 0.05)
        self.assertEqual(so.conf.raftMinTimeout, 0.4)  # default, still valid since 0.4 > 3*0.05
        so.destroy()

    def test_connection_retry_time_zero(self):
        """Verify connection_retry_time=0 is accepted by pysyncobj."""
        self.so.destroy()
        self.so = None
        so = KVStoreTTL(None, None, None, self_addr='127.0.0.1:1234', connection_retry_time=0)
        self.assertEqual(so.conf.connectionRetryTime, 0.0)
        so.destroy()

    def test_int_pysyncobj_timeouts(self):
        """Verify int values (from YAML like min_timeout: 5) are accepted."""
        self.so.destroy()
        self.so = None
        so = KVStoreTTL(None, None, None, self_addr='127.0.0.1:1234',
                        min_timeout=5, max_timeout=10, connection_timeout=15,
                        append_entries_period=1, connection_retry_time=10, leader_fallback_timeout=60)
        self.assertEqual(so.conf.raftMinTimeout, 5)
        self.assertEqual(so.conf.raftMaxTimeout, 10)
        self.assertEqual(so.conf.connectionTimeout, 15)
        self.assertEqual(so.conf.appendEntriesPeriod, 1)
        self.assertEqual(so.conf.connectionRetryTime, 10)
        self.assertEqual(so.conf.leaderFallbackTimeout, 60)
        so.destroy()


class TestRaft(unittest.TestCase):

    _TMP = tempfile.gettempdir()

    def test_raft(self):
        raft = get_dcs({'ttl': 30, 'scope': 'test', 'name': 'pg', 'retry_timeout': 10,
                        'raft': {'self_addr': '127.0.0.1:1234', 'data_dir': self._TMP},
                        'citus': {'group': 0, 'database': 'postgres'}})
        self.assertIsInstance(raft, Raft)
        raft.reload_config({'retry_timeout': 20, 'ttl': 60, 'loop_wait': 10})
        self.assertTrue(raft._sync_obj.set(raft.members_path + 'legacy', '{"version":"2.0.0"}'))
        self.assertTrue(raft.touch_member(''))
        self.assertTrue(raft.initialize())
        self.assertTrue(raft.cancel_initialization())
        self.assertTrue(raft.set_config_value('{}'))
        self.assertTrue(raft.write_sync_state('foo', 'bar', 0))
        self.assertFalse(raft.write_sync_state('foo', 'bar', 0, 1))
        raft._mpp = get_mpp({'citus': {'group': 1, 'database': 'postgres'}})
        self.assertTrue(raft.manual_failover('foo', 'bar', ''))
        raft._mpp = get_mpp({'citus': {'group': 0, 'database': 'postgres'}})
        self.assertTrue(raft.take_leader())
        cluster = raft.get_cluster()
        self.assertIsInstance(cluster, Cluster)
        self.assertIsInstance(cluster.workers[1], Cluster)
        self.assertTrue(raft.delete_leader(cluster.leader))
        self.assertTrue(raft._sync_obj.set(raft.status_path,
                                           '{"optime":1234567,"slots":{"ls":12345},"retain_slots":["postgresql0"]}'))
        raft.get_cluster()
        leader = raft.acquire_leader_lock()
        self.assertEqual(leader, raft.get_cluster().leader)
        self.assertIsNone(raft.acquire_leader_lock())
        self.assertTrue(raft.delete_leader(leader))
        recreated = raft.update_leader(cluster, '1', failsafe={'foo': 'bat'})
        self.assertEqual(recreated, raft.get_cluster().leader)
        renewed = raft.update_leader(raft.cluster, None)
        self.assertGreater(renewed.version, recreated.version)
        self.assertEqual(renewed, raft.get_cluster().leader)
        self.assertTrue(raft._sync_obj.set(raft.leader_path, 'other'))
        self.assertIsNone(raft.update_leader(raft.cluster, None))
        self.assertTrue(raft._sync_obj.set(raft.failsafe_path, '{"foo"}'))
        self.assertTrue(raft._sync_obj.set(raft.status_path, '{'))
        raft.get_mpp_coordinator()
        self.assertTrue(raft.delete_sync_state())
        self.assertTrue(raft.set_history_value(''))
        self.assertTrue(raft.delete_cluster())
        raft._mpp = get_mpp({'citus': {'group': 1, 'database': 'postgres'}})
        self.assertTrue(raft.delete_cluster())
        raft._mpp = get_mpp({})
        raft.get_cluster()
        raft.watch(None, 0.001)
        raft._sync_obj.destroy()

    def tearDown(self):
        remove_files(os.path.join(self._TMP, '127.0.0.1:1234.'))

    def setUp(self):
        self.tearDown()

    @patch('patroni.dcs.raft.KVStoreTTL')
    @patch('threading.Event')
    def test_init(self, mock_event, mock_kvstore):
        mock_kvstore.return_value.applied_local_log = False
        mock_event.return_value.is_set.side_effect = [False, True]
        self.assertIsInstance(get_dcs({'ttl': 30, 'scope': 'test', 'name': 'pg', 'patronictl': True,
                                       'raft': {'self_addr': '1', 'data_dir': self._TMP}}), Raft)
