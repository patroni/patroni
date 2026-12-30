import socket
import unittest

from unittest.mock import MagicMock, Mock, patch, PropertyMock

import etcd
import urllib3.util.connection

from dns.exception import DNSException
from urllib3.exceptions import ReadTimeoutError

from patroni.dcs import get_dcs, Status, SyncState
from patroni.dcs.etcd import AbstractDCS, Cluster, DnsCachingResolver, Etcd, EtcdClient, EtcdError
from patroni.exceptions import DCSError
from patroni.postgresql.mpp import get_mpp
from patroni.utils import Retry

from . import HangingHTTPServer, MockResponse, requests_get, SleepException


def etcd_watch(self, key, index=None, timeout=None, recursive=None):
    if timeout == 2.0:
        raise etcd.EtcdWatchTimedOut
    elif timeout == 5.0:
        return etcd.EtcdResult('compareAndSwap', {})
    elif timeout == 20.0:
        raise etcd.EtcdEventIndexCleared
    # Etcd.watch() computes the timeout of a retry from the clock.
    # Do not depend on its exact value.
    raise etcd.EtcdException


def etcd_write(self, key, value, **kwargs):
    if key == '/service/exists/leader':
        raise etcd.EtcdAlreadyExist
    if key in ['/service/test/leader', '/patroni/test/leader'] and \
            (kwargs.get('prevValue') == 'foo' or not kwargs.get('prevExist', True)):
        return True
    raise etcd.EtcdException


def etcd_read(self, key, **kwargs):
    if key == '/service/noleader/':
        raise DCSError('noleader')
    elif key == '/service/nocluster/':
        raise etcd.EtcdKeyNotFound

    response = {"action": "get", "node": {"key": "/service/batman5", "dir": True, "nodes": [
                {"key": "/service/batman5/1", "dir": True, "nodes": [
                    {"key": "/service/batman5/1/initialize", "value": "2164261704",
                     "modifiedIndex": 20729, "createdIndex": 20729}],
                 "modifiedIndex": 20437, "createdIndex": 20437},
                {"key": "/service/batman5/config", "value": '{"synchronous_mode": 0, "failsafe_mode": true}',
                 "modifiedIndex": 1582, "createdIndex": 1582},
                {"key": "/service/batman5/failover", "value": "",
                 "modifiedIndex": 1582, "createdIndex": 1582},
                {"key": "/service/batman5/initialize", "value": "postgresql0",
                 "modifiedIndex": 1582, "createdIndex": 1582},
                {"key": "/service/batman5/leader", "value": "postgresql1",
                 "expiration": "2015-05-15T09:11:00.037397538Z", "ttl": 21,
                 "modifiedIndex": 20728, "createdIndex": 20434},
                {"key": "/service/batman5/optime", "dir": True, "nodes": [
                    {"key": "/service/batman5/optime/leader", "value": "2164261704",
                     "modifiedIndex": 20729, "createdIndex": 20729}],
                 "modifiedIndex": 20437, "createdIndex": 20437},
                {"key": "/service/batman5/sync", "value": '{"leader": "leader"}',
                 "modifiedIndex": 1582, "createdIndex": 1582},
                {"key": "/service/batman5/members", "dir": True, "nodes": [
                    {"key": "/service/batman5/members/postgresql1",
                     "value": "postgres://replicator:rep-pass@127.0.0.1:5434/postgres"
                     + "?application_name=http://127.0.0.1:8009/patroni",
                     "expiration": "2015-05-15T09:10:59.949384522Z", "ttl": 21,
                     "modifiedIndex": 20727, "createdIndex": 20727},
                    {"key": "/service/batman5/members/postgresql0",
                     "value": "postgres://replicator:rep-pass@127.0.0.1:5433/postgres"
                     + "?application_name=http://127.0.0.1:8008/patroni",
                     "expiration": "2015-05-15T09:11:09.611860899Z", "ttl": 30,
                     "modifiedIndex": 20730, "createdIndex": 20730}],
                 "modifiedIndex": 1581, "createdIndex": 1581},
                {"key": "/service/batman5/failsafe", "value": '{', "modifiedIndex": 1582, "createdIndex": 1582},
                {"key": "/service/batman5/status",
                 "value": '{"optime":2164261704,"slots":{"ls":12345},"retain_slots":["postgresql0","postgresql1"]}',
                 "modifiedIndex": 1582, "createdIndex": 1582}], "modifiedIndex": 1581, "createdIndex": 1581}}
    if key == '/service/legacy/':
        response['node']['nodes'].pop()
    if key == '/service/broken/':
        response['node']['nodes'][-1]['value'] = '{'
    result = etcd.EtcdResult(**response)
    result.etcd_index = 0
    return result


def dns_query(name, _):
    if '-server' not in name or '-ssl' in name:
        return []
    if name == '_etcd-server._tcp.blabla':
        return []
    elif name == '_etcd-server._tcp.exception':
        raise DNSException()
    srv = Mock()
    srv.port = 2380
    srv.target.to_text.return_value = \
        'localhost' if name in ['_etcd-server._tcp.foobar', '_etcd-server-baz._tcp.foobar'] else '127.0.0.1'
    return [srv]


def socket_getaddrinfo(*args):
    if args[0] in ('ok', 'localhost', '127.0.0.1'):
        return [(socket.AF_INET, 1, 6, '', ('127.0.0.1', 0)), (socket.AF_INET6, 1, 6, '', ('::1', 0))]
    raise socket.gaierror


def http_request(method, url, **kwargs):
    if url == 'http://localhost:2379/timeout':
        raise ReadTimeoutError(None, None, None)
    ret = MockResponse()
    if url == 'http://localhost:2379/v2/machines':
        ret.content = 'http://localhost:2379,http://localhost:4001'
    elif url == 'http://localhost:4001/v2/machines':
        ret.content = ''
    elif url == 'http://localhost:4001/term/':
        ret.headers['x-etcd-cluster-id'] = 'a'
        ret.headers['x-raft-term'] = '1'
    elif url == 'http://localhost:2379/term/':
        ret.headers['x-etcd-cluster-id'] = 'b'
        ret.headers['x-raft-term'] = 'x'
    elif url != 'http://localhost:2379/':
        raise socket.error
    return ret


class TestDnsCachingResolver(unittest.TestCase):

    @patch('time.sleep', Mock(side_effect=SleepException))
    @patch('socket.getaddrinfo', Mock(side_effect=socket.gaierror))
    def test_run(self):
        r = DnsCachingResolver()
        r._invoke_excepthook = Mock()
        self.assertIsNone(r.resolve_async('', 0))
        r.join()


@patch('dns.resolver.query', dns_query)
@patch('socket.getaddrinfo', socket_getaddrinfo)
@patch('patroni.dcs.etcd.requests_get', requests_get)
class TestClient(unittest.TestCase):

    @patch('dns.resolver.query', dns_query)
    @patch('socket.getaddrinfo', socket_getaddrinfo)
    @patch('patroni.dcs.etcd.requests_get', requests_get)
    @patch.object(EtcdClient, '_get_machines_list',
                  Mock(return_value=['http://localhost:2379', 'http://localhost:4001']))
    def setUp(self):
        self.etcd = get_dcs({'namespace': '/patroni/', 'ttl': 30, 'retry_timeout': 3,
                             'etcd': {'srv': 'test'}, 'scope': 'test', 'name': 'foo'})
        self.assertIsInstance(self.etcd, Etcd)
        self.client = self.etcd._client
        self.client.http.request = http_request
        self.client.http.request_encode_body = http_request

    def test_machines(self):
        self.client._base_uri = 'http://localhost:4002'
        self.client._machines_cache = ['http://localhost:4002', 'http://localhost:2379']
        self.assertIsNotNone(self.client.machines)
        self.client._base_uri = 'http://localhost:4001'
        self.client._machines_cache = ['http://localhost:4001']
        self.client._update_machines_cache = True
        machines = None
        try:
            machines = self.client.machines
            self.assertFail()
        except Exception:
            self.assertIsNone(machines)

    def test__check_cluster_raft_term(self):
        self.client._raft_term = 2
        self.client._base_uri = 'http://localhost:4001/term'
        self.client._machines_cache = [self.client._base_uri, 'http://localhost:2379/term']
        rtry = Retry(deadline=10, max_delay=1, max_tries=-1, retry_exceptions=(etcd.EtcdLeaderElectionInProgress,))
        with patch('patroni.dcs.etcd.logger.warning') as mock_logger:
            rtry(self.client.api_execute, '/', 'POST', timeout=0, params={'retry': rtry})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('Connected to Etcd node with term %d. Old known term %d. Switching to another node.',
                              1, 2))
            self.assertEqual(mock_logger.call_args_list[1][0], ('Etcd Cluster ID changed from %s to %s', 'a', 'b'))
        self.client._base_uri = self.client._machines_cache[0]
        with patch('patroni.dcs.etcd.logger.warning') as mock_logger:
            rtry(self.client.api_execute, '/', 'POST', timeout=0, params={'retry': rtry})
            self.assertEqual(mock_logger.call_args[0], ('Etcd Cluster ID changed from %s to %s', 'b', 'a'))

    @patch('time.sleep', Mock())
    @patch.object(EtcdClient, '_get_machines_list',
                  Mock(return_value=['http://localhost:4001', 'http://localhost:2379']))
    def test_api_execute(self):
        self.client._base_uri = 'http://localhost:4001'
        self.assertRaises(etcd.EtcdException, self.client.api_execute, '/', 'POST', timeout=0)
        self.client._base_uri = 'http://localhost:4001'
        rtry = Retry(deadline=10, max_delay=1, max_tries=-1, retry_exceptions=(etcd.EtcdLeaderElectionInProgress,))
        rtry(self.client.api_execute, '/', 'POST', timeout=0, params={'retry': rtry})
        self.client._machines_cache_updated = float('-inf')
        self.client.api_execute('/', 'POST', timeout=0)
        self.client._machines_cache = [self.client._base_uri]
        self.assertRaises(etcd.EtcdWatchTimedOut, self.client.api_execute, '/timeout', 'POST', params={'wait': 'true'})
        self.assertRaises(etcd.EtcdWatchTimedOut, self.client.api_execute, '/timeout', 'POST', params={'wait': 'true'})

        with patch.object(EtcdClient, '_calculate_timeouts', Mock(side_effect=[(1, 1, 0), (1, 1, 0), (0, 1, 0)])), \
                patch.object(EtcdClient, '_load_machines_cache', Mock(side_effect=Exception)):
            self.client.http.request = Mock(side_effect=socket.error)
            self.assertRaises(etcd.EtcdException, rtry, self.client.api_execute, '/', 'GET', params={'retry': rtry})

        with patch.object(EtcdClient, '_calculate_timeouts', Mock(side_effect=[(1, 1, 0), (1, 1, 0), (0, 1, 0)])), \
                patch.object(EtcdClient, '_load_machines_cache', Mock(return_value=True)):
            self.assertRaises(etcd.EtcdException, rtry, self.client.api_execute, '/', 'GET', params={'retry': rtry})

        with patch.object(EtcdClient, '_get_machines_list', Mock(side_effect=etcd.EtcdConnectionFailed)):
            self.assertRaises(etcd.EtcdConnectionFailed, self.client.api_execute, '/', 'GET')

        with patch.object(EtcdClient, '_do_http_request', Mock(side_effect=etcd.EtcdException)):
            self.client._read_timeout = 0.01
            self.assertRaises(etcd.EtcdException, self.client.api_execute, '/', 'GET')

    def test_get_srv_record(self):
        self.assertEqual(self.client.get_srv_record('_etcd-server._tcp.blabla'), [])
        self.assertEqual(self.client.get_srv_record('_etcd-server._tcp.exception'), [])

    def test__get_machines_cache_from_srv(self):
        self.client._get_machines_cache_from_srv('foobar')
        self.client._get_machines_cache_from_srv('foobar', 'baz')
        self.client.get_srv_record = Mock(return_value=[('localhost', 2380)])
        self.client._get_machines_cache_from_srv('blabla')

    def test__get_machines_cache_from_dns(self):
        self.client._get_machines_cache_from_dns('error', 2379)

    @patch.object(EtcdClient, '_get_machines_list', Mock(side_effect=etcd.EtcdConnectionFailed))
    def test__refresh_machines_cache(self):
        self.assertFalse(self.client._refresh_machines_cache())
        self.assertRaises(etcd.EtcdException, self.client._refresh_machines_cache, ['http://localhost:2379'])

    @patch.object(EtcdClient, '_get_machines_list',
                  Mock(return_value=['https://localhost:2379', 'https://localhost:4001']))
    def test__refresh_machines_cache_configures_tls_for_https_members(self):
        # An HTTP seed can advertise HTTPS client URLs via member discovery;
        # TLS must be (re)configured when such endpoints appear even though the
        # seed itself was HTTP.
        self.client._tls_configured = False
        with patch.object(EtcdClient, '_configure_tls') as configure_tls:
            self.client._refresh_machines_cache(['http://localhost:2379'])
        configure_tls.assert_called_once()
        self.assertTrue(self.client._tls_configured)

    def test__load_machines_cache(self):
        self.client._config = {}
        self.assertRaises(Exception, self.client._load_machines_cache)
        self.client._config = {'srv': 'blabla'}
        self.assertRaises(etcd.EtcdException, self.client._load_machines_cache)

    @patch.object(EtcdClient, '_get_machines_cache_from_config',
                  Mock(return_value=['https://localhost:2379', 'https://localhost:4001']))
    def test__load_machines_cache_configures_tls_for_https_config(self):
        # Config/SRV endpoints that are already HTTPS must trigger TLS
        # configuration before the first request.
        self.client._tls_configured = False
        with patch.object(EtcdClient, '_refresh_machines_cache', Mock(return_value=True)), \
                patch.object(EtcdClient, '_configure_tls') as configure_tls:
            self.client._load_machines_cache()
        configure_tls.assert_called_once()
        self.assertTrue(self.client._tls_configured)

    @patch.object(socket.socket, 'connect')
    def test_create_connection_patched(self, mock_connect):
        self.assertRaises(socket.error, urllib3.util.connection.create_connection, ('fail', 2379))
        urllib3.util.connection.create_connection(('[localhost]', 2379))
        mock_connect.side_effect = socket.error
        self.assertRaises(socket.error, urllib3.util.connection.create_connection, ('[localhost]', 2379),
                          timeout=1, source_address=('localhost', 53333),
                          socket_options=[(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)])

    def test___del__(self):
        self.client.http.clear = Mock(side_effect=TypeError)
        del self.client


@patch('patroni.dcs.etcd.requests_get', requests_get)
@patch('socket.getaddrinfo', socket_getaddrinfo)
@patch.object(etcd.Client, 'write', etcd_write)
@patch.object(etcd.Client, 'read', etcd_read)
@patch.object(etcd.Client, 'delete', Mock(side_effect=etcd.EtcdException))
class TestEtcd(unittest.TestCase):

    @patch('socket.getaddrinfo', socket_getaddrinfo)
    @patch.object(EtcdClient, '_get_machines_list',
                  Mock(return_value=['http://localhost:2379', 'http://localhost:4001']))
    def setUp(self):
        self.etcd = Etcd({'site': 'dc1', 'namespace': '/patroni/', 'ttl': 30, 'retry_timeout': 10,
                          'host': 'localhost:2379', 'scope': 'test', 'name': 'foo'}, get_mpp({}))

    def test_base_path(self):
        self.assertEqual(self.etcd._base_path, '/patroni/test')

    @patch('dns.resolver.query', dns_query)
    @patch('time.sleep', Mock(side_effect=SleepException))
    @patch.object(EtcdClient, '_get_machines_list', Mock(side_effect=etcd.EtcdConnectionFailed))
    def test_get_etcd_client(self):
        self.assertRaises(SleepException, self.etcd.get_etcd_client,
                          {'discovery_srv': 'test', 'retry_timeout': 10, 'cacert': '1', 'key': '1', 'cert': 1},
                          EtcdClient)
        self.assertRaises(SleepException, self.etcd.get_etcd_client,
                          {'url': 'https://test:2379', 'retry_timeout': 10}, EtcdClient)
        self.assertRaises(SleepException, self.etcd.get_etcd_client,
                          {'hosts': 'foo:4001,bar', 'retry_timeout': 10}, EtcdClient)
        with patch.object(EtcdClient, '_get_machines_list', Mock(return_value=[])):
            self.assertRaises(SleepException, self.etcd.get_etcd_client,
                              {'proxy': 'https://user:password@test:2379', 'retry_timeout': 10}, EtcdClient)

    @patch.object(EtcdClient, '_get_machines_list', Mock(return_value=['https://localhost:2379']))
    def test_get_etcd_client_credentials(self):
        for config, expected in (
            ({'url': 'https://localhost:2379', 'username': 'user', 'password': 'pass'}, ('user', 'pass')),
            ({'url': 'https://user:pass@localhost:2379'}, ('user', 'pass')),
            ({'proxy': 'https://user:pass@localhost:2379'}, ('user', 'pass')),
            ({'url': 'https://user@localhost:2379', 'username': 'foo', 'password': 'pass'}, ('user', 'pass')),
            ({'host': 'localhost:2379', 'username': 'user', 'password': 'pass'}, ('user', 'pass')),
        ):
            client = self.etcd.get_etcd_client(dict(config, retry_timeout=10), EtcdClient)
            self.assertEqual((client.username, client.password), expected)
            client.reload_config(config)
            self.assertEqual((client.username, client.password), expected)

    def test_get_cluster(self):
        cluster = self.etcd.get_cluster()
        self.assertIsInstance(cluster, Cluster)
        self.etcd._base_path = '/service/legacy'
        self.assertIsInstance(self.etcd.get_cluster(), Cluster)
        self.etcd._base_path = '/service/broken'
        self.assertIsInstance(self.etcd.get_cluster(), Cluster)
        self.etcd._base_path = '/service/nocluster'
        cluster = self.etcd.get_cluster()
        self.assertIsInstance(cluster, Cluster)
        self.assertIsNone(cluster.leader)
        self.etcd._base_path = '/service/noleader'
        self.assertRaises(EtcdError, self.etcd.get_cluster)

    def test__get_citus_cluster(self):
        self.etcd._mpp = get_mpp({'citus': {'group': 0, 'database': 'postgres'}})
        cluster = self.etcd.get_cluster()
        self.assertIsInstance(cluster, Cluster)
        self.assertIsInstance(cluster.workers[1], Cluster)
        self.etcd._base_path = '/service/nocluster'
        self.assertTrue(self.etcd.get_cluster().is_empty())

    def test_touch_member(self):
        self.assertFalse(self.etcd.touch_member(''))

    def test_take_leader(self):
        self.assertFalse(self.etcd.take_leader())

    def test_attempt_to_acquire_leader(self):
        self.etcd._base_path = '/service/exists'
        self.assertFalse(self.etcd.attempt_to_acquire_leader())
        self.etcd._base_path = '/service/failed'
        self.assertFalse(self.etcd.attempt_to_acquire_leader())
        with patch.object(EtcdClient, 'write', Mock(side_effect=[etcd.EtcdConnectionFailed, Exception])):
            self.assertRaises(EtcdError, self.etcd.attempt_to_acquire_leader)
            self.assertRaises(EtcdError, self.etcd.attempt_to_acquire_leader)

    @patch.object(Cluster, 'min_version', PropertyMock(return_value=(2, 0)))
    def test_write_leader_optime(self):
        self.etcd.get_cluster()
        self.etcd.write_leader_optime('0')

    def test_update_leader(self):
        cluster = self.etcd.get_cluster()
        self.assertTrue(self.etcd.update_leader(cluster, 1, failsafe={'foo': 'bar'}))
        with patch.object(etcd.Client, 'write',
                          Mock(side_effect=[etcd.EtcdConnectionFailed, etcd.EtcdClusterIdChanged, Exception])):
            self.assertRaises(EtcdError, self.etcd.update_leader, cluster, None)
            self.assertFalse(self.etcd.update_leader(cluster, None))
            self.assertRaises(EtcdError, self.etcd.update_leader, cluster, None)
        with patch.object(etcd.Client, 'write', Mock(side_effect=etcd.EtcdKeyNotFound)):
            self.assertFalse(self.etcd.update_leader(cluster, None))

    def test_update_leader_current_site(self):
        cluster = self.etcd.get_cluster()
        with patch.object(Etcd, '_write_status', Mock(return_value=True)) as mock_write_status:
            self.assertTrue(self.etcd.update_leader(cluster, 1))
            self.assertIn('"current_site":"dc1"', mock_write_status.call_args[0][0])

            # a leader without a site clears the site of the previous leader
            self.etcd._site = None
            self.assertTrue(self.etcd.update_leader(cluster, 2))
            self.assertNotIn('current_site', mock_write_status.call_args[0][0])

    def test_update_leader_unchanged_status(self):
        leader = self.etcd.get_cluster().leader
        with patch.object(Etcd, '_postgresql_cluster_loader') as mock_loader, \
                patch.object(Etcd, '_write_status', Mock(return_value=True)) as mock_write_status:
            for site, slots, retain_slots in ((None, None, []), (None, {'foo': 5}, ['foo']),
                                              ('dc1', None, []), ('', None, [])):
                with self.subTest(site=site, slots=slots):
                    self.etcd._site = site
                    mock_loader.return_value = Cluster(None, None, leader, Status(10, slots, retain_slots, site), [],
                                                       None, SyncState.empty(), None, None)
                    cluster = self.etcd.get_cluster()
                    self.assertTrue(self.etcd.acquire_leader_lock())
                    self.assertEqual(list(self.etcd._last_retain_slots), retain_slots)

                    self.assertTrue(self.etcd.update_leader(cluster, 10, slots))
                    mock_write_status.assert_not_called()

                    self.assertTrue(self.etcd.update_leader(cluster, 11, slots))
                    mock_write_status.assert_called_once()
                    mock_write_status.reset_mock()

    def test_initialize(self):
        self.assertFalse(self.etcd.initialize())

    def test_cancel_initializion(self):
        self.assertFalse(self.etcd.cancel_initialization())

    def test_delete_leader(self):
        self.assertFalse(self.etcd.delete_leader(self.etcd.get_cluster().leader))

    def test_delete_cluster(self):
        self.assertFalse(self.etcd.delete_cluster())

    @patch('time.sleep', Mock(side_effect=SleepException))
    @patch.object(etcd.Client, 'watch', etcd_watch)
    def test_watch(self):
        self.etcd.watch(None, 0)
        self.etcd.get_cluster()
        self.etcd.watch(20729, 1.5)
        with patch('time.sleep', Mock()):
            self.etcd.watch(20729, 4.5)
        with patch.object(AbstractDCS, 'watch', Mock()):
            self.assertTrue(self.etcd.watch(20729, 19.5))
            self.assertRaises(SleepException, self.etcd.watch, 20729, 9.5)
        self.etcd.wakeup()
        with patch.object(EtcdClient, 'watch') as mock_watch:
            self.assertTrue(self.etcd.watch(20729, 9.5))
            mock_watch.assert_not_called()
        self.assertFalse(self.etcd.event.is_set())

    def test_wakeup(self):
        timeout = urllib3.Timeout(connect=5, read=5)
        with HangingHTTPServer(on_request=self.etcd.wakeup) as server, \
                patch('socket.getaddrinfo', Mock(return_value=[(socket.AF_INET, 1, 6, '', server.server_address)])), \
                patch.object(EtcdClient, 'watch', Mock(side_effect=lambda *_, **__: self.etcd._client.http.urlopen(
                    'GET', server.url, retries=False, timeout=timeout))) as mock_watch:
            self.assertTrue(self.etcd.watch(20729, 10))
            mock_watch.assert_called_once()
            server.on_request = self.etcd._watch_interrupter.interrupt
            with patch.object(self.etcd._watch_interrupter, 'interrupt'):
                self.etcd.wakeup()
            self.assertTrue(self.etcd.watch(20729, 10))
            self.assertFalse(self.etcd.event.is_set())
            with patch.object(self.etcd.event, 'wait') as wait:
                self.assertTrue(self.etcd.watch(20729, 10))
                wait.assert_not_called()
            self.assertEqual(mock_watch.call_count, 2)
        self.assertFalse(self.etcd.event.is_set())
        # the wakeup was consumed, the next watch waits for the leader key again
        with patch.object(EtcdClient, 'watch', Mock(side_effect=etcd.EtcdWatchTimedOut)) as mock_watch:
            self.assertFalse(self.etcd.watch(20729, 10))
            mock_watch.assert_called_once()

    def test_other_exceptions(self):
        self.etcd.retry = Mock(side_effect=AttributeError('foo'))
        self.assertRaises(EtcdError, self.etcd.cancel_initialization)

    def test_set_ttl(self):
        self.etcd.set_ttl(20)
        self.assertTrue(self.etcd.watch(None, 1))

    def test_sync_state(self):
        self.assertIsNone(self.etcd.write_sync_state('leader', None, 0))
        self.assertFalse(self.etcd.delete_sync_state())

    def test_set_history_value(self):
        self.assertFalse(self.etcd.set_history_value('{}'))

    def test_last_seen(self):
        self.assertIsNotNone(self.etcd.last_seen)


class TestConfigureTLS(unittest.TestCase):

    def _run(self, config, pool_kw=None):
        from patroni.dcs.etcd import AbstractEtcdClientWithFailover

        class _FakeHTTP:
            def __init__(self):
                self.connection_pool_kw = dict(pool_kw or {})
                self.pool_classes_by_scheme = {'https': object}

        class _FakeClient:
            _config = config
            http = _FakeHTTP()

        client = _FakeClient()
        AbstractEtcdClientWithFailover._configure_tls(client)
        return client

    def test_secure_defaults_are_noop(self):
        # All defaults -> early return, pool untouched.
        client = self._run({})
        self.assertEqual(client.http.connection_pool_kw, {})

    def test_verify_false_sets_cert_none(self):
        client = self._run({'verify': False})
        kw = client.http.connection_pool_kw
        self.assertEqual(kw['cert_reqs'], 'CERT_NONE')
        self.assertFalse(kw['assert_hostname'])
        self.assertNotIn('ssl_context', kw)

    def test_verify_hostname_false(self):
        client = self._run({'verify_hostname': False})
        kw = client.http.connection_pool_kw
        self.assertEqual(kw['cert_reqs'], 'CERT_REQUIRED')
        self.assertFalse(kw['assert_hostname'])

    def test_cn_fallback_true_on_urllib3_1x(self):
        # urllib3 1.x + cn_fallback=True -> warns, does not swap pool class.
        with patch('patroni.dcs.etcd.urllib3.__version__', '1.26.20'):
            client = self._run({'hostname_checks_common_name': True})
        self.assertNotIn('ssl_context', client.http.connection_pool_kw)

    def test_cn_fallback_false_on_urllib3_1x_installs_pool(self):
        # urllib3 1.x + cn_fallback=False -> installs EtcdHTTPSConnectionPool.
        from patroni.dcs.etcd import EtcdHTTPSConnectionPool
        with patch('patroni.dcs.etcd.urllib3.__version__', '1.26.20'):
            client = self._run({'hostname_checks_common_name': False})
        self.assertIs(client.http.pool_classes_by_scheme['https'],
                      EtcdHTTPSConnectionPool)

    def test_cn_fallback_false_on_urllib3_1x_keeps_responses_interruptible(self):
        from patroni.dcs.etcd import AbstractEtcdClientWithFailover, EtcdHTTPSConnectionPool
        from patroni.interrupt import make_interruptible
        http = make_interruptible(urllib3.PoolManager())
        connection_cls = http.connection_from_url('https://etcd:2379').ConnectionCls
        http.clear()
        client = Mock(_config={'hostname_checks_common_name': False}, http=http)
        with patch('patroni.dcs.etcd.urllib3.__version__', '1.26.20'):
            AbstractEtcdClientWithFailover._configure_tls(client)
        pool = http.connection_from_url('https://etcd:2379')
        self.assertIsInstance(pool, EtcdHTTPSConnectionPool)
        self.assertIs(pool.ConnectionCls, connection_cls)

    def test_cn_fallback_true_on_urllib3_2x(self):
        # urllib3 2.x + cn_fallback=True -> builds a custom ssl_context.
        fake_ctx = MagicMock()
        fake_ctx.hostname_checks_common_name = True
        with patch('patroni.dcs.etcd.urllib3.__version__', '2.0.7'), \
             patch('urllib3.connection.create_urllib3_context',
                   return_value=fake_ctx):
            client = self._run({'hostname_checks_common_name': True},
                               pool_kw={'ca_certs': '/tmp/ca.pem'})
        self.assertIs(client.http.connection_pool_kw['ssl_context'], fake_ctx)

    def test_cn_fallback_false_on_urllib3_2x_is_noop(self):
        # urllib3 2.x + cn_fallback=False -> SAN-only is already the default.
        with patch('patroni.dcs.etcd.urllib3.__version__', '2.0.7'):
            client = self._run({'hostname_checks_common_name': False})
        self.assertNotIn('ssl_context', client.http.connection_pool_kw)

    def test_cn_fallback_2x_setter_unsupported_warns(self):
        # urllib3 2.x but the backend can't enable CN fallback (setter raises):
        # warn and retain SAN-only (no ssl_context set).
        fake_ctx = MagicMock()
        type(fake_ctx).hostname_checks_common_name = PropertyMock(
            side_effect=AttributeError)
        with patch('patroni.dcs.etcd.urllib3.__version__', '2.0.7'), \
             patch('urllib3.connection.create_urllib3_context',
                   return_value=fake_ctx):
            client = self._run({'hostname_checks_common_name': True})
        self.assertNotIn('ssl_context', client.http.connection_pool_kw)

    def test_cn_fallback_2x_loads_default_certs_when_no_ca(self):
        # urllib3 2.x + cn_fallback=True + no CA configured -> load system trust.
        fake_ctx = MagicMock()
        fake_ctx.hostname_checks_common_name = True
        with patch('patroni.dcs.etcd.urllib3.__version__', '2.0.7'), \
             patch('urllib3.connection.create_urllib3_context',
                   return_value=fake_ctx):
            client = self._run({'hostname_checks_common_name': True})
        # No ca_certs in pool -> load_default_certs() was invoked, context set.
        fake_ctx.load_default_certs.assert_called_once()
        self.assertIs(client.http.connection_pool_kw['ssl_context'], fake_ctx)

    def test_cn_fallback_2x_no_load_default_certs_warns(self):
        # urllib3 2.x + cn_fallback=True + no CA + backend without a callable
        # load_default_certs -> warn and retain SAN-only (no ssl_context set).
        fake_ctx = MagicMock()
        fake_ctx.hostname_checks_common_name = True
        fake_ctx.load_default_certs = None  # not callable
        with patch('patroni.dcs.etcd.urllib3.__version__', '2.0.7'), \
             patch('urllib3.connection.create_urllib3_context',
                   return_value=fake_ctx):
            client = self._run({'hostname_checks_common_name': True})
        self.assertNotIn('ssl_context', client.http.connection_pool_kw)


class TestEtcdHTTPSConnectionPool(unittest.TestCase):

    def _validate(self, cert):
        import urllib3

        from patroni.dcs.etcd import EtcdHTTPSConnectionPool
        pool = EtcdHTTPSConnectionPool.__new__(EtcdHTTPSConnectionPool)
        conn = MagicMock()
        conn.sock.getpeercert.return_value = cert
        with patch.object(urllib3.HTTPSConnectionPool, '_validate_conn'):
            pool._validate_conn(conn)

    def test_san_present_passes(self):
        # Cert with a DNS SAN passes.
        self._validate({'subjectAltName': (('DNS', 'etcd'),)})

    def test_no_san_raises(self):
        from patroni.dcs.etcd import SSLError
        with self.assertRaises(SSLError):
            self._validate({'subject': ((('commonName', 'etcd'),),)})
