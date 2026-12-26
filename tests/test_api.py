import datetime
import json
import socket
import unittest

from http.server import HTTPServer
from io import BytesIO as IO
from ipaddress import ip_network
from threading import Event, Thread
from unittest import mock
from unittest.mock import Mock, patch, PropertyMock

from patroni import global_config
from patroni.api import RestApiHandler, RestApiServer
from patroni.dcs import ClusterConfig, Member
from patroni.exceptions import PostgresConnectionException
from patroni.ha import _MemberStatus
from patroni.interrupt import RequestInterrupted
from patroni.postgresql.config import get_param_diff
from patroni.postgresql.misc import PostgresqlRole, PostgresqlState
from patroni.psycopg import OperationalError
from patroni.utils import RetryFailedError, tzutc

from . import MockConnect, psycopg_connect
from .test_etcd import socket_getaddrinfo
from .test_ha import get_cluster_initialized_without_leader

future_restart_time = datetime.datetime.now(tzutc) + datetime.timedelta(days=5)
postmaster_start_time = datetime.datetime.now(tzutc)


class MockConnection:

    @staticmethod
    def get(*args):
        return psycopg_connect()

    @staticmethod
    def query(sql, *params):
        return [(postmaster_start_time, 0, '', 0, '', False, postmaster_start_time, 1, 'streaming', None, 0,
                 '[{"application_name":"walreceiver","client_addr":"1.2.3.4",'
                 + '"state":"streaming","sync_state":"async","sync_priority":0}]')]


class MockConnectionPool:

    @staticmethod
    def get(*args):
        return MockConnection()


class MockPostgresql:

    connection_pool = MockConnectionPool()
    name = 'test'
    state = PostgresqlState.RUNNING
    role = PostgresqlRole.PRIMARY
    server_version = 90625
    major_version = 90600
    sysid = 'dummysysid'
    scope = 'dummy'
    pending_restart_reason = {}
    wal_name = 'wal'
    lsn_name = 'lsn'
    wal_flush = '_flush'
    POSTMASTER_START_TIME = 'pg_catalog.pg_postmaster_start_time()'
    TL_LSN = 'CASE WHEN pg_catalog.pg_is_in_recovery()'
    mpp_handler = Mock()

    @staticmethod
    def postmaster_start_time():
        return postmaster_start_time

    @staticmethod
    def replica_cached_timeline(_):
        return 2

    @staticmethod
    def is_running():
        return True

    @staticmethod
    def replication_state_from_parameters(*args):
        return 'streaming'


class MockWatchdog(object):
    is_healthy = False


class MockHa(object):

    state_handler = MockPostgresql()
    watchdog = MockWatchdog()

    @staticmethod
    def update_failsafe(*args):
        return 'foo'

    @staticmethod
    def failsafe_is_active(*args):
        return True

    @staticmethod
    def is_failsafe_mode():
        return False

    @staticmethod
    def is_leader():
        return False

    @staticmethod
    def reinitialize(force=False, from_leader=False):
        return 'reinitialize'

    @staticmethod
    def restart(*args, **kwargs):
        return (True, '')

    @staticmethod
    def restart_scheduled():
        return False

    @staticmethod
    def delete_future_restart():
        return True

    @staticmethod
    def fetch_nodes_statuses(members):
        return [_MemberStatus(None, True, None, 0, {})]

    @staticmethod
    def schedule_future_restart(data):
        return True

    @staticmethod
    def is_lagging(wal):
        return False

    @staticmethod
    def get_effective_tags():
        return {'nosync': True}

    @staticmethod
    def wakeup():
        pass

    @staticmethod
    def is_paused():
        return True


class MockLogger(object):

    NORMAL_LOG_QUEUE_SIZE = 2
    queue_size = 3
    records_lost = 1


class MockPatroni(object):

    ha = MockHa()
    site = 'dc1'
    postgresql = ha.state_handler
    dcs = Mock()
    logger = MockLogger()
    tags = {"key1": True, "key2": False, "key3": 1, "key4": 1.4, "key5": "RandomTag"}
    version = '0.00'
    noloadbalance = PropertyMock(return_value=False)
    failover_priority = 1
    received_sigterm = False
    scheduled_restart = {'schedule': future_restart_time,
                         'postmaster_start_time': postgresql.postmaster_start_time()}

    @staticmethod
    def sighup_handler():
        pass

    @staticmethod
    def api_sigterm():
        pass


class MockRequest(object):

    def __init__(self, request):
        self.request = request.encode('utf-8')

    def makefile(self, *args, **kwargs):
        return IO(self.request)

    def sendall(self, *args, **kwargs):
        pass

    def settimeout(self, *args, **kwargs):
        pass


class MockRestApiServer(RestApiServer):

    def __init__(self, Handler, request, config=None):
        self.socket = 0
        self.serve_forever = Mock()
        MockRestApiServer._BaseServer__is_shut_down = Mock()
        MockRestApiServer._BaseServer__shutdown_request = True
        config = config or {'listen': '127.0.0.1:8008', 'auth': 'test:test', 'certfile': 'dumb', 'verify_client': 'a',
                            'http_extra_headers': {'foo': 'bar'}, 'https_extra_headers': {'foo': 'sbar'}}
        super(MockRestApiServer, self).__init__(MockPatroni(), config)
        Handler(MockRequest(request), ('0.0.0.0', 8080), self)


@patch('ssl.SSLContext.load_cert_chain', Mock())
@patch('ssl.SSLContext.wrap_socket', Mock(return_value=0))
@patch('patroni.api.PatroniThreadPoolExecutor', Mock())
@patch.object(HTTPServer, '__init__', Mock())
class TestRestApiHandler(unittest.TestCase):

    _authorization = '\nAuthorization: Basic dGVzdDp0ZXN0'

    def test_do_GET(self):
        MockPostgresql.pending_restart_reason = {'max_connections': get_param_diff('200', '100')}
        MockPatroni.dcs.cluster.status.last_lsn = 20
        with patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True)):
            MockRestApiServer(RestApiHandler, 'GET /replica')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=10MB')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=10485760')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=replication_state=streaming')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=10485760&replication_state=streaming')
        MockRestApiServer(RestApiHandler, 'GET /read-only')
        with patch.object(RestApiHandler, 'get_postgresql_status', Mock(return_value={})):
            MockRestApiServer(RestApiHandler, 'GET /replica')
        with patch.object(RestApiHandler, 'get_postgresql_status', Mock(return_value={'role': PostgresqlRole.PRIMARY})):
            MockRestApiServer(RestApiHandler, 'GET /replica')
        with patch.object(RestApiHandler, 'get_postgresql_status',
                          Mock(return_value={'state': PostgresqlState.RUNNING})):
            MockRestApiServer(RestApiHandler, 'GET /health')
        MockRestApiServer(RestApiHandler, 'GET /leader')
        with patch.object(RestApiHandler, 'get_postgresql_status',
                          Mock(return_value={'role': PostgresqlRole.REPLICA, 'sync_standby': True})):
            MockRestApiServer(RestApiHandler, 'GET /synchronous')
            MockRestApiServer(RestApiHandler, 'GET /read-only-sync')
        with patch.object(RestApiHandler, 'get_postgresql_status',
                          Mock(return_value={'role': PostgresqlRole.REPLICA, 'quorum_standby': True})):
            MockRestApiServer(RestApiHandler, 'GET /quorum')
            MockRestApiServer(RestApiHandler, 'GET /read-only-quorum')
        with patch.object(RestApiHandler, 'get_postgresql_status',
                          Mock(return_value={'role': PostgresqlRole.REPLICA})):
            MockRestApiServer(RestApiHandler, 'GET /asynchronous')
            MockRestApiServer(RestApiHandler, 'GET /replica?replication_state=streaming')
        with patch.object(MockHa, 'is_leader', Mock(return_value=True)):
            MockRestApiServer(RestApiHandler, 'GET /replica')
            MockRestApiServer(RestApiHandler, 'GET /read-only-sync')
            MockRestApiServer(RestApiHandler, 'GET /read-only-quorum')
            with patch.object(global_config.__class__, 'is_standby_cluster', Mock(return_value=True)):
                MockRestApiServer(RestApiHandler, 'GET /standby_leader')
        MockPatroni.dcs.cluster = None
        with patch.object(RestApiHandler, 'get_postgresql_status', Mock(return_value={'role': PostgresqlRole.PRIMARY})):
            MockRestApiServer(RestApiHandler, 'GET /primary')
        with patch.object(MockHa, 'restart_scheduled', Mock(return_value=True)):
            MockRestApiServer(RestApiHandler, 'GET /primary')
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /primary'))
        with patch.object(RestApiServer, 'query',
                          Mock(return_value=[('', 1, '', '', '', '', False, None, 0, None, 0, '')])):
            self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /patroni'))
        with patch.object(global_config.__class__, 'is_standby_cluster', Mock(return_value=True)), \
                patch.object(global_config.__class__, 'is_paused', Mock(return_value=True)):
            MockRestApiServer(RestApiHandler, 'GET /standby_leader')

        # test tags
        #
        MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                          'tag_key1=true&tag_key2=False&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')
        #
        with patch.object(RestApiHandler, 'get_postgresql_status', Mock(return_value={'role': PostgresqlRole.PRIMARY})):
            MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                              'tag_key1=true&tag_key2=False&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /primary?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')
        #
        with patch.object(RestApiHandler, 'get_postgresql_status',
                          Mock(return_value={'role': PostgresqlRole.STANDBY_LEADER})):
            MockRestApiServer(RestApiHandler, 'GET /standby_leader?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /standby_leader?lag=1M&'
                                              'tag_key1=true&tag_key2=False&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /standby_leader?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /standby_leader?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')
        #
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                          'tag_key1=true&tag_key2=False&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')
        #
        with patch.object(RestApiHandler, 'get_postgresql_status', Mock(return_value={'role': PostgresqlRole.PRIMARY})):
            MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                              'tag_key1=true&tag_key2=False&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
            MockRestApiServer(RestApiHandler, 'GET /replica?lag=1M&'
                                              'tag_key1=true&tag_key2=false&'
                                              'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')
        #
        MockRestApiServer(RestApiHandler, 'GET /read-write?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /read-write?lag=1M&'
                                          'tag_key1=true&tag_key2=False&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /read-write?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1.0&tag_key4=1.4&tag_key5=RandomTag')
        MockRestApiServer(RestApiHandler, 'GET /read-write?lag=1M&'
                                          'tag_key1=true&tag_key2=false&'
                                          'tag_key3=1&tag_key4=1.4&tag_key5=RandomTag&tag_key6=RandomTag2')

    @patch.object(MockPatroni, 'dcs')
    def test_do_OPTIONS(self, mock_dcs):
        mock_dcs.cluster.status.last_lsn = 20
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'OPTIONS / HTTP/1.0'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_HEAD(self, mock_dcs):
        mock_dcs.cluster.status.last_lsn = 20
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'HEAD / HTTP/1.0'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_liveness(self, mock_dcs):
        mock_dcs.ttl.return_value = PropertyMock(30)
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /liveness HTTP/1.0'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_readiness(self, mock_dcs):
        mock_dcs.cluster.status.last_lsn = 5
        MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')
        with patch.object(MockHa, 'is_leader', Mock(return_value=True)):
            MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')
        with patch.object(MockPostgresql, 'state', PropertyMock(return_value=PostgresqlState.STOPPED)):
            MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')

        # Replica not streaming results in error
        with patch.object(MockPostgresql, 'replication_state_from_parameters', Mock(return_value=None)), \
                patch.object(RestApiHandler, '_write_status_code_only') as response_mock:
            MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')
            response_mock.assert_called_with(503)

        def patch_query(latest_lsn, received_location, replayed_location):
            return patch.object(MockConnection, 'query', Mock(return_value=[
                (postmaster_start_time, 0, '', replayed_location, '', False, postmaster_start_time, latest_lsn,
                 None, None, received_location, '[]')]))

        # Replica lagging on replay
        with patch_query(latest_lsn=120, received_location=115, replayed_location=100), \
                patch.object(RestApiHandler, '_write_status_code_only') as response_mock:
            MockRestApiServer(RestApiHandler, 'GET /readiness?lag=10&mode=write HTTP/1.0')
            response_mock.assert_called_with(200)
            response_mock.reset_mock()
            MockRestApiServer(RestApiHandler, 'GET /readiness?lag=10 HTTP/1.0')
            response_mock.assert_called_with(503)

        # DCS not available
        mock_dcs.cluster = None
        with patch_query(None, None, None), \
                patch.object(RestApiHandler, '_write_status_code_only') as response_mock:
            # Failsafe active
            MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')
            response_mock.assert_called_with(200)
            response_mock.reset_mock()
            # Failsafe disabled:
            with patch.object(MockHa, 'failsafe_is_active', Mock(return_value=False)):
                MockRestApiServer(RestApiHandler, 'GET /readiness HTTP/1.0')
                response_mock.assert_called_with(503)

    @patch.object(MockPostgresql, 'state', PropertyMock(return_value=PostgresqlState.STOPPED))
    def test_do_GET_patroni(self):
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /patroni'))

    @patch.object(MockPostgresql, 'major_version', 190000)
    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_patroni_standby_timeline(self, mock_dcs):
        mock_dcs.cluster = get_cluster_initialized_without_leader()
        connections = {'heartbeat': Mock(), 'restapi': Mock()}
        connections['restapi'].query.return_value = [
            (postmaster_start_time, 0, '', 0, '', False, postmaster_start_time, 1, 'streaming', None, 0, None, 3)]
        with patch.object(MockConnectionPool, 'get', Mock(side_effect=connections.get)), \
                patch.object(MockPostgresql, 'replica_cached_timeline') as mock_timeline, \
                patch.object(RestApiHandler, '_write_status_response') as mock_response:
            MockRestApiServer(RestApiHandler, 'GET /patroni')
        self.assertEqual(mock_response.call_args[0][1]['timeline'], 3)
        self.assertTrue(connections['restapi'].query.call_args[0][0].endswith(
            'AS ri), rc.last_replayed_tli FROM pg_catalog.pg_stat_get_wal_receiver() AS wr,'
            ' pg_catalog.pg_stat_get_recovery() AS rc'))
        mock_timeline.assert_not_called()
        connections['heartbeat'].query.assert_not_called()

    def test_basicauth(self):
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'POST /restart HTTP/1.0'))
        MockRestApiServer(RestApiHandler, 'POST /restart HTTP/1.0\nAuthorization:')

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_cluster(self, mock_dcs):
        mock_dcs.get_cluster.return_value = get_cluster_initialized_without_leader()
        mock_dcs.get_cluster.return_value.members[1].data['xlog_location'] = 11
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /cluster'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_history(self, mock_dcs):
        mock_dcs.cluster = get_cluster_initialized_without_leader()
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /history'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_config(self, mock_dcs):
        mock_dcs.cluster.config.data = {}
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /config'))
        mock_dcs.cluster.config = None
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /config'))

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_metrics(self, mock_dcs):
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /metrics'))
        # Test with failsafe_mode enabled
        with patch.object(MockHa, 'is_failsafe_mode', Mock(return_value=True)):
            self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /metrics'))
        # Test with node as a member of failsafe topology
        type(mock_dcs).failsafe = PropertyMock(return_value={'test': 'http://foo:8080/patroni'})
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /metrics'))
        # Test with node not in failsafe topology
        type(mock_dcs).failsafe = PropertyMock(return_value={'other_node': 'http://foo:8080/patroni'})
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /metrics'))
        # Test with failsafe as None
        type(mock_dcs).failsafe = PropertyMock(return_value=None)
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /metrics'))

    @patch.object(MockPatroni, 'dcs', Mock())
    @patch('ssl._ssl._test_decode_cert', Mock(return_value={'notAfter': 'Aug 15 21:10:38 2026 GMT'}))
    def test_do_GET_metrics_certificate_expiry(self):
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, 'GET /metrics')
            self.assertIn('patroni_restapi_certificate_expiry{scope="dummy",name="test"} 1786828238',
                          response_mock.call_args[0][1])

        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, 'GET /metrics',
                              {'listen': '127.0.0.1:8008', 'auth': 'test:test'})
            self.assertNotIn('patroni_restapi_certificate_expiry', response_mock.call_args[0][1])

    @patch.object(MockPatroni, 'dcs')
    def test_do_PATCH_config(self, mock_dcs):
        config = {'postgresql': {'use_slots': False, 'use_pg_rewind': True, 'parameters': {'wal_level': 'logical'}}}
        mock_dcs.get_cluster.return_value.config = ClusterConfig.from_node(1, json.dumps(config))
        request = 'PATCH /config HTTP/1.0' + self._authorization
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request))
        request += '\nContent-Length: '
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request + '34\n\n{"postgresql":{"use_slots":false}}'))
        config['ttl'] = 5
        config['postgresql'].update({'use_slots': {'foo': True}, "parameters": None})
        config = json.dumps(config)
        request += str(len(config)) + '\n\n' + config
        MockRestApiServer(RestApiHandler, request)
        mock_dcs.set_config_value.return_value = False
        MockRestApiServer(RestApiHandler, request)
        mock_dcs.get_cluster.return_value.config = None
        MockRestApiServer(RestApiHandler, request)

    def test_request_body_limit(self):
        request = 'PUT /config HTTP/1.0' + self._authorization + '\nContent-Length: '
        with patch.object(RestApiHandler, 'send_error', Mock(return_value=None)) as mock_send_error:
            MockRestApiServer(RestApiHandler, request + '-1\n\n{"a": "b"}')
            MockRestApiServer(RestApiHandler, request + '1048577\n\n')
        self.assertEqual(mock_send_error.call_args_list, [mock.call(400), mock.call(413)])

    @patch.object(MockPatroni, 'dcs')
    def test_do_PUT_config(self, mock_dcs):
        mock_dcs.get_cluster.return_value.config = ClusterConfig.from_node(1, '{}')
        request = 'PUT /config HTTP/1.0' + self._authorization + '\nContent-Length: '
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request + '2\n\n{}'))
        config = '{"foo": "bar"}'
        request += str(len(config)) + '\n\n' + config
        MockRestApiServer(RestApiHandler, request)
        mock_dcs.set_config_value.return_value = False
        MockRestApiServer(RestApiHandler, request)
        mock_dcs.get_cluster.return_value.config = ClusterConfig.from_node(1, config)
        MockRestApiServer(RestApiHandler, request)

    @patch.object(MockPatroni, 'dcs')
    def test_do_GET_failsafe(self, mock_dcs):
        type(mock_dcs).failsafe = PropertyMock(return_value={'node1': 'http://foo:8080/patroni'})
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /failsafe'))
        type(mock_dcs).failsafe = PropertyMock(return_value=None)
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /failsafe'))

    def test_do_POST_failsafe(self):
        with patch.object(MockHa, 'is_failsafe_mode', Mock(return_value=False), create=True):
            self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'POST /failsafe HTTP/1.0' + self._authorization))
        with patch.object(MockHa, 'is_failsafe_mode', Mock(return_value=True), create=True):
            self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'POST /failsafe HTTP/1.0' + self._authorization
                                                   + '\nContent-Length: 9\n\n{"a":"b"}'))

    @patch.object(MockPatroni, 'sighup_handler', Mock())
    def test_do_POST_reload(self):
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'POST /reload HTTP/1.0' + self._authorization))

    def test_do_POST_wakeup(self):
        request = 'POST /wakeup HTTP/1.0'
        with patch.object(MockHa, 'new_leader_wakeup', create=True) as wakeup, \
                patch.object(RestApiHandler, 'write_response', return_value=None) as respond:
            MockRestApiServer(RestApiHandler, request)
            wakeup.assert_not_called()
            self.assertEqual(respond.call_args[0][0], 401)

            MockRestApiServer(RestApiHandler, request + self._authorization)
            wakeup.assert_called_once_with()
            respond.assert_called_with(200, 'OK')

    @patch('os.environ', {'BEHAVE_DEBUG': 'true'})
    @patch('os.name', 'nt')
    def test_do_POST_sigterm(self):
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'POST /sigterm HTTP/1.0' + self._authorization))

    @patch.object(global_config.__class__, 'is_paused', PropertyMock(return_value=False))
    def test_do_POST_restart(self):
        request = 'POST /restart HTTP/1.0' + self._authorization
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request))

        with patch.object(MockHa, 'restart', Mock(side_effect=Exception)):
            MockRestApiServer(RestApiHandler, request)

        post = request + '\nContent-Length: '

        def make_request(request=None, **kwargs):
            request = json.dumps(kwargs) if request is None else request
            return '{0}{1}\n\n{2}'.format(post, len(request), request)

        # empty request
        request = make_request('')
        MockRestApiServer(RestApiHandler, request)
        # invalid request
        request = make_request('foobar=baz')
        MockRestApiServer(RestApiHandler, request)
        # wrong role
        request = make_request(schedule=future_restart_time.isoformat(), role='unknown', postgres_version='9.5.3')
        MockRestApiServer(RestApiHandler, request)
        # wrong version
        request = make_request(schedule=future_restart_time.isoformat(),
                               role=PostgresqlRole.PRIMARY, postgres_version='9.5.3.1')
        MockRestApiServer(RestApiHandler, request)
        # unknown filter
        request = make_request(schedule=future_restart_time.isoformat(), batman='lives')
        MockRestApiServer(RestApiHandler, request)
        # incorrect schedule
        request = make_request(schedule='2016-08-42 12:45TZ+1', role=PostgresqlRole.PRIMARY)
        MockRestApiServer(RestApiHandler, request)
        for schedule in ('100000000000000000000-01-01', '55550000000000000814674440730m'):
            with patch.object(RestApiHandler, 'write_response') as response_mock:
                MockRestApiServer(RestApiHandler, make_request(schedule=schedule))
                response_mock.assert_called_with(
                    422, 'Unable to parse scheduled timestamp. It should be in an unambiguous format, e.g. ISO 8601')
        # everything fine, but the schedule is missing
        request = make_request(role=PostgresqlRole.PRIMARY, postgres_version='9.5.2')
        MockRestApiServer(RestApiHandler, request)
        for accepted, stopping, code in ((True, False, 202), (False, False, 409), (False, True, 503)):
            with patch.object(MockHa, 'schedule_future_restart', return_value=accepted), \
                    patch.object(MockPatroni, 'received_sigterm', stopping), \
                    patch.object(RestApiHandler, 'write_response') as response:
                MockRestApiServer(RestApiHandler, make_request(schedule=future_restart_time.isoformat()))
                self.assertEqual(response.call_args[0][0], code)
        for retval in (True, False):
            with patch.object(MockHa, 'restart', Mock(return_value=(retval, "foo"))):
                request = make_request(role=PostgresqlRole.PRIMARY, postgres_version='9.5.2')
                MockRestApiServer(RestApiHandler, request)

        with patch.object(global_config.__class__, 'is_paused', PropertyMock(return_value=True)):
            MockRestApiServer(RestApiHandler,
                              make_request(schedule='2016-08-42 12:45TZ+1', role=PostgresqlRole.PRIMARY))
            # Valid timeout
            MockRestApiServer(RestApiHandler, make_request(timeout='60s'))
            # Invalid timeout
            MockRestApiServer(RestApiHandler, make_request(timeout='42towels'))

    def test_do_DELETE_restart(self):
        for deleted, stopping, code in ((True, False, 200), (False, False, 404), (False, True, 503)):
            with patch.object(MockHa, 'delete_future_restart', return_value=deleted), \
                    patch.object(MockPatroni, 'received_sigterm', stopping), \
                    patch.object(RestApiHandler, 'write_response') as response:
                MockRestApiServer(RestApiHandler, 'DELETE /restart HTTP/1.0' + self._authorization)
                self.assertEqual(response.call_args[0][0], code)

    @patch.object(MockPatroni, 'dcs')
    def test_do_DELETE_switchover(self, mock_dcs):
        request = 'DELETE /switchover HTTP/1.0' + self._authorization
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request))
        mock_dcs.manual_failover.return_value = False
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request))
        mock_dcs.get_cluster.return_value.failover = None
        self.assertIsNotNone(MockRestApiServer(RestApiHandler, request))

    def test_do_POST_reinitialize(self):
        request = 'POST /reinitialize HTTP/1.0' + self._authorization + \
                  '\nContent-Length: 36\n\n{"force": true, "from_leader": true}'
        MockRestApiServer(RestApiHandler, request)
        with patch.object(MockHa, 'reinitialize', Mock(return_value=None)):
            MockRestApiServer(RestApiHandler, request)

    @patch('time.sleep', Mock())
    def test_RestApiServer_query(self):
        with patch.object(MockConnection, 'query', Mock(side_effect=RetryFailedError('bla'))):
            self.assertIsNotNone(MockRestApiServer(RestApiHandler, 'GET /patroni'))

    @patch('time.sleep', Mock())
    @patch.object(MockPatroni, 'dcs')
    def test_do_POST_switchover(self, dcs):
        dcs.loop_wait = 10
        cluster = dcs.get_cluster.return_value

        post = 'POST /switchover HTTP/1.0' + self._authorization + '\nContent-Length: '

        # Invalid content
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, post + '7\n\n{"1":2}')
            response_mock.assert_called_with(400, 'Switchover could be performed only from a specific leader')

        # Empty content
        request = post + '0\n\n'
        MockRestApiServer(RestApiHandler, request)

        # [Switchover without a candidate]

        # Cluster with only a leader
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            cluster.leader.name = 'postgresql1'
            request = post + '25\n\n{"leader": "postgresql1"}'
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(
                412, 'switchover is not possible: cluster does not have members except leader')

        # Switchover in pause mode
        with patch.object(RestApiHandler, 'write_response') as response_mock, \
             patch.object(global_config.__class__, 'is_paused', PropertyMock(return_value=True)):
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(
                400, 'Switchover is possible only to a specific candidate in a paused state')

        # No healthy nodes to promote in both sync and async mode
        for is_synchronous_mode, response in (
                (True, 'switchover is not possible: can not find sync_standby'),
                (False, 'switchover is not possible: cluster does not have members except leader')):
            with patch.object(global_config.__class__, 'is_synchronous_mode',
                              PropertyMock(return_value=is_synchronous_mode)), \
                 patch.object(RestApiHandler, 'write_response') as response_mock:
                MockRestApiServer(RestApiHandler, request)
                response_mock.assert_called_with(412, response)

        # [Switchover to the candidate specified]

        # Candidate to promote is the same as the leader specified
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            request = post + '53\n\n{"leader": "postgresql2", "candidate": "postgresql2"}'
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(400, 'Switchover target and source are the same')

        # Current leader is different from the one specified
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            cluster.leader.name = 'postgresql2'
            request = post + '53\n\n{"leader": "postgresql1", "candidate": "postgresql2"}'
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(412, 'leader name does not match')

        # Candidate to promote is not a member of the cluster
        cluster.leader.name = 'postgresql1'
        cluster.sync.matches.return_value = False
        for is_synchronous_mode, response in (
                (True, 'candidate name does not match with sync_standby'), (False, 'candidate does not exists')):
            with patch.object(global_config.__class__, 'is_synchronous_mode',
                              PropertyMock(return_value=is_synchronous_mode)), \
                 patch.object(RestApiHandler, 'write_response') as response_mock:
                MockRestApiServer(RestApiHandler, request)
                response_mock.assert_called_with(412, response)

        cluster.members = [Member(0, 'postgresql0', 30, {'api_url': 'http'}),
                           Member(0, 'postgresql2', 30, {'api_url': 'http'})]

        # Failover key is empty in DCS
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            cluster.failover = None
            cluster.is_unlocked.return_value = False
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(503, 'Switchover failed')

        # Result polling failed
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            dcs.get_cluster.side_effect = [cluster]
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(
                503,
                'Switchover status unknown after 20 seconds; operation may still be in progress'
            )

        # Switchover to a node different from the candidate specified
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            cluster2 = cluster.copy()
            cluster2.leader.name = 'postgresql0'
            cluster2.is_unlocked.return_value = False
            dcs.get_cluster.side_effect = [cluster, cluster2]
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(200, 'Switched over to "postgresql0" instead of "postgresql2"')

        # Successful switchover to the candidate
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            cluster2.leader.name = 'postgresql2'
            dcs.get_cluster.side_effect = [cluster, cluster2]
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(200, 'Successfully switched over to "postgresql2"')

        with patch.object(RestApiHandler, 'write_response') as response_mock:
            dcs.manual_failover.return_value = False
            dcs.get_cluster.side_effect = None
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(503, 'failed to write failover key into DCS')

        dcs.manual_failover.return_value = True

        # Candidate is not healthy to be promoted
        with patch.object(MockHa, 'fetch_nodes_statuses', Mock(return_value=[])), \
             patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(412, 'switchover is not possible: no good candidates have been found')

        # [Scheduled switchover]

        # Valid future date
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            request = post + '103\n\n{"leader": "postgresql1", "member": "postgresql2",' + \
                             ' "scheduled_at": "6016-02-15T18:13:30.568224+01:00"}'
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(202, 'Switchover scheduled')

        # Schedule in paused mode
        with patch.object(RestApiHandler, 'write_response') as response_mock, \
             patch.object(global_config.__class__, 'is_paused', PropertyMock(return_value=True)):
            dcs.manual_failover.return_value = False
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(400, "Can't schedule switchover in the paused state")

        # No timezone specified
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            request = post + '97\n\n{"leader": "postgresql1", "member": "postgresql2",' + \
                             ' "scheduled_at": "6016-02-15T18:13:30.568224"}'
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(400, 'Timezone information is mandatory for the scheduled switchover')

        request = post + '103\n\n{"leader": "postgresql1", "member": "postgresql2", "scheduled_at": "'

        # Scheduled in the past
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, request + '1016-02-15T18:13:30.568224+01:00"}')
            response_mock.assert_called_with(422, 'Cannot schedule switchover in the past')

        # Invalid date
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, request + '2010-02-29T18:13:30.568224+01:00"}')
            response_mock.assert_called_with(
                422, 'Unable to parse scheduled timestamp. It should be in an unambiguous format, e.g. ISO 8601')

        # [Multi-site switchover]

        # site and candidate
        request = post + '114\n\n{"leader": "postgresql1", "candidate": "postgresql2", "site": "dc1"}'
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, request)
            dcs.manual_failover.assert_called_with('postgresql1', 'postgresql2', scheduled_at=None, site=None)

        # no members in site
        request = post + '53\n\n{"leader": "postgresql1", "site": "dc1"}'
        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(412, 'switchover is not possible: can not find members in site dc1')

            cluster.members = [Member(0, 'postgresql0', 30, {'api_url': 'http', 'site': 'dc1'}),
                               Member(0, 'postgresql2', 30, {'api_url': 'http'})]
            cluster2.leader.name = 'postgresql0'
            dcs.get_cluster.side_effect = [cluster, cluster2]
            dcs.manual_failover.return_value = True
            MockRestApiServer(RestApiHandler, request)
            response_mock.assert_called_with(200, 'Successfully switched over to "postgresql0"')

    def test_do_POST_failover(self):
        post = 'POST /failover HTTP/1.0' + self._authorization + '\nContent-Length: '

        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, post + '14\n\n{"leader":"1"}')
            response_mock.assert_called_once_with(400, 'Failover could be performed only to a specific candidate')

        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, post + '37\n\n{"candidate":"2","scheduled_at": "1"}')
            response_mock.assert_called_once_with(400, "Failover can't be scheduled")

        with patch.object(RestApiHandler, 'write_response') as response_mock:
            MockRestApiServer(RestApiHandler, post + '30\n\n{"leader":"1","candidate":"2"}')
            response_mock.assert_called_once_with(412, 'leader name does not match')

    @patch.object(MockHa, 'is_leader', Mock(return_value=True))
    def test_do_POST_citus(self):
        post = 'POST /citus HTTP/1.0' + self._authorization + '\nContent-Length: '
        MockRestApiServer(RestApiHandler, post + '0\n\n')
        MockRestApiServer(RestApiHandler, post + '14\n\n{"leader":"1"}')

    @patch.object(MockHa, 'is_leader', Mock(return_value=True))
    def test_do_POST_mpp(self):
        post = 'POST /mpp HTTP/1.0' + self._authorization + '\nContent-Length: '
        MockRestApiServer(RestApiHandler, post + '0\n\n')
        MockRestApiServer(RestApiHandler, post + '14\n\n{"leader":"1"}')

    def test_setup_bounds_request_with_a_timeout(self):
        # A client that completes the TLS handshake (or connects in plain HTTP) and then sends nothing
        # would otherwise hold a pool worker forever, so the connection gets a timeout of its own.
        with patch.object(MockRequest, 'settimeout') as mock_settimeout:
            MockRestApiServer(RestApiHandler, 'GET /replica')
        mock_settimeout.assert_called_once_with(5)

    def test_handler_exception_returns_503(self):
        with patch.object(RestApiHandler, 'do_GET_cluster', Mock(side_effect=Exception('sensitive details'))), \
                patch.object(RestApiHandler, 'send_error') as response_mock:
            with self.assertRaisesRegex(Exception, 'sensitive details'):
                MockRestApiServer(RestApiHandler, 'GET /cluster HTTP/1.0' + self._authorization)
        response_mock.assert_called_once_with(503)


class TestRestApiServer(unittest.TestCase):

    @patch('ssl.SSLContext.load_cert_chain', Mock())
    @patch('ssl.SSLContext.set_ciphers', Mock())
    @patch('ssl.SSLContext.wrap_socket', Mock(return_value=0))
    @patch('patroni.api.PatroniThreadPoolExecutor', Mock())
    @patch.object(HTTPServer, '__init__', Mock())
    def setUp(self):
        self.srv = MockRestApiServer(Mock(), '', {'listen': '*:8008', 'certfile': 'a', 'verify_client': 'required',
                                                  'ciphers': '!SSLv1:!SSLv2:!SSLv3:!TLSv1:!TLSv1.1',
                                                  'allowlist': ['127.0.0.1', '::1/128', '::1/zxc'],
                                                  'allowlist_include_members': True, 'thread_pool_size': 'a'})

    @patch.object(socket, 'getfqdn', side_effect=AssertionError('Unexpected reverse DNS lookup'))
    def test_server_bind(self, mock_getfqdn):
        for address in (('127.0.0.1', 8008), ('::1', 8008, 0, 0)):
            with self.subTest(address=address):
                requested_address = (address[0], 0) + address[2:]
                self.srv.server_address = requested_address
                self.srv.socket = Mock()
                self.srv.socket.getsockname.return_value = address

                self.srv.server_bind()

                self.srv.socket.bind.assert_called_once_with(requested_address)
                self.assertEqual(self.srv.server_address, address)
                self.assertEqual(self.srv.server_name, address[0])
                self.assertEqual(self.srv.server_port, address[1])

        self.srv.socket.bind.side_effect = socket.error('bind failed')
        with self.assertRaisesRegex(socket.error, 'bind failed'):
            self.srv.server_bind()
        mock_getfqdn.assert_not_called()

    @patch.object(HTTPServer, '__init__', Mock())
    def test_listen_on_all_addresses(self):
        ipv4 = (socket.AF_INET, socket.SOCK_STREAM, 0, '', ('0.0.0.0', 8008))
        ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 0, '', ('::', 8008, 0, 0))
        for host, dual_stack, info, family, accept_ipv4 in (
                ('*', True, [ipv4, ipv6], socket.AF_INET6, True),
                ('', True, [ipv4, ipv6], socket.AF_INET6, True),
                ('*', True, [ipv4], socket.AF_INET, False),
                ('*', False, [ipv4, ipv6], socket.AF_INET, False),
                ('::', True, [ipv6], socket.AF_INET6, False)):
            with self.subTest(host=host, dual_stack=dual_stack, info=info), \
                    patch('patroni.api.getaddrinfo', Mock(return_value=info)), \
                    patch.object(RestApiServer, '_RestApiServer__has_dual_stack', Mock(return_value=dual_stack)):
                self.srv._RestApiServer__httpserver_init(host, 8008)
                self.assertEqual(self.srv.address_family, family)
                self.srv.server_address = info[0][4]
                self.srv.socket = Mock()
                self.srv.socket.getsockname.return_value = info[0][4]
                self.srv.server_bind()
                self.assertEqual(mock.call(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, False)
                                 in self.srv.socket.setsockopt.mock_calls, accept_ipv4)

    @patch.object(HTTPServer, '__init__', Mock())
    def test_reload_config(self):
        import ssl

        self.srv.start()
        policy = self.srv._RestApiServer__access_policy
        bad_config = {'listen': 'foo'}
        self.assertRaises(ValueError, MockRestApiServer, None, '', bad_config)
        self.assertRaises(ValueError, self.srv.reload_config, bad_config)
        self.assertRaises(ValueError, self.srv.reload_config, {})
        with patch('ssl.create_default_context') as create_context, \
                patch.object(HTTPServer, 'shutdown') as shutdown, \
                patch.object(MockRestApiServer, 'server_close', Mock()):
            config = dict(self.srv._RestApiServer__ssl_options, listen='*:8008', cafile='new-ca.pem', auth='new:auth')
            create_context.return_value.wrap_socket.return_value = self.srv.socket
            for failure in (create_context, create_context.return_value.set_ciphers,
                            create_context.return_value.load_cert_chain):
                error = failure.side_effect = ssl.SSLError('invalid TLS configuration')
                with self.assertRaises(OSError) as e:
                    self.srv.reload_config(config)
                self.assertIs(e.exception.__cause__, error)
                self.assertIn('cafile=new-ca.pem', str(e.exception))
                self.assertIn(str(error), str(e.exception))
                failure.side_effect = None
                shutdown.assert_not_called()
                self.assertIs(self.srv._RestApiServer__access_policy, policy)
                self.assertTrue(self.srv.reload_local_certificate())

            def start():
                self.assertFalse(self.srv._RestApiServer__access_policy.allowlist)
                self.assertIsNotNone(self.srv.check_auth_header(None))
                self.assertTrue(self.srv.check_basic_auth_key('bmV3OmF1dGg='))

            with patch.object(self.srv, 'start', side_effect=start) as mock_start:
                self.srv.reload_config(config)
            shutdown.assert_called_once_with(self.srv)
            mock_start.assert_called_once_with()
        with patch.object(socket.socket, 'setsockopt', Mock(side_effect=socket.error)), \
                patch.object(MockRestApiServer, 'server_close', Mock()):
            self.srv.reload_config({'listen': ':8008'})

    @patch('patroni.api.PatroniThreadPoolExecutor', Mock())
    @patch('ssl.create_default_context')
    def test_tls_error_hides_keyfile_password(self, create_context):
        import traceback

        marker = 'private-passphrase-marker'
        create_context.return_value.load_cert_chain.side_effect = lambda **kwargs: kwargs['password'].encode('utf-8')
        with self.assertRaises(OSError) as caught:
            RestApiServer(Mock(), {'listen': '127.0.0.1:0', 'certfile': 'server.pem', 'keyfile': 'server.key',
                                   'keyfile_password': marker + '\ud800'})
        error = caught.exception
        self.assertIn('server.pem', str(error))
        self.assertIn('server.key', str(error))
        self.assertNotIn(marker, ''.join(traceback.format_exception(type(error), error, None)))

    @patch.object(MockRestApiServer, 'server_close', Mock())
    def test_reload_config_retries_after_bind_failure(self):
        config = {'listen': '*:8008'}
        self.srv.start()
        self.srv._executor.submit.reset_mock()
        with patch.object(HTTPServer, '__init__', side_effect=[OSError('bind failed'), None]), \
                patch.object(HTTPServer, 'shutdown') as shutdown:
            self.assertRaisesRegex(OSError, 'bind failed', self.srv.reload_config, config)
            self.srv._executor.submit.assert_not_called()
            self.assertTrue(self.srv.reload_local_certificate())
            self.srv.reload_config(config)
            shutdown.assert_called_once_with(self.srv)
            self.srv._executor.submit.assert_called_once_with(self.srv.serve_forever)
            self.assertIsNone(self.srv.reload_local_certificate())

    @patch.object(HTTPServer, '__init__', Mock())
    def test_unbound_listener_after_failed_reload(self):
        self.srv.start()
        with patch.object(MockRestApiServer, 'server_close') as server_close, \
                patch.object(MockRestApiServer, '_set_fd_cloexec', Mock(side_effect=OSError('cloexec failed'))), \
                patch.object(HTTPServer, 'shutdown', side_effect=[None, AssertionError('no request loop')]) as shutdown:
            self.assertRaisesRegex(OSError, 'cloexec failed', self.srv.reload_config, {'listen': '*:8008'})
            self.assertEqual(server_close.call_count, 2)
            self.assertTrue(self.srv.reload_local_certificate())
            self.srv.shutdown()
        shutdown.assert_called_once_with(self.srv)

    @patch('socket.getaddrinfo', socket_getaddrinfo)
    @patch.object(MockPatroni, 'dcs')
    def test_check_access(self, mock_dcs):
        mock_dcs.cluster = get_cluster_initialized_without_leader()
        mock_dcs.cluster.members[1].data['api_url'] = 'http://127.0.0.1z:8011/patroni'
        mock_dcs.cluster.members.append(Member(0, 'bad-api-url', 30, {'api_url': 123}))
        mock_rh = Mock()
        mock_rh.client_address = ('127.0.0.2',)
        self.assertIsNot(self.srv.check_access(mock_rh), True)
        mock_rh.client_address = ('127.0.0.1',)
        mock_rh.request.getpeercert.return_value = None
        self.assertIsNot(self.srv.check_access(mock_rh), True)

    @patch('socket.getaddrinfo', socket_getaddrinfo)
    @patch.object(MockPatroni, 'dcs')
    def test_check_access_ipv4_mapped_address(self, mock_dcs):
        mock_dcs.cluster = get_cluster_initialized_without_leader()
        policy = self.srv._RestApiServer__access_policy
        for address, allowlist, include_members, expected in (
                ('::ffff:127.0.0.1', ['127.0.0.1'], False, True),
                ('::ffff:127.0.0.1', ['127.0.0.0/8'], False, True),
                ('::ffff:127.0.0.1', ['::ffff:127.0.0.0/104'], False, True),
                ('::ffff:127.0.0.1', [], True, True),
                ('::ffff:127.0.0.2', ['127.0.0.1'], True, None),
                ('::2', ['127.0.0.1'], True, None)):
            with self.subTest(address=address, allowlist=allowlist, include_members=include_members):
                self.srv._RestApiServer__access_policy = policy._replace(
                    allowlist=tuple(map(ip_network, allowlist)), allowlist_include_members=include_members)
                handler = Mock(client_address=(address, 8008, 0, 0), headers={})
                handler.write_response.return_value = None
                self.assertIs(self.srv.check_access(handler), expected)
                if not expected:
                    handler.write_response.assert_called_once_with(403, 'Access is denied')

    @patch.object(HTTPServer, '__init__', Mock())
    @patch.object(MockRestApiServer, 'server_close', Mock())
    def test_check_access_during_reload(self):
        handler = Mock(client_address=('127.0.0.1', 8008), headers={})
        initialize = self.srv._RestApiServer__initialize

        def initialize_listener(*args):
            initialize(*args)
            other_handler = Mock(client_address=handler.client_address, headers={})
            other_handler.request.getpeercert.return_value = None
            self.srv.check_access(other_handler, allowlist_check_members=False)
            other_handler.write_response.assert_called_once_with(403, 'client certificate required')

        def reload_and_return_certificate():
            self.srv.reload_config({'listen': '*:8008', 'allowlist': ['192.0.2.0/24'], 'auth': 'test:test'})
            return {'serialNumber': 'AA'}

        handler.request.getpeercert.side_effect = reload_and_return_certificate
        with patch.object(self.srv, '_RestApiServer__initialize', initialize_listener):
            self.assertIs(self.srv.check_access(handler, allowlist_check_members=False), True)
        handler.write_response.assert_not_called()
        self.srv.check_access(handler, allowlist_check_members=False)
        handler.write_response.assert_called_once_with(403, 'Access is denied')

    def test_access_policy_repr(self):
        policy = self.srv._RestApiServer__access_policy._replace(auth_key=b'dGVzdDp0ZXN0')
        self.assertNotIn('dGVzdDp0ZXN0', repr(policy))
        self.assertIn("auth_key='<hidden>'", repr(policy))
        self.assertIn('auth_key=None', repr(policy._replace(auth_key=None)))

    def test_handle_error(self):
        error = ValueError('test error')
        with self.assertLogs('patroni.api', level='WARNING') as captured_log:
            try:
                raise error
            except ValueError:
                self.assertIsNone(self.srv.handle_error(None, ('127.0.0.1', 55555)))

        self.assertEqual(len(captured_log.records), 1)
        record = captured_log.records[0]
        self.assertEqual(record.getMessage(), 'Exception happened during processing of request from 127.0.0.1:55555')
        self.assertIs(record.exc_info[1], error)
        self.assertIn('ValueError: test error', captured_log.output[0])

    def test_finish_request_connection_reset(self):
        import ssl

        # A client (e.g. a load-balancer performing health-checks) may reset the connection at any
        # point while the request is handled, not only in write_response(). finish_request() must
        # swallow a ConnectionError (plain HTTP) or ssl.SSLError (TLS) raised anywhere during handling
        # and log it at DEBUG, instead of letting it propagate to handle_error() as a WARNING.
        for exc in (ConnectionResetError(104, 'Connection reset by peer'), ssl.SSLError('reset'), RequestInterrupted()):
            self.srv.RequestHandlerClass = Mock(side_effect=exc)
            with patch('patroni.api.logger.debug') as mock_debug:
                self.assertIsNone(self.srv.finish_request(Mock(), ('127.0.0.1', 55555)))
            self.srv.RequestHandlerClass.assert_called_once()
            mock_debug.assert_called_once()
            self.assertIn('was interrupted' if isinstance(exc, RequestInterrupted) else 'was reset',
                          mock_debug.call_args[0][0])

    @patch.object(HTTPServer, '__init__', Mock(side_effect=socket.error))
    def test_socket_error(self):
        self.assertRaises(socket.error, MockRestApiServer, Mock(), '', {'listen': '*:8008'})

    def __create_socket(self):
        sock = socket.socket()
        try:
            import ssl
            ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
            ctx.check_hostname = False
            sock = ctx.wrap_socket(sock=sock)
            sock.do_handshake = Mock()
            sock.unwrap = Mock(side_effect=Exception)
        except Exception:
            pass
        return sock

    def test_process_request(self):
        with patch.object(self.srv._executor, 'submit', lambda f, r, c: f(r, c)):
            self.srv.process_request(self.__create_socket(), ('2', 54321))

    def test_shutdown_interrupts_clients(self):
        reading, writing, applied = Event(), Event(), Mock()

        class Handler(RestApiHandler):
            def do_POST(handler):
                reading.set()
                handler._read_json_content()
                applied()

            def do_GET(handler):
                handler.connection.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
                writing.set()
                handler.write_response(200, 'x' * (4 * 1024 * 1024))

        srv = RestApiServer(MockPatroni(), {'listen': '127.0.0.1:0', 'request_timeout': 60})
        srv.RequestHandlerClass = Handler

        def stop():
            srv.shutdown()
            srv.wait()

        srv.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(stop)
        with socket.create_connection(srv.server_address, timeout=3) as reader, socket.socket() as writer:
            reader.sendall(b'POST / HTTP/1.0\r\nContent-Length: 20\r\n\r\n{')
            writer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            writer.settimeout(3)
            writer.connect(srv.server_address)
            writer.sendall(b'GET / HTTP/1.0\r\n\r\n')
            self.assertTrue(reading.wait(3))
            self.assertTrue(writing.wait(3))
            stopping = Thread(target=stop, daemon=True)
            stopping.start()
            stopping.join(3)
            self.assertFalse(stopping.is_alive())
            self.assertEqual(reader.recv(1), b'')
            applied.assert_not_called()

    def test_parse_request_after_shutdown(self):
        self.srv.interrupter.interrupt()
        with patch.object(RestApiHandler, 'send_error') as response, \
                patch.object(RestApiHandler, 'do_GET') as handler:
            RestApiHandler(MockRequest('GET / HTTP/1.0\r\n\r\n'), ('127.0.0.1', 55555), self.srv)
        response.assert_called_once_with(503)
        handler.assert_not_called()

    def test_process_request_thread_ssl_handshake_reset(self):
        import ssl

        # A reset/failed TLS handshake (ssl.SSLError or a connection reset -- both OSError
        # subclasses) happens before the parent process_request_thread() (which is responsible for
        # closing the socket) is reached, so process_request_thread() must shut the request down
        # itself, log at DEBUG, and not proceed to handle the request.
        sock = self.__create_socket()
        if not isinstance(sock, ssl.SSLSocket):  # pragma: no cover - ssl not available
            self.skipTest('ssl is not available')
        for exc in (ssl.SSLError('handshake reset'), ConnectionResetError(104, 'reset')):
            sock.do_handshake = Mock(side_effect=exc)
            with patch.object(self.srv, 'shutdown_request') as mock_shutdown, \
                    patch.object(RestApiServer, 'finish_request') as mock_finish, \
                    patch('patroni.api.logger.debug') as mock_debug:
                self.assertIsNone(self.srv.process_request_thread(sock, ('127.0.0.1', 55555)))
            mock_finish.assert_not_called()
            mock_shutdown.assert_called_once_with(sock)
            self.assertTrue(any('SSL handshake' in c[0][0] for c in mock_debug.call_args_list if c[0]))

    def test_process_request_thread_ssl_handshake_timeout(self):
        import ssl

        # A client that opens a TCP connection to the TLS port and never sends a ClientHello would
        # otherwise block a pool worker forever. The handshake must be bounded by a timeout, and the
        # socket must go back to its original timeout once the handshake succeeded.
        sock = self.__create_socket()
        if not isinstance(sock, ssl.SSLSocket):  # pragma: no cover - ssl not available
            self.skipTest('ssl is not available')

        sock.do_handshake = Mock(side_effect=ssl.SSLWantReadError)
        with patch('patroni.interrupt._wait', return_value=[]) as mock_wait, \
                patch.object(sock, 'settimeout', wraps=sock.settimeout) as mock_settimeout, \
                patch.object(self.srv, 'shutdown_request') as mock_shutdown, \
                patch.object(RestApiServer, 'finish_request') as mock_finish:
            self.assertIsNone(self.srv.process_request_thread(sock, ('127.0.0.1', 55555)))
        sock.do_handshake.assert_called_once_with()
        mock_wait.assert_called_once()
        self.assertEqual([c[0][0] for c in mock_settimeout.call_args_list], [2, 0, 2])
        mock_finish.assert_not_called()
        mock_shutdown.assert_called_once_with(sock)

        sock.settimeout(None)
        sock.do_handshake = Mock()
        with patch.object(sock, 'settimeout', wraps=sock.settimeout) as mock_settimeout, \
                patch.object(self.srv, 'shutdown_request'), \
                patch.object(RestApiServer, 'finish_request', Mock()):
            self.srv.process_request_thread(sock, ('127.0.0.1', 55555))
        self.assertEqual([c[0][0] for c in mock_settimeout.call_args_list], [2, 0, 2, None])

    @patch('patroni.api.interruptible_call', side_effect=RequestInterrupted)
    def test_tls_waits_interrupted(self, interruptible):
        import ssl

        sock = Mock(spec=ssl.SSLSocket)
        with patch.object(HTTPServer, 'shutdown_request') as close, patch.object(self.srv, 'finish_request') as finish:
            self.srv.process_request_thread(sock, ('127.0.0.1', 55555))
        self.assertEqual(interruptible.call_args_list, [mock.call(sock, self.srv.interrupter, sock.do_handshake),
                                                        mock.call(sock, self.srv.interrupter, sock.unwrap)])
        finish.assert_not_called()
        close.assert_called_once_with(sock)

    @patch.object(HTTPServer, '__init__', Mock())
    def test_request_timeout_config(self):
        def reload_config(config):
            with patch.object(MockRestApiServer, 'server_close', Mock()):
                self.srv.reload_config(dict(config, listen=':8008'))

        reload_config({})
        self.assertEqual(self.srv.request_timeout, 5)

        reload_config({'request_timeout': 30})
        self.assertEqual(self.srv.request_timeout, 30)

        reload_config({'request_timeout': 0})
        self.assertEqual(self.srv.request_timeout, 1)

        with patch('patroni.api.logger.warning') as mock_warning:
            reload_config({'request_timeout': 'foo'})
        self.assertEqual(self.srv.request_timeout, 5)
        self.assertTrue(any('request_timeout' in str(c) for c in mock_warning.call_args_list))

    @patch.object(HTTPServer, '__init__', Mock())
    def test_handshake_timeout_config(self):
        import ssl

        if not isinstance(self.__create_socket(), ssl.SSLSocket):  # pragma: no cover - ssl not available
            self.skipTest('ssl is not available')

        def handshake_timeout():
            sock = self.__create_socket()
            with patch.object(sock, 'settimeout') as mock_settimeout, \
                    patch.object(RestApiServer, 'finish_request', Mock()):
                self.srv.process_request_thread(sock, ('127.0.0.1', 55555))
            return mock_settimeout.call_args_list[0][0][0]

        def reload_config(config):
            with patch.object(MockRestApiServer, 'server_close', Mock()):
                self.srv.reload_config(dict(config, listen=':8008'))

        reload_config({'handshake_timeout': 15})
        self.assertEqual(handshake_timeout(), 15)

        with patch('patroni.api.logger.warning') as mock_warning:
            reload_config({'handshake_timeout': 'foo'})
        self.assertEqual(handshake_timeout(), 2)
        self.assertTrue(any('handshake_timeout' in str(c) for c in mock_warning.call_args_list))

        reload_config({'handshake_timeout': 0})
        self.assertEqual(handshake_timeout(), 1)

        reload_config({})
        self.assertEqual(handshake_timeout(), 2)

    @patch.object(MockRestApiServer, 'process_request', Mock(side_effect=RuntimeError))
    @patch.object(MockRestApiServer, 'get_request')
    def test_process_request_error(self, mock_get_request):
        mock_get_request.return_value = (self.__create_socket(), ('127.0.0.1', 55555))
        self.srv._handle_request_noblock()

    @patch('ssl._ssl._test_decode_cert', Mock())
    def test_reload_local_certificate(self):
        self.assertTrue(self.srv.reload_local_certificate())

    @patch.object(HTTPServer, '__init__', Mock())
    @patch.object(MockRestApiServer, 'server_close', Mock())
    @patch('ssl.create_default_context')
    def test_reload_local_certificate_updates_expiry(self, create_context):
        config = dict(self.srv._RestApiServer__ssl_options, listen='*:8008')
        context = create_context.return_value
        context.wrap_socket.return_value = self.srv.socket
        with patch.object(self.srv, 'parse_certificate', return_value=('AA', 100)) as certificate:
            self.assertTrue(self.srv.reload_local_certificate())
            self.srv.reload_config(config)
            self.assertEqual(self.srv.ssl_not_after, 100)
            self.assertIsNone(self.srv.reload_local_certificate())

            certificate.return_value = ('BB', 200)
            self.assertTrue(self.srv.reload_local_certificate())
            context.load_cert_chain.side_effect = OSError('key mismatch')
            self.assertRaises(OSError, self.srv.reload_config, config)
            self.assertEqual(self.srv.ssl_not_after, 100)

            context.load_cert_chain.side_effect = None
            self.assertTrue(self.srv.reload_local_certificate())
            self.srv.reload_config(config)
            self.assertEqual(self.srv.ssl_not_after, 200)
            certificate.return_value = ('BB', 300)
            self.assertTrue(self.srv.reload_local_certificate())
            self.assertEqual(self.srv.ssl_not_after, 200)
            self.srv.reload_config(config)
            self.assertEqual(self.srv.ssl_not_after, 300)
            self.assertIsNone(self.srv.reload_local_certificate())

    @patch.object(HTTPServer, '__init__', Mock())
    @patch.object(MockRestApiServer, 'server_close', Mock())
    @patch('ssl.create_default_context')
    def test_certificate_changes_during_reload(self, create_context):
        config = {'listen': '*:8008', 'certfile': 'new.crt'}
        context = create_context.return_value
        context.wrap_socket.return_value = self.srv.socket
        original = ('AA', 100)
        with patch.object(self.srv, 'parse_certificate', return_value=original) as certificate, \
                patch.object(HTTPServer, 'shutdown') as shutdown:
            self.srv.reload_config(dict(config, certfile='old.crt'))
            self.srv.start()

            def rotate(*args, **kwargs):
                certificate.return_value = ('BB', 200)

            context.load_cert_chain.side_effect = rotate
            self.assertRaisesRegex(OSError, 'certificate changed', self.srv.reload_config, config)
            shutdown.assert_not_called()
            certificate.assert_called_with('new.crt')
            self.assertEqual(self.srv.ssl_not_after, 100)

            certificate.return_value = original
            self.assertTrue(self.srv.reload_local_certificate())
            context.load_cert_chain.side_effect = None
            shutdown.side_effect = rotate
            self.srv.reload_config(config)
            self.assertEqual(self.srv.ssl_not_after, 100)
            self.assertTrue(self.srv.reload_local_certificate())

            shutdown.side_effect = None
            self.srv.reload_config(config)
            self.assertEqual(self.srv.ssl_not_after, 200)
            self.assertIsNone(self.srv.reload_local_certificate())

    def test_parse_certificate(self):
        # the certificate configured in setUp() does not exist, therefore it can not be decoded
        self.assertEqual(self.srv.parse_certificate(), (None, None))

        with patch.object(self.srv, '_RestApiServer__ssl_options', {}):
            self.assertEqual(self.srv.parse_certificate(), (None, None))

        with patch.object(self.srv, '_RestApiServer__ssl_options', {'certfile': 'foo.crt'}):
            with patch('ssl._ssl._test_decode_cert',
                       Mock(return_value={'serialNumber': 'FF', 'notAfter': 'Aug 15 21:10:38 2026 GMT'})):
                self.assertEqual(self.srv.parse_certificate(), ('FF', 1786828238))

            with patch('ssl._ssl._test_decode_cert', Mock(return_value={'serialNumber': 'FF', 'notAfter': 'bad'})):
                self.assertEqual(self.srv.parse_certificate(), ('FF', None))

            with patch('ssl._ssl._test_decode_cert', Mock(return_value={})):
                self.assertEqual(self.srv.parse_certificate(), (None, None))

    @patch.object(HTTPServer, '__init__', Mock())
    @patch('ssl.SSLContext.load_cert_chain', Mock())
    @patch('ssl.SSLContext.wrap_socket', Mock(return_value=0))
    @patch('ssl._ssl._test_decode_cert', Mock(return_value={'notAfter': 'Aug 15 21:10:38 2026 GMT'}))
    def test_certificate_expiry_is_reset_when_switching_to_http(self):
        with patch.object(MockRestApiServer, 'server_close', Mock()):
            self.srv.reload_config({'listen': ':8008', 'certfile': 'a'})
            self.assertEqual(self.srv.ssl_not_after, 1786828238)

            self.srv.reload_config({'listen': ':8008'})
            self.assertIsNone(self.srv.ssl_not_after)

    def test_query(self):
        with patch.object(MockConnection, 'get', Mock(side_effect=OperationalError)):
            self.assertRaises(PostgresConnectionException, self.srv.query, 'SELECT 1')
        with patch.object(MockConnection, 'get', Mock(side_effect=[MockConnect(), OperationalError])), \
                patch.object(MockConnection, 'query') as mock_query:
            self.srv.query('SELECT 1')
            mock_query.assert_called_once_with('SELECT 1')

    def test_construct_server_tokens(self):
        #
        # Test cases (case insensitive values):
        # 1. 'original' server token - should return empty string
        self.assertEqual(self.srv.construct_server_tokens('original'), '')
        self.assertEqual(self.srv.construct_server_tokens('oriGINal'), '')

        # 2. 'productonly' server token - should return 'Patroni'
        self.assertEqual(self.srv.construct_server_tokens('productonly'), 'Patroni')
        self.assertEqual(self.srv.construct_server_tokens('prodUCTOnly'), 'Patroni')

        # 3. 'minimal' server token - should return 'Patroni/$version'
        self.assertEqual(self.srv.construct_server_tokens('minimal'), 'Patroni/0.00')
        self.assertEqual(self.srv.construct_server_tokens('miNIMal'), 'Patroni/0.00')

        # 4. Invalid server token - should exhibit 'original' behaviour and return an empty string.
        self.assertEqual(self.srv.construct_server_tokens('foobar'), '')
