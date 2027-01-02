import io
import os
import sys
import unittest

from copy import deepcopy
from unittest.mock import MagicMock, Mock, patch

from patroni import global_config
from patroni.config import ClusterConfig, Config, ConfigParseError
from patroni.postgresql.misc import PostgresqlRole
from patroni.utils import SyncCrossSiteMode

from .test_ha import get_cluster_initialized_with_only_leader


class TestConfig(unittest.TestCase):

    @patch('os.path.isfile', Mock(return_value=True))
    @patch('json.load', Mock(side_effect=Exception))
    @patch('builtins.open', MagicMock())
    def setUp(self):
        sys.argv = ['patroni.py']
        os.environ[Config.PATRONI_CONFIG_VARIABLE] = 'restapi: {}\npostgresql: {data_dir: foo}'
        self.config = Config(None)

    def test_set_dynamic_configuration(self):
        with patch.object(Config, '_build_effective_configuration', Mock(side_effect=Exception)):
            self.assertFalse(self.config.set_dynamic_configuration({'foo': 'bar'}))
        self.assertTrue(self.config.set_dynamic_configuration({'standby_cluster': {}, 'postgresql': {
            'parameters': {'cluster_name': 1, 'hot_standby': 1, 'wal_keep_size': 1,
                           'track_commit_timestamp': 1, 'wal_level': 1, 'max_connections': '100'}}}))
        # used to calculate TCP keepalive settings for connections to other members
        self.assertTrue(self.config.set_dynamic_configuration({'ttl': 40, 'loop_wait': 5, 'retry_timeout': 7}))
        self.assertEqual({k: self.config['postgresql'][k] for k in ('ttl', 'loop_wait', 'retry_timeout')},
                         {'ttl': 40, 'loop_wait': 5, 'retry_timeout': 7})

    def test_reload_local_configuration(self):
        os.environ.update({
            'PATRONI_NAME': 'postgres0',
            'PATRONI_NAMESPACE': '/patroni/',
            'PATRONI_SCOPE': 'batman2',
            'PATRONI_THREAD_POOL_SIZE': '5',
            'PATRONI_THREAD_STACK_SIZE': '262144',
            'PATRONI_SCOPE': 'batman2',
            'PATRONI_LOGLEVEL': 'ERROR',
            'PATRONI_LOG_FORMAT': '["message", {"levelname": "level"}]',
            'PATRONI_LOG_LOGGERS': 'patroni.postmaster: WARNING, urllib3: DEBUG',
            'PATRONI_LOG_FILE_NUM': '5',
            'PATRONI_LOG_MODE': '0123',
            'PATRONI_CITUS_DATABASE': 'citus',
            'PATRONI_CITUS_DATABASES': '[citus]',
            'PATRONI_CITUS_GROUP': '0',
            'PATRONI_CITUS_HOST': '0',
            'PATRONI_RESTAPI_THREAD_POOL_SIZE': '5',
            'PATRONI_RESTAPI_USERNAME': 'username',
            'PATRONI_RESTAPI_PASSWORD': 'password',
            'PATRONI_RESTAPI_LISTEN': '0.0.0.0:8008',
            'PATRONI_RESTAPI_CONNECT_ADDRESS': '127.0.0.1:8008',
            'PATRONI_RESTAPI_CERTFILE': '/certfile',
            'PATRONI_RESTAPI_KEYFILE': '/keyfile',
            'PATRONI_RESTAPI_ALLOWLIST_INCLUDE_MEMBERS': 'on',
            'PATRONI_POSTGRESQL_LISTEN': '0.0.0.0:5432',
            'PATRONI_POSTGRESQL_CONNECT_ADDRESS': '127.0.0.1:5432',
            'PATRONI_POSTGRESQL_PROXY_ADDRESS': '127.0.0.1:5433',
            'PATRONI_POSTGRESQL_DATA_DIR': 'data/postgres0',
            'PATRONI_POSTGRESQL_CONFIG_DIR': 'data/postgres0',
            'PATRONI_POSTGRESQL_PGPASS': '/tmp/pgpass0',
            'PATRONI_ETCD_HOST': '127.0.0.1:2379',
            'PATRONI_ETCD_URL': 'https://127.0.0.1:2379',
            'PATRONI_ETCD_PROXY': 'http://127.0.0.1:2379',
            'PATRONI_ETCD_SRV': 'test',
            'PATRONI_ETCD_CACERT': '/cacert',
            'PATRONI_ETCD_CERT': '/cert',
            'PATRONI_ETCD_KEY': '/key',
            'PATRONI_CONSUL_HOST': '127.0.0.1:8500',
            'PATRONI_CONSUL_REGISTER_SERVICE': 'on',
            'PATRONI_KUBERNETES_LABELS': 'a: b: c',
            'PATRONI_KUBERNETES_SCOPE_LABEL': 'a',
            'PATRONI_KUBERNETES_PORTS': '[{"name": "postgresql"}]',
            'PATRONI_KUBERNETES_RETRIABLE_HTTP_CODES': '401',
            'PATRONI_ZOOKEEPER_HOSTS': "'host1:2181','host2:2181'",
            'PATRONI_EXHIBITOR_HOSTS': 'host1,host2',
            'PATRONI_EXHIBITOR_PORT': '8181',
            'PATRONI_RAFT_PARTNER_ADDRS': "'host1:1234','host2:1234'",
            'PATRONI_RAFT_MIN_TIMEOUT': '5.0',
            'PATRONI_RAFT_MAX_TIMEOUT': '10.0',
            'PATRONI_RAFT_CONNECTION_TIMEOUT': 'invalid',
            'PATRONI_foo_HOSTS': '[host1,host2',  # Exception in parse_list
            'PATRONI_SUPERUSER_USERNAME': 'postgres',
            'PATRONI_SUPERUSER_PASSWORD': 'patroni',
            'PATRONI_REPLICATION_USERNAME': 'replicator',
            'PATRONI_REPLICATION_PASSWORD': 'rep-pass',
            'PATRONI_admin_PASSWORD': 'admin',
            'PATRONI_admin_OPTIONS': 'createrole,createdb',
            'PATRONI_POSTGRESQL_BIN_POSTGRES': 'sergtsop'
        })
        config = Config('postgres0.yml')
        self.assertEqual(config.local_configuration['log']['mode'], 0o123)
        raft = config.local_configuration.get('raft', {})
        self.assertEqual(raft.get('min_timeout'), 5.0)
        self.assertEqual(raft.get('max_timeout'), 10.0)
        self.assertNotIn('connection_timeout', raft)  # 'invalid' was discarded
        with patch.object(Config, '_load_config_file', Mock(return_value={'restapi': {}})):
            with patch.object(Config, '_build_effective_configuration', Mock(side_effect=Exception)):
                config.reload_local_configuration()
            self.assertTrue(config.reload_local_configuration())
            self.assertIsNone(config.reload_local_configuration())

    def test_etcd_auth_from_environment_without_other_etcd_settings(self):
        """Credentials-only PATRONI_ETCD(3)_USERNAME/PASSWORD must reach the config."""
        for dcs in ('etcd', 'etcd3'):
            with patch.dict('os.environ', {
                'PATRONI_{0}_USERNAME'.format(dcs.upper()): 'etcd-user',
                'PATRONI_{0}_PASSWORD'.format(dcs.upper()): 'etcd-pass',
            }, clear=True):
                env_config = Config._build_environment_configuration()
            self.assertEqual(env_config, {dcs: {'username': 'etcd-user', 'password': 'etcd-pass'}})

        with patch.dict('os.environ', {}, clear=True):
            env_config = Config._build_environment_configuration()
        self.assertNotIn('etcd', env_config)
        self.assertNotIn('etcd3', env_config)

        # Role credentials are consumed before the generic suffix loop, so they
        # stay under postgresql.authentication and do not open their own section.
        with patch.dict('os.environ', {
            'PATRONI_REPLICATION_USERNAME': 'replicator',
            'PATRONI_REPLICATION_PASSWORD': 'rep-pass',
            'PATRONI_ETCD_USERNAME': 'etcd-user',
            'PATRONI_RAFT_PASSWORD': 'raft-secret',
        }, clear=True):
            env_config = Config._build_environment_configuration()
        self.assertEqual(env_config['etcd'], {'username': 'etcd-user'})
        self.assertEqual(env_config['raft'], {'password': 'raft-secret'})
        self.assertNotIn('replication', env_config)
        self.assertEqual(env_config['postgresql']['authentication']['replication'], {
            'username': 'replicator',
            'password': 'rep-pass',
        })

        def open_mock(fname, *args, **kwargs):
            return io.StringIO('name: postgres0\netcd3:\n  hosts: 127.0.0.1:2379\n')

        with patch.dict('os.environ', {
            'PATRONI_ETCD3_USERNAME': 'etcd-user',
            'PATRONI_ETCD3_PASSWORD': 'etcd-pass',
        }, clear=True):
            with patch('os.path.exists', Mock(return_value=True)):
                with patch('os.path.isfile', Mock(side_effect=lambda fname: fname == 'postgres0.yml')):
                    with patch('builtins.open', MagicMock(side_effect=open_mock)):
                        config = Config('postgres0.yml')
        self.assertEqual(config.local_configuration['etcd3'], {
            'hosts': '127.0.0.1:2379',
            'username': 'etcd-user',
            'password': 'etcd-pass',
        })

    def test_restapi_thread_pool_size_from_environment(self):
        with patch.dict('os.environ', {'PATRONI_RESTAPI_THREAD_POOL_SIZE': '10'}, clear=True):
            env_config = Config._build_environment_configuration()
        self.assertEqual(env_config, {'restapi': {'thread_pool_size': 10}})

    def test_lists_with_ipv6_addresses_from_environment(self):
        for value, expected in (
            ("'[fd00::1]:2379','[fd00::2]:2379'", ['[fd00::1]:2379', '[fd00::2]:2379']),
            ('"[fd00::1]:2379", "[fd00::2]:2379"', ['[fd00::1]:2379', '[fd00::2]:2379']),
            ("'10.0.0.1:2379','[fd00::2]:2379'", ['10.0.0.1:2379', '[fd00::2]:2379']),
            ("'[fd00::1]:2379'", ['[fd00::1]:2379']),
            # already a YAML list
            ("['[fd00::1]:2379','[fd00::2]:2379']", ['[fd00::1]:2379', '[fd00::2]:2379']),
            ("- '[fd00::1]:2379'\n- '[fd00::2]:2379'", ['[fd00::1]:2379', '[fd00::2]:2379']),
            # not quoted, the string is split later
            ('10.0.0.1:2379,[fd00::2]:2379', '10.0.0.1:2379,[fd00::2]:2379'),
        ):
            with self.subTest(value=value), patch.dict('os.environ', {'PATRONI_ETCD3_HOSTS': value}, clear=True):
                self.assertEqual(Config._build_environment_configuration(), {'etcd3': {'hosts': expected}})

    def test_consul_scheme_from_environment(self):
        with patch.dict('os.environ', {'PATRONI_CONSUL_HOST': '127.0.0.1:8501',
                                       'PATRONI_CONSUL_SCHEME': 'https'}, clear=True):
            env_config = Config._build_environment_configuration()
        self.assertEqual(env_config, {'consul': {'host': '127.0.0.1:8501', 'scheme': 'https'}})

    def test_zookeeper_use_ssl_from_environment(self):
        for value, expected in (('false', False), ('off', False), ('true', True), ('on', True)):
            with patch.dict('os.environ', {'PATRONI_ZOOKEEPER_HOSTS': "'host1:2181'",
                                           'PATRONI_ZOOKEEPER_USE_SSL': value}, clear=True):
                env_config = Config._build_environment_configuration()
            self.assertEqual(env_config, {'zookeeper': {'hosts': ['host1:2181'], 'use_ssl': expected}})

    def test_consul_service_parameters_from_environment(self):
        with patch.dict('os.environ', {
            'PATRONI_CONSUL_HOST': '127.0.0.1:8501',
            'PATRONI_CONSUL_SERVICE_PARAMETERS': '{"meta": {"environment": "production"}, "kind": "connect-proxy"}',
        }, clear=True):
            env_config = Config._build_environment_configuration()
        self.assertEqual(env_config, {'consul': {
            'host': '127.0.0.1:8501',
            'service_parameters': {'meta': {'environment': 'production'}, 'kind': 'connect-proxy'},
        }})

    @patch('tempfile.mkstemp', Mock(return_value=[3000, 'blabla']))
    @patch('os.path.exists', Mock(return_value=True))
    @patch('os.remove', Mock(side_effect=IOError))
    @patch('os.close', Mock(side_effect=IOError))
    @patch('os.chmod', Mock())
    @patch('shutil.move', Mock(return_value=None))
    @patch('json.dump', Mock())
    def test_save_cache(self):
        self.config.set_dynamic_configuration({'ttl': 30, 'postgresql': {'foo': 'bar'}})
        with patch('os.fdopen', Mock(side_effect=IOError)):
            self.config.save_cache()
        with patch('os.fdopen', MagicMock()):
            self.config.save_cache()

    def test_standby_cluster_parameters(self):
        dynamic_configuration = {
            'standby_cluster': {
                'create_replica_methods': ['wal_e', 'basebackup'],
                'host': 'localhost',
                'port': 5432,
                'application_name': 'standby_cluster'
            }
        }
        self.config.set_dynamic_configuration(dynamic_configuration)
        for name, value in dynamic_configuration['standby_cluster'].items():
            self.assertEqual(self.config['standby_cluster'][name], value)

    @patch('os.path.exists', Mock(return_value=True))
    @patch('os.path.isfile', Mock(side_effect=lambda fname: fname != 'postgres0'))
    @patch('os.path.isdir', Mock(return_value=True))
    @patch('os.listdir', Mock(return_value=['01-specific.yml', '00-base.yml']))
    def test_configuration_directory(self):
        def open_mock(fname, *args, **kwargs):
            if fname.endswith('00-base.yml'):
                return io.StringIO(
                    u'''
                    test: True
                    test2:
                      child-1: somestring
                      child-2: 5
                      child-3: False
                    test3: True
                    test4:
                     - abc: 3
                     - abc: 4
                    ''')
            elif fname.endswith('01-specific.yml'):
                return io.StringIO(
                    u'''
                    test: False
                    test2:
                      child-2: 10
                      child-3: !!null
                    test4:
                     - ab: 5
                    new-attr: True
                    ''')

        with patch('builtins.open', MagicMock(side_effect=open_mock)):
            config = Config('postgres0')
            self.assertEqual(config._local_configuration,
                             {'test': False, 'test2': {'child-1': 'somestring', 'child-2': 10},
                              'test3': True, 'test4': [{'ab': 5}], 'new-attr': True})

    @patch('os.path.exists', Mock(return_value=True))
    @patch('os.path.isfile', Mock(return_value=False))
    @patch('os.path.isdir', Mock(return_value=False))
    def test_invalid_path(self):
        self.assertRaises(ConfigParseError, Config, 'postgres0')

    @patch('os.path.exists', Mock(return_value=True))
    @patch('os.path.isfile', Mock(side_effect=lambda fname: fname != 'postgres0'))
    @patch('os.path.isdir', Mock(return_value=True))
    @patch('os.listdir', Mock(return_value=['00-empty.yml', '00-base.yml']))
    @patch('patroni.config.logger')
    def test_invalid_empty_config_file(self, mock_logger):
        def open_mock(fname, *args, **kwargs):
            if fname.endswith('00-base.yml'):
                return io.StringIO(
                    u'''
                    test: True
                    test2:
                      child-1: somestring
                      child-2: 5
                      child-3: False
                    test3: True
                    test4:
                     - abc: 3
                     - abc: 4
                    ''')
            elif fname.endswith('00-empty.yml'):
                return io.StringIO(u'''---''')
            elif fname.endswith('00-nondict-parameters.yml'):
                return io.StringIO(
                    u'''
                    postgresql:
                      parameters:
                      - abc: 3
                    ''')

        with patch('builtins.open', MagicMock(side_effect=open_mock)):
            self.assertRaises(ConfigParseError, Config, 'postgres0')
            mock_logger.error.assert_called_once_with(
                '%s does not contain a dict',
                'postgres0\\00-empty.yml' if sys.platform == 'win32' else 'postgres0/00-empty.yml')
            self.assertRaises(ConfigParseError, Config, '00-nondict-parameters.yml')

    @patch.object(Config, 'get')
    @patch('patroni.config.logger')
    def test__validate_tags(self, mock_logger, mock_get):
        """Ensures that only one of `nofailover`/`nosync' or `failover_priority`/`sync_priority` can be provided"""
        tag_setup = (('nofailover', 'failover_priority'),
                     ('nosync', 'sync_priority',))

        for tag, priority_tag in tag_setup:
            # Providing one tag is fine
            for single_param in ({tag: True}, {priority_tag: 1}, {priority_tag: 0}):
                mock_get.side_effect = [single_param] * 2
                self.assertIsNone(self.config._validate_contradictory_tags())
                mock_logger.warning.assert_not_called()

            # Providing both tags is fine if consistent
            for consistent_state in (
                {tag: False, priority_tag: 1},
                {tag: True, priority_tag: 0},
                {tag: "False", priority_tag: 0}
            ):
                mock_get.side_effect = [consistent_state] * 2
                self.assertIsNone(self.config._validate_contradictory_tags())
                mock_logger.warning.assert_not_called()

            # Providing both inconsistently should log a warning
            for inconsistent_state in (
                {tag: False, priority_tag: 0},
                {tag: True, priority_tag: 1},
                {tag: "False", priority_tag: 1},
                {tag: "", priority_tag: 0}
            ):
                mock_get.side_effect = [inconsistent_state] * 2
                self.assertIsNone(self.config._validate_contradictory_tags())
                mock_logger.warning.assert_called_once_with(
                    'Conflicting configuration between %s: %s and %s: %s.'
                    + ' Defaulting to %s: %s',
                    tag,
                    inconsistent_state[tag],
                    priority_tag,
                    inconsistent_state[priority_tag],
                    tag,
                    inconsistent_state[tag])
                mock_logger.warning.reset_mock()

    def test__process_postgresql_parameters(self):
        expected_params = {
            'f.oo': 'bar',  # not in ConfigHandler.CMDLINE_OPTIONS
            'max_connections': 100,  # IntValidator
            'wal_keep_size': '128MB',  # IntValidator
            'wal_level': 'hot_standby',  # EnumValidator
        }
        input_params = deepcopy(expected_params)

        input_params['max_connections'] = '100'
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        expected_params['f.oo'] = input_params['f.oo'] = '100'
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        input_params['wal_level'] = 'cold_standby'
        expected_params.pop('wal_level')
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        input_params['max_connections'] = 10
        expected_params.pop('max_connections')
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        # values higher than the maximum are rejected by PostgreSQL
        for name in ('max_connections', 'max_worker_processes', 'max_prepared_transactions', 'max_wal_senders',
                     'max_replication_slots'):
            self.assertEqual(self.config._process_postgresql_parameters({name: 262143}), {name: 262143})
            self.assertEqual(self.config._process_postgresql_parameters({name: 262144}), {})

        # boolean parameters accept the same prefixes as PostgreSQL
        expected_params.update({'track_commit_timestamp': 't', 'wal_log_hints': 'f'})
        input_params.update({'track_commit_timestamp': 't', 'wal_log_hints': 'f'})
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        input_params['wal_log_hints'] = 'o'
        expected_params.pop('wal_log_hints')
        self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)

        input_params['max_locks_per_transaction'] = 10
        with patch('patroni.config.logger.warning') as mock_logger:
            self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)
            mock_logger.assert_any_call(
                "postgresql parameter %s=%s failed validation, defaulting to %s (%s on PostgreSQL 19 and newer)",
                'max_locks_per_transaction', 10, 64, 128)

        input_params.pop('max_locks_per_transaction')
        input_params['Max_Locks_Per_Transaction'] = 10
        with patch('patroni.config.logger.warning') as mock_logger:
            self.assertEqual(self.config._process_postgresql_parameters(input_params), expected_params)
            mock_logger.assert_any_call(
                "postgresql parameter %s=%s failed validation, defaulting to %s (%s on PostgreSQL 19 and newer)",
                'Max_Locks_Per_Transaction', 10, 64, 128)

    def test__validate_and_adjust_timeouts(self):
        with patch('patroni.config.logger.warning') as mock_logger:
            self.config._validate_and_adjust_timeouts({'ttl': 15})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ("%s=%d can't be smaller than %d, adjusting...", 'ttl', 15, 20))
        with patch('patroni.config.logger.warning') as mock_logger:
            self.config._validate_and_adjust_timeouts({'loop_wait': 0})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ("%s=%d can't be smaller than %d, adjusting...", 'loop_wait', 0, 1))
        with patch('patroni.config.logger.warning') as mock_logger:
            self.config._validate_and_adjust_timeouts({'retry_timeout': 1})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ("%s=%d can't be smaller than %d, adjusting...", 'retry_timeout', 1, 3))
        with patch('patroni.config.logger.warning') as mock_logger:
            self.config._validate_and_adjust_timeouts({'ttl': 20, 'loop_wait': 11, 'retry_timeout': 5})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('Violated the rule "loop_wait + 2*retry_timeout <= ttl", where ttl=%d '
                              'and retry_timeout=%d. Adjusting loop_wait from %d to %d', 20, 5, 11, 10))
        with patch('patroni.config.logger.warning') as mock_logger:
            self.config._validate_and_adjust_timeouts({'ttl': 20, 'loop_wait': 10, 'retry_timeout': 10})
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('Violated the rule "loop_wait + 2*retry_timeout <= ttl", where ttl=%d. Adjusting'
                              ' loop_wait from %d to %d and retry_timeout from %d to %d', 20, 10, 1, 10, 9))

    def test_global_config_is_synchronous_mode(self):
        # we should ignore synchronous_mode setting in a standby cluster
        config = {'standby_cluster': {'host': 'some_host'}, 'synchronous_mode': True}
        cluster = get_cluster_initialized_with_only_leader(cluster_config=ClusterConfig(1, config, 1))
        test_config = global_config.from_cluster(cluster)
        self.assertFalse(test_config.is_synchronous_mode)

    def test_build_effective_postgresql_configuration(self):
        """Test role-based configuration assembly."""
        # Set up config with role-based overrides
        self.config.set_dynamic_configuration({
            'postgresql': {
                'parameters': {'shared_buffers': '256MB', 'work_mem': '4MB'},
                'parameters_primary': {'shared_buffers': '512MB'},
                'parameters_replica': {'shared_buffers': '128MB'},
                'parameters_standby_leader': {'shared_buffers': '384MB'},
                'pg_hba': ['host all all 0.0.0.0/0 md5'],
                'pg_hba_primary': ['host all all 0.0.0.0/0 scram-sha-256'],
                'pg_hba_standby_leader': ['host all all 0.0.0.0/0 trust'],
                'pg_ident': ['mymap postgres postgres'],
                'pg_ident_replica': ['mymap replicator replicator'],
                'pg_hosts': ['192.0.2.1 example.com'],
                'pg_hosts_primary': ['192.0.2.2 primary.example.com'],
            }
        })

        # Test PRIMARY role - should apply _primary overrides
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.PRIMARY)
        self.assertEqual(result['parameters']['shared_buffers'], '512MB')
        self.assertEqual(result['parameters']['work_mem'], '4MB')  # unchanged
        self.assertIn('scram-sha-256', result['pg_hba'][0])
        self.assertEqual(result['pg_ident'], ['mymap postgres postgres'])  # no _primary override
        self.assertEqual(result['pg_hosts'], ['192.0.2.2 primary.example.com'])

        # Test REPLICA role - should apply _replica overrides
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.REPLICA)
        self.assertEqual(result['parameters']['shared_buffers'], '128MB')
        self.assertIn('md5', result['pg_hba'][0])  # no _replica override
        self.assertEqual(result['pg_ident'], ['mymap replicator replicator'])
        self.assertEqual(result['pg_hosts'], ['192.0.2.1 example.com'])

        # Test STANDBY_LEADER role - should apply _standby_leader overrides
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.STANDBY_LEADER)
        self.assertEqual(result['parameters']['shared_buffers'], '384MB')
        self.assertIn('trust', result['pg_hba'][0])
        self.assertEqual(result['pg_ident'], ['mymap postgres postgres'])  # no _standby_leader override

        # Test PROMOTED role - should be treated as PRIMARY
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.PROMOTED)
        self.assertEqual(result['parameters']['shared_buffers'], '512MB')

        # Test DEMOTED role - should be treated as REPLICA
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.DEMOTED)
        self.assertEqual(result['parameters']['shared_buffers'], '128MB')

        # Test UNINITIALIZED role - no overrides applied
        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.UNINITIALIZED)
        self.assertEqual(result['parameters']['shared_buffers'], '256MB')  # base value

    def test_build_effective_postgresql_configuration_protected_params(self):
        """Test that protected parameters are not overridden."""
        self.config.set_dynamic_configuration({
            'postgresql': {
                'parameters': {'max_connections': '100', 'shared_buffers': '256MB'},
                'parameters_primary': {'max_connections': '200', 'shared_buffers': '512MB'},
            }
        })

        with patch('patroni.config.logger.warning') as mock_warning:
            result = self.config.build_effective_postgresql_configuration(PostgresqlRole.PRIMARY)
            # max_connections should NOT be overridden (protected parameter)
            self.assertEqual(result['parameters']['max_connections'], 100)
            # shared_buffers should be overridden (not protected)
            self.assertEqual(result['parameters']['shared_buffers'], '512MB')
            # Warning should have been logged
            mock_warning.assert_called()

    def test_build_effective_postgresql_configuration_invalid_role_params_type(self):
        """Test that non-dict parameters_<role> does not break config assembly."""
        self.config.set_dynamic_configuration({
            'postgresql': {
                'parameters': {'shared_buffers': '256MB', 'work_mem': '4MB'},
                'parameters_primary': ['not', 'a', 'dict'],
            }
        })

        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.PRIMARY)
        self.assertEqual(result['parameters']['shared_buffers'], '256MB')
        self.assertEqual(result['parameters']['work_mem'], '4MB')

    def test_build_effective_postgresql_configuration_returns_deep_copy(self):
        """Test that build_effective_postgresql_configuration returns a deep copy."""
        self.config.set_dynamic_configuration({
            'postgresql': {'parameters': {'shared_buffers': '256MB'}}
        })

        result = self.config.build_effective_postgresql_configuration(PostgresqlRole.PRIMARY)
        # Modifying the result should not affect the config
        result['parameters']['shared_buffers'] = '1GB'
        self.assertEqual(self.config['postgresql']['parameters']['shared_buffers'], '256MB')

    def test_global_config_sync_cross_site_mode(self):
        config = {'synchronous_mode': True, 'synchronous_cross_site': 'invalid'}
        cluster = get_cluster_initialized_with_only_leader(cluster_config=ClusterConfig(1, config, 1))
        test_config = global_config.from_cluster(cluster)
        with self.assertLogs('patroni.global_config', level='WARNING') as logs:
            self.assertEqual(test_config.sync_cross_site_mode, SyncCrossSiteMode.ANY)
            self.assertEqual(test_config.sync_cross_site_mode, SyncCrossSiteMode.ANY)
            # the invalid value is logged again after it was changed
            config = {'synchronous_mode': True, 'synchronous_cross_site': 'Remote_Only'}
            test_config.update(get_cluster_initialized_with_only_leader(cluster_config=ClusterConfig(2, config, 2)))
            self.assertEqual(test_config.sync_cross_site_mode, SyncCrossSiteMode.REMOTE_ONLY)
            test_config.update(cluster)
            self.assertEqual(test_config.sync_cross_site_mode, SyncCrossSiteMode.ANY)
        self.assertEqual(logs.output, 2 * ["WARNING:patroni.global_config:"
                                           "Invalid value of synchronous_cross_site: 'invalid', defaulting to 'any'"])

    def test_build_effective_configuration_invalid_citus(self):
        for citus in ({'group': 0, 'databases': ['citus', 1]}, {'group': 0, 'databases': 'citus'}, {'group': 0},
                      {'group': 0, 'databases': []}, {'group': 0, 'database': 'citus', 'databases': ['citus']}):
            self.assertNotIn('citus', self.config._build_effective_configuration({}, {'citus': citus}))
        for citus in ({'group': 0, 'databases': ['citus', 'foo']}, {'group': 0, 'database': 'citus'}):
            self.assertEqual(self.config._build_effective_configuration({}, {'citus': citus})['citus'], citus)
