import copy
import errno
import os
import socket
import tempfile
import unittest

from io import StringIO
from unittest.mock import Mock, mock_open, patch

from patroni.dcs import dcs_modules
from patroni.exceptions import ConfigParseError
from patroni.postgresql.mpp.citus import Citus
from patroni.postgresql.sync import SYNC_STRICT_PLACEHOLDER
from patroni.validator import Directory, Or, populate_validate_params, schema, Schema, validate_host_port, WithSection

available_dcs = [m.split(".")[-1] for m in dcs_modules()]
config = {
    "name": "string",
    "scope": "string",
    "log": {
        "type": "plain",
        "level": "DEBUG",
        "traceback_level": "DEBUG",
        "format": "%(asctime)s %(levelname)s: %(message)s",
        "dateformat": "%Y-%m-%d %H:%M:%S",
        "max_queue_size": 100,
        "dir": "/tmp",
        "file_num": 10,
        "file_size": 1000000,
        "loggers": {
            "patroni.postmaster": "WARNING",
            "urllib3": "DEBUG"
        }
    },
    "restapi": {
        "listen": "127.0.0.2:800",
        "connect_address": "127.0.0.2:800",
        "verify_client": 'none'
    },
    "bootstrap": {
        "dcs": {
            "ttl": 1000,
            "loop_wait": 1000,
            "retry_timeout": 1000,
            "maximum_lag_on_failover": 1000
        },
        "initdb": ["string", {"key": "value"}]
    },
    "consul": {
        "host": "127.0.0.1:5000"
    },
    "etcd": {
        "hosts": "127.0.0.1:2379,127.0.0.1:2380"
    },
    "etcd3": {
        "url": "https://127.0.0.1:2379"
    },
    "exhibitor": {
        "hosts": ["string"],
        "port": 4000,
        "pool_interval": 1000
    },
    "raft": {
        "self_addr": "127.0.0.1:2222",
        "bind_addr": "0.0.0.0:2222",
        "partner_addrs": ["127.0.0.1:2223", "127.0.0.1:2224"],
        "data_dir": "/",
        "password": "12345"
    },
    "zookeeper": {
        "hosts": "127.0.0.1:3379,127.0.0.1:3380"
    },
    "kubernetes": {
        "namespace": "string",
        "labels": {},
        'bootstrap_labels': {'foo': 'bar'},
        "scope_label": "string",
        "role_label": "string",
        "use_endpoints": False,
        "pod_ip": "127.0.0.1",
        "ports": [{"name": "string", "port": 1000}],
        "retriable_http_codes": [401],
    },
    "postgresql": {
        "listen": "127.0.0.2,::1:543",
        "connect_address": "127.0.0.2:543",
        "proxy_address": "127.0.0.2:5433",
        "authentication": {
            "replication": {"username": "user"},
            "superuser": {"username": "user"},
            "rewind": {"username": "user"},
        },
        "data_dir": os.path.join(tempfile.gettempdir(), "data_dir"),
        "bin_dir": os.path.join(tempfile.gettempdir(), "bin_dir"),
        "parameters": {
            "unix_socket_directories": "."
        },
        "pg_hba": [u"string"],
        "pg_ident": ["string"],
        "pg_hosts": ["string"],
        "pg_ctl_timeout": 1000,
        "use_pg_rewind": False
    },
    "watchdog": {
        "mode": "off",
        "device": "string"
    },
    "tags": {
        "nofailover": False,
        "clonefrom": False,
        "noloadbalance": False,
        "nosync": False,
        "nostream": False
    }
}

config_2 = {
    "some_dir": "very_interesting_dir"
}

schema2 = Schema({
    "some_dir": Directory(contains=["very_interesting_subdir", "another_interesting_subdir"])
})

required_binaries = ["pg_ctl", "initdb", "pg_controldata", "pg_basebackup", "postgres", "pg_isready"]

directories = []
files = []
binaries = []


def isfile_side_effect(arg):
    return arg in files


def which_side_effect(arg, path=None):
    binary = arg if path is None else os.path.join(path, arg)
    return arg if binary in binaries else None


def isdir_side_effect(arg):
    return arg in directories


def exists_side_effect(arg):
    return isfile_side_effect(arg) or isdir_side_effect(arg)


def connect_side_effect(host_port):
    _, port = host_port
    if port < 1000:
        return 1
    elif port < 10000:
        return 0
    else:
        raise socket.gaierror()


def mock_getaddrinfo(host, port, *args):
    if port is None or port == "":
        port = 0
    port = int(port)
    if port not in range(0, 65536):
        raise socket.gaierror()

    if host == "127.0.0.1" or host == "" or host is None:
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('127.0.0.1', port))]
    elif host == "127.0.0.2":
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('127.0.0.2', port))]
    elif host == "::1":
        return [(socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('::1', port, 0, 0))]
    else:
        raise socket.gaierror()


def parse_output(output):
    result = []
    for s in output.split("\n"):
        x = s.split(" ")[0]
        if x and x not in result:
            result.append(x)
    result.sort()
    return result


@patch('socket.socket.connect_ex', Mock(side_effect=connect_side_effect))
@patch('socket.getaddrinfo', Mock(side_effect=mock_getaddrinfo))
@patch('os.path.exists', Mock(side_effect=exists_side_effect))
@patch('os.path.isdir', Mock(side_effect=isdir_side_effect))
@patch('os.path.isfile', Mock(side_effect=isfile_side_effect))
@patch('shutil.which', Mock(side_effect=which_side_effect))
@patch('sys.stderr', new_callable=StringIO)
@patch('sys.stdout', new_callable=StringIO)
class TestValidator(unittest.TestCase):

    def setUp(self):
        del files[:]
        del directories[:]
        del binaries[:]

    def test_empty_config(self, mock_out, mock_err):
        errors = schema({})
        output = "\n".join(errors)
        expected = list(sorted(['name', 'postgresql', 'restapi', 'scope'] + available_dcs))
        self.assertEqual(expected, parse_output(output))

    def test_complete_config(self, mock_out, mock_err):
        errors = schema(config)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_nested_or_results(self, mock_out, mock_err):
        results = list(Schema(Or(str, dict)).validate('progress'))
        self.assertEqual([result.status for result in results], [True])

        validator = Schema(Or([Or(str, dict)], dict))
        self.assertEqual(validator(['progress', {'checkpoint': 'fast'}]), [])
        self.assertTrue(validator(['progress', 42]))
        self.assertTrue(Schema(Or([int], dict))([1, 'invalid']))
        self.assertTrue(Schema(Or(Directory(), str))(42))

    def test_basebackup_options(self, mock_out, mock_err):
        for section in ('postgresql', 'bootstrap.dcs.postgresql'):
            for options, valid in (({'checkpoint': 'fast'}, True), ({}, True),
                                   (['progress', {'checkpoint': 'fast'}], True),
                                   ([], False), (42, False), ([42], False), (['progress', 42], False)):
                with self.subTest(section=section, options=options):
                    config_copy = copy.deepcopy(config)
                    postgresql = (config_copy['postgresql'] if section == 'postgresql'
                                  else config_copy['bootstrap']['dcs'].setdefault('postgresql', {}))
                    postgresql['basebackup'] = options
                    errors = schema(config_copy)
                    self.assertEqual(valid, not any(error.startswith(section + '.basebackup') for error in errors),
                                     errors)

    def test_bin_dir_is_file(self, mock_out, mock_err):
        files.append(config["postgresql"]["data_dir"])
        files.append(config["postgresql"]["bin_dir"])
        c = copy.deepcopy(config)
        c["restapi"]["connect_address"] = 'False:blabla'
        c["postgresql"]["listen"] = '*:543'
        c["etcd"]["hosts"] = ["127.0.0.1:2379", "1244.0.0.1:2379", "127.0.0.1:invalidport"]
        c["kubernetes"]["pod_ip"] = "127.0.0.1111"
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['etcd.hosts.1', 'etcd.hosts.2', 'kubernetes.pod_ip', 'postgresql.bin_dir',
                          'postgresql.data_dir', 'raft.bind_addr', 'raft.self_addr',
                          'restapi.connect_address'], parse_output(output))

    @patch('socket.inet_pton', Mock(), create=True)
    def test_bin_dir_is_empty(self, mock_out, mock_err):
        directories.append(config["postgresql"]["data_dir"])
        directories.append(config["postgresql"]["bin_dir"])
        files.append(os.path.join(config["postgresql"]["data_dir"], "global", "pg_control"))
        c = copy.deepcopy(config)
        c["restapi"]["connect_address"] = "127.0.0.1:8008"
        c["kubernetes"]["pod_ip"] = "::1"
        c["consul"]["host"] = "127.0.0.1:50000"
        c["etcd"]["host"] = "127.0.0.1:237"
        with patch('patroni.validator.open', mock_open(read_data='9')):
            errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['consul.host', 'etcd.host', 'postgresql.bin_dir', 'postgresql.data_dir',
                          'raft.bind_addr', 'raft.self_addr', 'restapi.connect_address'], parse_output(output))

    def test_bin_dir_is_empty_string_executables_in_path(self, mock_out, mock_err):
        binaries.extend(required_binaries)
        c = copy.deepcopy(config)
        c["postgresql"]["bin_dir"] = ""
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['raft.bind_addr', 'raft.self_addr'], parse_output(output))

    @patch('subprocess.check_output', Mock(return_value=b"postgres (PostgreSQL) 12.1"))
    def test_data_dir_contains_pg_version(self, mock_out, mock_err):
        directories.append(config["postgresql"]["data_dir"])
        directories.append(config["postgresql"]["bin_dir"])
        directories.append(os.path.join(config["postgresql"]["data_dir"], "pg_wal"))
        files.append(os.path.join(config["postgresql"]["data_dir"], "global", "pg_control"))
        files.append(os.path.join(config["postgresql"]["data_dir"], "PG_VERSION"))
        binaries.extend(required_binaries)
        c = copy.deepcopy(config)
        c["postgresql"]["bin_dir"] = ""  # to cover postgres --version call from PATH
        with patch('patroni.validator.open', mock_open(read_data='12')):
            errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['raft.bind_addr', 'raft.self_addr'], parse_output(output))

    @patch('subprocess.check_output', Mock(return_value=b"postgres (PostgreSQL) 12.1"))
    def test_pg_version_mismatch(self, mock_out, mock_err):
        directories.append(config["postgresql"]["data_dir"])
        directories.append(config["postgresql"]["bin_dir"])
        directories.append(os.path.join(config["postgresql"]["data_dir"], "pg_wal"))
        files.append(os.path.join(config["postgresql"]["data_dir"], "global", "pg_control"))
        files.append(os.path.join(config["postgresql"]["data_dir"], "PG_VERSION"))
        binaries.extend([os.path.join(config["postgresql"]["bin_dir"], i) for i in required_binaries])
        c = copy.deepcopy(config)
        c["etcd"]["hosts"] = []
        c["postgresql"]["listen"] = '127.0.0.2,*:543'
        with patch('patroni.validator.open', mock_open(read_data='11')):
            errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['etcd.hosts', 'postgresql.data_dir', 'postgresql.listen',
                          'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    @patch('subprocess.check_output', Mock(return_value=b"postgres (PostgreSQL) 12.1"))
    def test_pg_wal_doesnt_exist(self, mock_out, mock_err):
        binaries.extend([os.path.join(config["postgresql"]["bin_dir"], i) for i in required_binaries])
        directories.append(config["postgresql"]["data_dir"])
        directories.append(config["postgresql"]["bin_dir"])
        files.append(os.path.join(config["postgresql"]["data_dir"], "global", "pg_control"))
        files.append(os.path.join(config["postgresql"]["data_dir"], "PG_VERSION"))
        c = copy.deepcopy(config)
        with patch('patroni.validator.open', mock_open(read_data='11')):
            errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.data_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_data_dir_is_empty_string(self, mock_out, mock_err):
        binaries.extend(required_binaries)
        directories.append(config["postgresql"]["data_dir"])
        directories.append(config["postgresql"]["bin_dir"])
        c = copy.deepcopy(config)
        c["kubernetes"] = False
        c["postgresql"]["pg_hba"] = ""
        c["postgresql"]["data_dir"] = ""
        c["postgresql"]["bin_dir"] = ""
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['kubernetes', 'postgresql.data_dir',
                          'postgresql.pg_hba', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_directory_contains(self, mock_out, mock_err):
        directories.extend([config_2["some_dir"], os.path.join(config_2["some_dir"], "very_interesting_subdir")])
        errors = schema2(config_2)
        output = "\n".join(errors)
        self.assertEqual(['some_dir'], parse_output(output))

    def test_validate_binary_name(self, mock_out, mock_err):
        r = copy.copy(required_binaries)
        r.remove('postgres')
        r.append('fake-postgres')
        binaries.extend(r)
        c = copy.deepcopy(config)
        c["postgresql"]["bin_name"] = {"postgres": "fake-postgres"}
        del c["postgresql"]["bin_dir"]
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_validate_binary_name_missing(self, mock_out, mock_err):
        r = copy.copy(required_binaries)
        r.remove('postgres')
        binaries.extend(r)
        c = copy.deepcopy(config)
        c["postgresql"]["bin_name"] = {"postgres": "fake-postgres"}
        del c["postgresql"]["bin_dir"]
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'postgresql.bin_name.postgres', 'raft.bind_addr', 'raft.self_addr'],
                         parse_output(output))

    def test_validate_binary_name_empty_string(self, mock_out, mock_err):
        r = copy.copy(required_binaries)
        binaries.extend(r)
        c = copy.deepcopy(config)
        c["postgresql"]["bin_name"] = {"postgres": ""}
        del c["postgresql"]["bin_dir"]
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'postgresql.bin_name.postgres', 'raft.bind_addr', 'raft.self_addr'],
                         parse_output(output))

    def test_validate_standby_cluster_port(self, mock_out, mock_err):
        c = copy.deepcopy(config)

        for port in [5432, '5432', '5432,5433']:
            c['bootstrap']['dcs']['standby_cluster'] = {'host': '127.0.0.1', 'port': port}
            errors = schema(c)
            output = "\n".join(errors)
            self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

        for port in ['5432,abc', ['5432'], 65536, '5432,65536']:
            c['bootstrap']['dcs']['standby_cluster'] = {'host': '127.0.0.1', 'port': port}
            errors = schema(c)
            output = "\n".join(errors)
            self.assertEqual(['bootstrap.dcs.standby_cluster.port', 'postgresql.bin_dir',
                              'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_one_of(self, _, __):
        c = copy.deepcopy(config)
        # Providing neither is fine
        del c["tags"]["nofailover"]
        errors = schema(c)
        self.assertNotIn("tags  Multiple of ('nofailover', 'failover_priority') provided", errors)
        # Just nofailover is fine
        c["tags"]["nofailover"] = False
        errors = schema(c)
        self.assertNotIn("tags  Multiple of ('nofailover', 'failover_priority') provided", errors)
        # Just failover_priority is fine
        del c["tags"]["nofailover"]
        c["tags"]["failover_priority"] = 1
        errors = schema(c)
        self.assertNotIn("tags  Multiple of ('nofailover', 'failover_priority') provided", errors)
        # Providing both is not fine
        c["tags"]["nofailover"] = False
        errors = schema(c)
        self.assertIn("tags  Multiple of ('nofailover', 'failover_priority') provided", errors)

    def test_citus_database(self, *args):
        c = copy.deepcopy(config)
        c["citus"] = {"group": 0}
        errors = schema(c)
        self.assertIn("citus.database  is not defined.", errors)
        self.assertIn("citus.databases  is not defined.", errors)
        c["citus"]["databases"] = ["citus", 1]
        errors = schema(c)
        self.assertIn("citus.databases.1 1 is not a string", errors)
        c["citus"]["databases"] = ["citus", "foo"]
        self.assertEqual([e for e in schema(c) if e.startswith("citus")], [])
        c["citus"]["database"] = "citus"
        errors = schema(c)
        self.assertIn("citus  Multiple of ('database', 'databases') provided", errors)
        del c["citus"]["databases"]
        self.assertEqual([e for e in schema(c) if e.startswith("citus")], [])

    def test_citus_validate_config(self, *args):
        # --validate-config and the runtime check of the citus section must agree
        valid = ({"group": 0, "database": "citus"}, {"group": 1, "databases": ["a", "b"]})
        invalid = ("citus", {"database": "citus"}, {"group": "1", "database": "citus"},
                   {"group": -1, "database": "citus"}, {"group": 0}, {"group": 0, "databases": []},
                   {"group": 0, "databases": ["a", 1]}, {"group": 0, "database": "citus", "databases": ["a"]})
        for citus in valid + invalid:
            c = copy.deepcopy(config)
            c["citus"] = copy.deepcopy(citus)
            self.assertEqual(not [e for e in schema(c) if e.startswith("citus")], citus in valid, citus)
            self.assertEqual(Citus.validate_config(citus), citus in valid, citus)

    def test_failover_priority_int(self, *args):
        c = copy.deepcopy(config)
        del c["tags"]["nofailover"]
        c["tags"]["failover_priority"] = 'a string'
        errors = schema(c)
        self.assertIn('tags.failover_priority a string is not an integer', errors)
        c = copy.deepcopy(config)
        del c["tags"]["nofailover"]
        c["tags"]["failover_priority"] = -6
        errors = schema(c)
        self.assertIn('tags.failover_priority -6 didn\'t pass validation: Wrong value', errors)

    def test_thread_stack_size(self, *args):
        c = copy.deepcopy(config)
        c["thread_stack_size"] = 524288
        errors = schema(c)
        self.assertEqual([], [e for e in errors if "thread_stack_size" in e])
        c["thread_stack_size"] = 65535
        errors = schema(c)
        self.assertIn("thread_stack_size 65535 didn't pass validation: Wrong value", errors)

    def test_json_log_format(self, *args):
        c = copy.deepcopy(config)
        c["log"]["type"] = "json"
        c["log"]["format"] = {"levelname": "level"}
        errors = schema(c)
        self.assertIn("log.format {'levelname': 'level'} didn't pass validation: Should be a string or a list", errors)

        c["log"]["format"] = []
        errors = schema(c)
        self.assertIn("log.format [] didn't pass validation: should contain at least one item", errors)

        c["log"]["format"] = [{"levelname": []}]
        errors = schema(c)
        self.assertIn("log.format [{'levelname': []}] didn't pass validation: "
                      "each item should be a string or a dictionary with string values", errors)

        c["log"]["format"] = [[]]
        errors = schema(c)
        self.assertIn("log.format [[]] didn't pass validation: "
                      "each item should be a string or a dictionary with string values", errors)

        c["log"]["format"] = ['foo']
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_consul_host_port(self, mock_out, mock_err):
        # The mocked agent accepts connections on ports 1000-9999 and refuses them on ports below 1000
        def consul_errors(consul):
            c = copy.deepcopy(config)
            c['consul'] = consul
            return [e for e in schema(c) if e.startswith('consul.')]

        # Without a port in host and consul.port the default Consul port 8500 is used
        self.assertEqual(consul_errors({'host': '127.0.0.1'}), [])
        # consul.port is used if host has no port
        self.assertEqual(consul_errors({'host': '127.0.0.1', 'port': 500}),
                         ["consul.host 127.0.0.1 didn't pass validation: 127.0.0.1 (port 500) is not reachable"])
        # consul.port takes precedence over the port in host
        self.assertEqual(consul_errors({'host': '127.0.0.1:500', 'port': 8500}), [])
        self.assertEqual(consul_errors({'host': '127.0.0.1:5000', 'port': 500}),
                         ["consul.host 127.0.0.1:5000 didn't pass validation: "
                          "127.0.0.1:5000 (port 500) is not reachable"])
        # The port in host is used if consul.port is not set
        self.assertEqual(consul_errors({'host': '127.0.0.1:500'}),
                         ["consul.host 127.0.0.1:500 didn't pass validation: 127.0.0.1:500 is not reachable"])
        # An invalid consul.port is reported on its own, host is checked with the port in it
        self.assertEqual(parse_output("\n".join(consul_errors({'host': '127.0.0.1:5000', 'port': 'foo'}))),
                         ['consul.port'])
        self.assertEqual(parse_output("\n".join(consul_errors({'host': '127.0.0.1:invalidport'}))), ['consul.host'])
        self.assertEqual(consul_errors({'host': 8500}), ['consul.host 8500 is not a string'])
        # An out-of-range consul.port is reported under its own option path
        for port in (-1, 0, 65536):
            self.assertEqual(parse_output("\n".join(consul_errors({'host': '127.0.0.1', 'port': port}))),
                             ['consul.port'])
        # consul.host is not probed when consul.url is set, as the client takes the address from the URL
        self.assertEqual(consul_errors({'url': 'http://127.0.0.1:500', 'host': '127.0.0.1:500'}), [])

    def test_consul_service_parameters(self, mock_out, mock_err):
        from patroni.dcs.consul import CONSUL_SERVICE_PARAMETERS as consul_parameters
        from patroni.validator import CONSUL_SERVICE_PARAMETERS as validator_parameters
        self.assertEqual(consul_parameters, validator_parameters)

        def consul_errors(service_parameters):
            c = copy.deepcopy(config)
            c['consul']['service_parameters'] = service_parameters
            return [e for e in schema(c) if e.startswith('consul.')]

        valid = {
            'meta': {'environment': 'production'},
            'weights': {'Passing': 10, 'Warning': 1},
            'tagged_addresses': {'lan': '127.0.0.1'},
            'connect': {'sidecar_service': {}},
            'kind': 'connect-proxy',
            'proxy': {'destination_service_name': 'web'},
            'locality': {'region': 'us-west'},
        }
        self.assertEqual(consul_errors(valid), [])
        self.assertEqual(consul_errors([]),
                         ["consul.service_parameters [] didn't pass validation: must be a mapping"])
        self.assertEqual(consul_errors({'service_id': 'foo'}),
                         ["consul.service_parameters {'service_id': 'foo'} didn't pass validation: "
                          "contains unsupported parameter 'service_id'"])
        self.assertEqual(consul_errors({'kind': 1}),
                         ["consul.service_parameters {'kind': 1} didn't pass validation: 'kind' must be a string"])
        for meta in ({'environment': 1}, {1: 'production'}):
            self.assertEqual(consul_errors({'meta': meta}),
                             ["consul.service_parameters {0} didn't pass validation: "
                              "'meta' keys and values must be strings".format({'meta': meta})])
        self.assertEqual(consul_errors({'weights': {'passing': 10}}),
                         ["consul.service_parameters {'weights': {'passing': 10}} didn't pass validation: "
                          "'weights' keys must be 'Passing' or 'Warning'"])
        for weight in (-1, True):
            self.assertEqual(
                consul_errors({'weights': {'Passing': weight}}),
                ["consul.service_parameters {0} didn't pass validation: "
                 "'weights' values must be non-negative integers".format(
                     {'weights': {'Passing': weight}})])
        self.assertEqual(consul_errors({'connect': []}),
                         ["consul.service_parameters {'connect': []} didn't pass validation: "
                          "'connect' must be a mapping"])

    def test_with_section(self, mock_out, mock_err):
        def validate_equals_other(value, section):
            if value != section['other']:
                raise ConfigParseError('must be equal to other')
            return True

        validator = WithSection(validate_equals_other)
        self.assertFalse(hasattr(validator.bind({}), 'expected_type'))
        self.assertEqual(Schema({'value': validator, 'other': int})({'value': 1, 'other': 1}), [])
        self.assertEqual(Schema({'value': validator, 'other': int})({'value': 1, 'other': 2}),
                         ["value 1 didn't pass validation: must be equal to other"])
        # A WithSection can only be bound to the section when it is a direct value of a dictionary
        with self.assertRaises(ConfigParseError):
            Schema({'value': Or(validator, int)})({'value': 1})

    def test_dcs_ports_range(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c['exhibitor']['port'] = 0
        errors = [e for e in schema(c) if e.startswith('exhibitor.')]
        self.assertEqual(parse_output("\n".join(errors)), ['exhibitor.port'])

        c = copy.deepcopy(config)
        c['kubernetes']['ports'] = [{'name': 'x', 'port': 0}]
        errors = [e for e in schema(c) if e.startswith('kubernetes.')]
        self.assertEqual(parse_output("\n".join(errors)), ['kubernetes.ports.0.port'])

    def test_host_port_explicit_zero(self, mock_out, mock_err):
        # Only port 1 accepts connections, so replacing a written port 0 with port 1 becomes visible
        connect_ex = Mock(side_effect=lambda host_port: 0 if host_port[1] == 1 else 1)
        populate_validate_params(ignore_listen_port=False)
        c = copy.deepcopy(config)
        c['restapi']['listen'] = '127.0.0.1:0'

        with patch('socket.socket.connect_ex', connect_ex):
            self.assertEqual([e for e in schema(c) if e.startswith('restapi.listen')], [])
            with self.assertRaises(ConfigParseError) as e:
                validate_host_port('127.0.0.1:0')
            self.assertIn('127.0.0.1:0 is not reachable', str(e.exception))

            # A host without a port is still checked on port 1
            c['restapi']['listen'] = '127.0.0.1'
            self.assertEqual([e for e in schema(c) if e.startswith('restapi.listen')],
                             ["restapi.listen 127.0.0.1 didn't pass validation: Port 1 is already in use."])

    @staticmethod
    def _wildcard_getaddrinfo(host, port, *args):
        if host is None:
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('0.0.0.0', port)),
                    (socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('::', port, 0, 0))]
        family = socket.AF_INET6 if ':' in host else socket.AF_INET
        return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', (host, port))]

    @staticmethod
    def _socket_without(*families, err=errno.EAFNOSUPPORT):
        real_socket = socket.socket

        def side_effect(family, *args):
            if family in families:
                raise OSError(err, os.strerror(err))
            return real_socket(family, *args)
        return side_effect

    def test_listen_wildcard_unsupported_address_family(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c['postgresql']['listen'] = '*:543'
        with patch('socket.getaddrinfo', Mock(side_effect=self._wildcard_getaddrinfo)):
            # IPv6 is disabled in the kernel: "*" is still valid, since 0.0.0.0 is usable
            with patch('socket.socket', Mock(side_effect=self._socket_without(socket.AF_INET6))):
                self.assertNotIn('postgresql.listen', parse_output("\n".join(schema(c))))

            # No address family is usable
            with patch('socket.socket', Mock(side_effect=self._socket_without(socket.AF_INET, socket.AF_INET6))):
                output = "\n".join(schema(c))
                self.assertIn('postgresql.listen', parse_output(output))
                self.assertIn('address families of 0.0.0.0, :: are not supported', output)

            # Errors other than an unsupported address family are not ignored for "*"
            with patch('socket.socket', Mock(side_effect=self._socket_without(socket.AF_INET6, err=errno.EMFILE))):
                output = "\n".join(schema(c))
                self.assertIn('postgresql.listen', parse_output(output))
                self.assertIn("cannot create a socket for '::': {0}".format(os.strerror(errno.EMFILE)), output)

            # An explicitly configured IPv6 address must fail if IPv6 is disabled
            c['postgresql']['listen'] = '[::]:543'
            with patch('socket.socket', Mock(side_effect=self._socket_without(socket.AF_INET6))):
                output = "\n".join(schema(c))
                self.assertIn('postgresql.listen', parse_output(output))
                self.assertIn("cannot create a socket for '::': {0}".format(os.strerror(errno.EAFNOSUPPORT)), output)

    @patch('socket.socket.connect_ex', Mock(return_value=0))
    def test_bound_port_checks_without_ignore(self, mock_out, mock_err):
        # When ignore_listen_port is False (default case), an error should be raised if the ports are already bound.
        c = copy.deepcopy(config)
        c['restapi']['listen'] = "127.0.0.1:8000"
        c['postgresql']['listen'] = "127.0.0.1:9000"
        c['raft']['self_addr'] = "127.0.0.2:9200"

        populate_validate_params(ignore_listen_port=False)

        errors = schema(c)
        output = "\n".join(errors)

        self.assertEqual(['postgresql.bin_dir', 'postgresql.listen',
                          'raft.bind_addr', 'restapi.listen'],
                         parse_output(output))

    @patch('socket.socket.connect_ex', Mock(return_value=0))
    def test_bound_port_checks_with_ignore(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c['restapi']['listen'] = "127.0.0.1:8000"
        c['postgresql']['listen'] = "127.0.0.1:9000"
        c['raft']['self_addr'] = "127.0.0.2:9200"
        c['raft']['bind_addr'] = "127.0.0.1:9300"

        # Case: When ignore_listen_port is True, error should NOT be raised
        # even if the ports are already bound.
        populate_validate_params(ignore_listen_port=True)

        errors = schema(c)
        output = "\n".join(errors)

        self.assertEqual(['postgresql.bin_dir'],
                         parse_output(output))

    def test_invalid_name(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c["name"] = SYNC_STRICT_PLACEHOLDER
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['name', 'postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_validate_raft_timeout_params(self, *args):
        c = copy.deepcopy(config)
        c['raft']['min_timeout'] = 5.0
        c['raft']['max_timeout'] = 10.0
        c['raft']['connection_retry_time'] = 0  # zero is valid for connection_retry_time
        errors = schema(c)
        for e in errors:
            self.assertNotIn('min_timeout', e)
            self.assertNotIn('max_timeout', e)
            self.assertNotIn('connection_retry_time', e)
        # negative value should fail
        c['raft']['min_timeout'] = -1.0
        errors = schema(c)
        self.assertTrue(any('min_timeout' in e for e in errors))
        # zero should fail for min_timeout
        c['raft']['min_timeout'] = 0
        errors = schema(c)
        self.assertTrue(any('min_timeout' in e for e in errors))
        # string should fail
        c['raft']['min_timeout'] = 'abc'
        errors = schema(c)
        self.assertTrue(any('min_timeout' in e for e in errors))
        # bool should fail (bool is a subclass of int in Python)
        c['raft']['min_timeout'] = True
        errors = schema(c)
        self.assertTrue(any('min_timeout' in e for e in errors))
        # negative should fail for connection_retry_time
        c['raft']['min_timeout'] = 5.0
        c['raft']['connection_retry_time'] = -1
        errors = schema(c)
        self.assertTrue(any('connection_retry_time' in e for e in errors))

    def test_validate_sync_cross_site(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c['bootstrap']['dcs']['synchronous_cross_site'] = 'local_only'
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

        c['bootstrap']['dcs']['synchronous_cross_site'] = 'Local_only'
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))

        c['bootstrap']['dcs']['synchronous_cross_site'] = 'local-only'
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['bootstrap.dcs.synchronous_cross_site', 'postgresql.bin_dir',
                          'raft.bind_addr', 'raft.self_addr'], parse_output(output))

    def test_synchronous_mode_validation(self, *args):
        c = copy.deepcopy(config)
        # Test with True
        c['bootstrap'] = {'dcs': {'synchronous_mode': True}}
        errors = schema(c)
        self.assertNotIn('bootstrap.dcs.synchronous_mode', "\n".join(errors))

        # Test with False
        c['bootstrap'] = {'dcs': {'synchronous_mode': False}}
        errors = schema(c)
        self.assertNotIn('bootstrap.dcs.synchronous_mode', "\n".join(errors))

        # Test with "quorum"
        c['bootstrap'] = {'dcs': {'synchronous_mode': 'quorum'}}
        errors = schema(c)
        self.assertNotIn('bootstrap.dcs.synchronous_mode', "\n".join(errors))

        # Test with "on"
        c['bootstrap'] = {'dcs': {'synchronous_mode': 'on'}}
        errors = schema(c)
        self.assertNotIn('bootstrap.dcs.synchronous_mode', "\n".join(errors))

        # Test with invalid string value
        c['bootstrap'] = {'dcs': {'synchronous_mode': 'invalid'}}
        errors = schema(c)
        self.assertTrue(any('bootstrap.dcs.synchronous_mode' in error for error in errors))

        # Test with invalid numeric value (not a truthy/falsy recognized by parse_bool)
        c['bootstrap'] = {'dcs': {'synchronous_mode': 123}}
        errors = schema(c)
        self.assertTrue(any('bootstrap.dcs.synchronous_mode' in error for error in errors))

    def test_validate_site_empty_string(self, mock_out, mock_err):
        c = copy.deepcopy(config)
        c['site'] = ''
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr', 'site'], parse_output(output))

        c['site'] = 'dc1'
        errors = schema(c)
        output = "\n".join(errors)
        self.assertEqual(['postgresql.bin_dir', 'raft.bind_addr', 'raft.self_addr'], parse_output(output))
