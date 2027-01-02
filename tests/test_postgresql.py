import datetime
import logging
import ntpath
import os
import re
import stat
import subprocess
import time
import unittest

from copy import deepcopy
from pathlib import Path
from threading import current_thread, Thread
from unittest import mock
from unittest.mock import MagicMock, Mock, mock_open, patch, PropertyMock

import psutil

import patroni.psycopg as psycopg

from patroni import global_config
from patroni.async_executor import CriticalTask
from patroni.collections import CaseInsensitiveDict, CaseInsensitiveSet
from patroni.config import Config
from patroni.dcs import Member, RemoteMember
from patroni.exceptions import PatroniException, PostgresConnectionException
from patroni.file_perm import pg_perm
from patroni.postgresql import PgIsReadyStatus, Postgresql
from patroni.postgresql.bootstrap import Bootstrap
from patroni.postgresql.callback_executor import CallbackAction
from patroni.postgresql.config import _conninfo_dsn_parse, _false_validator, ConfigHandler, ConfigWriter, get_param_diff
from patroni.postgresql.misc import PostgresqlRole, PostgresqlState
from patroni.postgresql.mpp import get_mpp
from patroni.postgresql.postmaster import PostmasterProcess
from patroni.postgresql.validator import _get_postgres_guc_validators, _load_postgres_gucs_validators, \
    _read_postgres_gucs_validators_file, Bool, Enum, EnumBool, Integer, InvalidGucValidatorsFile, Real, \
    String, transform_postgresql_parameter_value, transform_recovery_parameter_value, ValidatorFactory, \
    ValidatorFactoryInvalidSpec, ValidatorFactoryInvalidType, ValidatorFactoryNoType
from patroni.utils import RetryFailedError

from . import BaseTestPostgresql, GET_PG_SETTINGS_RESULT, \
    mock_available_gucs, MockCursor, MockPostmaster, psycopg_connect

mtime_ret = {}


def mock_mtime(filename):
    if filename not in mtime_ret:
        mtime_ret[filename] = time.monotonic()
    else:
        mtime_ret[filename] += 1
    return mtime_ret[filename]


def pg_controldata_string(*args, **kwargs):
    return b"""
pg_control version number:            942
Catalog version number:               201509161
Database system identifier:           6200971513092291716
Database cluster state:               shut down in recovery
pg_control last modified:             Fri Oct  2 10:57:06 2015
Latest checkpoint location:           0/30000C8
Prior checkpoint location:            0/2000060
Latest checkpoint's REDO location:    0/3000090
Latest checkpoint's REDO WAL file:    000000020000000000000003
Latest checkpoint's TimeLineID:       2
Latest checkpoint's PrevTimeLineID:   2
Latest checkpoint's full_page_writes: on
Latest checkpoint's NextXID:          0/943
Latest checkpoint's NextOID:          24576
Latest checkpoint's NextMultiXactId:  1
Latest checkpoint's NextMultiOffset:  0
Latest checkpoint's oldestXID:        931
Latest checkpoint's oldestXID's DB:   1
Latest checkpoint's oldestActiveXID:  943
Latest checkpoint's oldestMultiXid:   1
Latest checkpoint's oldestMulti's DB: 1
Latest checkpoint's oldestCommitTs:   0
Latest checkpoint's newestCommitTs:   0
Time of latest checkpoint:            Fri Oct  2 10:56:54 2015
Fake LSN counter for unlogged rels:   0/1
Minimum recovery ending location:     0/30241F8
Min recovery ending loc's timeline:   2
Backup start location:                0/0
Backup end location:                  0/0
End-of-backup record required:        no
wal_level setting:                    hot_standby
Current wal_log_hints setting:                on
Current max_connections setting:              100
Current max_worker_processes setting:         8
Current max_prepared_xacts setting:           0
Current max_locks_per_xact setting:           64
Current track_commit_timestamp setting:       off
Maximum data alignment:               8
Database block size:                  8192
Blocks per segment of large relation: 131072
WAL block size:                       8192
Bytes per WAL segment:                16777216
Maximum length of identifiers:        64
Maximum columns in an index:          32
Maximum size of a TOAST chunk:        1996
Size of a large-object chunk:         2048
Date/time type storage:               64-bit integers
Float4 argument passing:              by value
Float8 argument passing:              by value
Data page checksum version:           0
"""


@patch('subprocess.call', Mock(return_value=0))
@patch('subprocess.check_output', Mock(return_value=b"postgres (PostgreSQL) 12.1"))
@patch('patroni.psycopg.connect', psycopg_connect)
@patch.object(Postgresql, 'available_gucs', mock_available_gucs)
class TestPostgresql(BaseTestPostgresql):

    @patch('subprocess.call', Mock(return_value=0))
    @patch('subprocess.check_output', Mock(return_value=b'postgres (PostgreSQL) 19.0'))
    @patch('os.rename', Mock())
    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch.object(Postgresql, 'available_gucs', mock_available_gucs)
    def setUp(self):
        super(TestPostgresql, self).setUp()
        self.p.config.reload_config(self.p.config._config)
        self.p.config.write_postgresql_conf()

    @patch('patroni.postgresql.time.sleep', Mock())
    @patch.object(PostmasterProcess, 'from_pidfile')
    def test_shutdown_fence_during_launch(self, lookup):
        launcher, postmaster = Mock(spec=psutil.Process), Mock(spec=PostmasterProcess)
        self.assertTrue(self.p._publish_launch(launcher))
        self.p._postmaster_proc = Mock(is_running=Mock(return_value=False))
        lookup.side_effect = [psutil.AccessDenied(), None, postmaster, None, None]
        launcher.is_running.side_effect = [True, True, False]
        postmaster.is_running.side_effect = [True, False]
        postmaster.signal_stop.return_value = None
        self.p.shutdown_fence(0)
        lookup.assert_called_with(self.p.pgcommand('postgres'), self.p.data_dir)
        postmaster.signal_stop.assert_called_once_with('fast', self.p.pgcommand('pg_ctl'))
        postmaster.wait.assert_called_once_with(timeout=None)
        self.assertEqual(launcher.is_running.call_count, 3)

    @patch.object(PostmasterProcess, 'from_pidfile')
    @patch('patroni.postgresql.time.sleep', Mock())
    def test_shutdown_fence_timeout(self, lookup):
        calls = Mock()
        postmaster = Mock(spec=PostmasterProcess, signal_stop=calls.signal_stop, signal_kill=calls.signal_kill,
                          wait=calls.wait)
        replacement = Mock(spec=PostmasterProcess)
        pg_ctl = self.p.pgcommand('pg_ctl')
        lookup.side_effect = [postmaster, None]
        calls.signal_stop.side_effect = [False, OSError, None, None]
        calls.signal_kill.return_value = False

        def wait(timeout=None):
            if timeout is not None:
                self.p._publish_launch(replacement)
                raise psutil.TimeoutExpired(timeout)
            postmaster.is_running.return_value = False

        calls.wait.side_effect = wait
        replacement.signal_stop.return_value = None
        replacement.wait.side_effect = lambda timeout: setattr(replacement.is_running, 'return_value', False)
        with patch('patroni.postgresql.logger.warning', side_effect=AssertionError('guard used the normal logger')):
            self.assertIsNone(self.p.shutdown_fence(5))
        self.assertEqual(calls.mock_calls, [mock.call.signal_stop('fast', pg_ctl)] * 3 + [mock.call.wait(timeout=5),
                         mock.call.signal_stop('immediate', pg_ctl), mock.call.wait(timeout=5),
                         mock.call.signal_kill(), mock.call.wait()])
        replacement.signal_stop.assert_called_once_with('fast', pg_ctl)
        replacement.wait.assert_called_once_with(timeout=5)
        replacement.signal_kill.assert_not_called()

    @patch('patroni.postgresql.time.sleep', Mock())
    def test_shutdown_fence_during_handoff(self):
        helper, postmaster = Mock(spec=psutil.Process), Mock(spec=PostmasterProcess)
        self.p._publish_launch(helper)

        def handoff():
            self.p._publish_launch(postmaster)
            raise psutil.NoSuchProcess(123)

        helper.is_running.side_effect = handoff
        postmaster.status.side_effect = [psutil.AccessDenied(), psutil.STATUS_ZOMBIE, psutil.STATUS_ZOMBIE]
        postmaster.signal_stop.return_value = False
        self.p.shutdown_fence()
        postmaster.signal_stop.assert_called_once_with('fast', self.p.pgcommand('pg_ctl'))

    def test_shutdown_command_admission(self):
        def finish_initdb(cmd):
            self.p.stopping = lambda: True
            self.p.cancellable.cancel()
            return 0

        with patch('subprocess.call', side_effect=finish_initdb) as initdb:
            self.assertTrue(self.p.initdb('--nosync'))
            self.p.cancellable.reset_is_cancelled()
            self.assertFalse(self.p.initdb('--nosync'))
            initdb.assert_called_once_with([self.p.pgcommand('initdb'), '--nosync', self.p.data_dir])
        self.p.connection_pool.close = self.p.stop = self.p._pre_promote = Mock(side_effect=AssertionError)
        self.assertFalse(self.p.start())
        self.assertFalse(self.p.restart())
        self.assertFalse(self.p.promote(0, CriticalTask()))

    @patch('subprocess.Popen')
    @patch.object(Postgresql, 'wait_for_startup')
    @patch.object(Postgresql, 'wait_for_port_open')
    @patch.object(Postgresql, 'is_running')
    @patch.object(Postgresql, 'controldata', Mock())
    def test_start(self, mock_is_running, mock_wait_for_port_open, mock_wait_for_startup, mock_popen):
        mock_is_running.return_value = MockPostmaster()
        mock_wait_for_port_open.return_value = True
        mock_wait_for_startup.return_value = False
        mock_popen.return_value.stdout.readline.return_value = '123'
        self.assertTrue(self.p.start())
        mock_is_running.return_value = None

        with patch.object(Postgresql, 'ensure_major_version_is_known', Mock(return_value=False)):
            self.assertIsNone(self.p.start())

        mock_postmaster = MockPostmaster()
        with patch.object(PostmasterProcess, 'start', return_value=mock_postmaster) as launch:
            pg_conf = os.path.join(self.p.data_dir, 'postgresql.conf')
            open(pg_conf, 'w').close()
            self.assertFalse(self.p.start(task=CriticalTask()))

            with open(pg_conf) as f:
                lines = f.readlines()
                self.assertTrue("f.oo = 'bar'\n" in lines)

            mock_wait_for_startup.return_value = None
            self.assertFalse(self.p.start(10))
            self.assertIsNone(self.p.start())

            mock_wait_for_port_open.return_value = False
            self.assertFalse(self.p.start())
            task = CriticalTask()
            task.cancel()
            self.assertFalse(self.p.start(task=task))

            launch.reset_mock()
            self.p.stopping = Mock(side_effect=[False, True])
            self.assertFalse(self.p.start())
            launch.assert_not_called()
            target = Mock(spec=PostmasterProcess)
            self.p.stopping.side_effect = [False, False, True]
            launch.side_effect = lambda cmd, data, conf, opts, publish: self.assertFalse(publish(target))
            self.assertFalse(self.p.start())
            self.assertIs(self.p._postmaster_proc, target)

        self.p.stopping = lambda: False
        self.p.cancellable.cancel()
        self.assertFalse(self.p.start())
        with patch('patroni.postgresql.config.ConfigHandler.effective_configuration',
                   PropertyMock(side_effect=Exception)):
            self.assertIsNone(self.p.start())

    @patch.object(Postgresql, 'pg_isready')
    @patch('patroni.postgresql.polling_loop', Mock(return_value=range(1)))
    def test_wait_for_port_open(self, mock_pg_isready):
        mock_pg_isready.return_value = PgIsReadyStatus.NO_RESPONSE
        mock_postmaster = MockPostmaster()
        mock_postmaster.is_running.return_value = None

        # No pid file and postmaster death
        self.assertFalse(self.p.wait_for_port_open(mock_postmaster, 1))

        mock_postmaster.is_running.return_value = True

        # timeout
        self.assertFalse(self.p.wait_for_port_open(mock_postmaster, 1))

        # pg_isready failure
        mock_pg_isready.return_value = 'garbage'
        self.assertTrue(self.p.wait_for_port_open(mock_postmaster, 1))

        # cancelled
        self.p.cancellable.cancel()
        self.assertFalse(self.p.wait_for_port_open(mock_postmaster, 1))

    @patch('time.sleep', Mock())
    @patch.object(Postgresql, 'is_running')
    @patch.object(Postgresql, '_wait_for_connection_close', Mock())
    @patch('patroni.postgresql.cancellable.CancellableSubprocess.call')
    def test_stop(self, mock_cancellable_call, mock_is_running):
        # Postmaster is not running
        mock_callback = Mock()
        mock_is_running.return_value = None
        self.assertTrue(self.p.stop(on_safepoint=mock_callback))
        mock_callback.assert_called()

        # Is running, stopped successfully
        mock_is_running.return_value = mock_postmaster = MockPostmaster()
        mock_callback.reset_mock()
        self.assertTrue(self.p.stop(on_safepoint=mock_callback))
        mock_callback.assert_called()
        mock_postmaster.signal_stop.assert_called()

        # Timed out waiting for fast shutdown triggers immediate shutdown
        mock_postmaster.wait.side_effect = [psutil.TimeoutExpired(30), psutil.TimeoutExpired(30), Mock()]
        mock_callback.reset_mock()
        with patch('patroni.postgresql.logger.warning') as warning:
            self.assertTrue(self.p.stop(on_safepoint=mock_callback, stop_timeout=30))
        warning.assert_any_call('Sending SIGKILL to Postmaster and its children')
        mock_callback.assert_called()
        mock_postmaster.signal_stop.assert_called_with('immediate', self.p.pgcommand('pg_ctl'))
        mock_postmaster.signal_kill.assert_called_once_with()

        # Immediate shutdown succeeded
        mock_postmaster.wait.side_effect = [psutil.TimeoutExpired(30), Mock()]
        mock_postmaster.signal_kill.reset_mock()
        self.assertTrue(self.p.stop(on_safepoint=mock_callback, stop_timeout=30))
        mock_postmaster.signal_kill.assert_not_called()

        # Ensure before_stop script is called when configured to
        self.p.config._config['before_stop'] = ':'
        mock_postmaster.wait.side_effect = [psutil.TimeoutExpired(30), Mock()]
        mock_cancellable_call.return_value = 0
        with patch('patroni.postgresql.logger.info') as mock_logger:
            self.p.stop(on_safepoint=mock_callback, stop_timeout=30)
            self.assertEqual(mock_logger.call_args[0], ('before_stop script `%s` exited with %s', ':', 0))
        mock_postmaster.wait.side_effect = [psutil.TimeoutExpired(30), Mock()]
        mock_cancellable_call.side_effect = Exception
        with patch('patroni.postgresql.logger.error') as mock_logger:
            self.p.stop(on_safepoint=mock_callback, stop_timeout=30)
            self.assertEqual(mock_logger.call_args_list[1][0][0], 'Exception when calling `%s`: %r')

        # Stop signal failed
        mock_postmaster.signal_stop.return_value = False
        self.assertFalse(self.p.stop())

        # Stop signal failed to find process
        mock_postmaster.signal_stop.return_value = True
        mock_callback.reset_mock()
        self.assertTrue(self.p.stop(on_safepoint=mock_callback))
        mock_callback.assert_called()

        # Fast shutdown is timed out but when immediate postmaster is already gone
        mock_postmaster.wait.side_effect = [psutil.TimeoutExpired(30), Mock()]
        mock_postmaster.signal_stop.side_effect = [None, True]
        self.assertTrue(self.p.stop(on_safepoint=mock_callback, stop_timeout=30))

    @patch.object(Postgresql, '_wait_for_connection_close', Mock())
    @patch.object(Postgresql, 'is_running')
    def test_stop_without_user_backends(self, mock_is_running):
        postmaster = mock_is_running.return_value = MockPostmaster()
        postmaster.children = Mock(return_value=[])
        postmaster.wait_for_user_backends_to_close = lambda timeout: \
            PostmasterProcess.wait_for_user_backends_to_close(postmaster, timeout)
        on_safepoint = Mock()
        # The watchdog must be disabled before waiting for PostgreSQL to finish shutting down.
        postmaster.wait.side_effect = lambda **kwargs: on_safepoint.assert_called_once_with()
        for stop_timeout in (None, 30):
            with self.subTest(stop_timeout=stop_timeout):
                on_safepoint.reset_mock()
                self.assertTrue(self.p.stop(on_safepoint=on_safepoint, stop_timeout=stop_timeout))
                postmaster.wait.assert_called_with(timeout=stop_timeout)

    @patch('time.sleep', Mock())
    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(Postgresql, '_wait_for_connection_close', Mock())
    @patch.object(Postgresql, 'latest_checkpoint_locations', Mock(return_value=(7, 7)))
    def test__do_stop(self):
        mock_callback = Mock()
        with patch.object(Postgresql, 'controldata',
                          Mock(return_value={'Database cluster state': 'shut down',
                                             "Latest checkpoint's TimeLineID": '1',
                                             'Latest checkpoint location': '1/1'})):
            mock_on_safepoint = Mock()
            self.assertTrue(self.p.stop(on_shutdown=mock_callback, stop_timeout=3, on_safepoint=mock_on_safepoint))
            mock_callback.assert_called()
            mock_on_safepoint.assert_called()
        with patch.object(Postgresql, 'controldata',
                          Mock(return_value={'Database cluster state': 'shut down in recovery'})):
            self.assertTrue(self.p.stop(on_shutdown=mock_callback, stop_timeout=3))
        with patch.object(Postgresql, 'controldata', Mock(return_value={'Database cluster state': 'shutting down'})):
            self.assertTrue(self.p.stop(on_shutdown=mock_callback, stop_timeout=3))

    def test_restart(self):
        self.p.start = Mock(return_value=False)
        self.assertFalse(self.p.restart())
        self.assertEqual(self.p.state, PostgresqlState.RESTART_FAILED)

    @patch('os.chmod', Mock())
    @patch('builtins.open', MagicMock())
    def test_write_pgpass(self):
        self.p.config.write_pgpass({'host': 'localhost', 'port': '5432', 'user': 'foo'})
        self.p.config.write_pgpass({'host': 'localhost', 'port': '5432', 'user': 'foo', 'password': 'bar'})

    def test__pgpass_content(self):
        pgpass = self.p.config._pgpass_content({'host': '/tmp', 'port': '5432', 'user': 'foo', 'password': 'bar'})
        self.assertEqual(pgpass, "/tmp:5432:*:foo:bar\nlocalhost:5432:*:foo:bar\n")

    def test_checkpoint(self):
        with patch.object(MockCursor, 'fetchone', Mock(return_value=(True, ))):
            self.assertEqual(self.p.checkpoint({'user': 'postgres'}), 'is_in_recovery=true')
        with patch.object(MockCursor, 'execute', Mock(return_value=None)):
            self.assertIsNone(self.p.checkpoint())
        self.assertEqual(self.p.checkpoint(timeout=10), 'not accessible or not healthy')

    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(MockPostmaster, 'create_time', Mock(return_value=1234567), create=True)
    @patch('patroni.postgresql.config.mtime', mock_mtime)
    @patch('patroni.postgresql.config.ConfigHandler._get_pg_settings')
    def test_check_recovery_conf(self, mock_get_pg_settings):
        self.p.call_nowait(CallbackAction.ON_START)
        mock_get_pg_settings.return_value = {
            'primary_conninfo': ['primary_conninfo', 'foo=', None, 'string', 'postmaster', self.p.config._auto_conf],
            'recovery_min_apply_delay': ['recovery_min_apply_delay', '0', 'ms', 'integer', 'sighup', 'foo']
        }
        self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
        self.p.config.write_recovery_conf({'standby_mode': 'on'})
        self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
        mock_get_pg_settings.return_value['primary_conninfo'][1] = ''
        mock_get_pg_settings.return_value['recovery_min_apply_delay'][1] = '1'
        self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
        # Nothing changed, but postgresql.conf must be written when joining the running postgres
        with patch.object(Postgresql, 'cb_called', PropertyMock(return_value=False)), \
                patch('patroni.postgresql.config.logger.info') as mock_info:
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, False))
            mock_info.assert_not_called()
        mock_get_pg_settings.return_value['recovery_min_apply_delay'][5] = self.p.config._auto_conf
        mock_get_pg_settings.return_value['restore_command'] = [
            'restore_command', 'foo', None, 'string', 'sighup', self.p.config._auto_conf]
        with self.assertLogs('patroni.postgresql.config', logging.INFO) as logs:
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, False))
        self.assertEqual(logs.output, ['INFO:patroni.postgresql.config:Recovery parameters changed, '
                                       'reload required: recovery_min_apply_delay, restore_command'])
        del mock_get_pg_settings.return_value['restore_command']
        mock_get_pg_settings.return_value['recovery_min_apply_delay'][1] = '0'
        self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
        conninfo = {'host': '1', 'password': 'bar'}
        with patch('patroni.postgresql.config.ConfigHandler.primary_conninfo_params', Mock(return_value=conninfo)):
            mock_get_pg_settings.return_value['recovery_min_apply_delay'][1] = '1'
            with self.assertLogs('patroni.postgresql.config', logging.INFO) as logs:
                self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
            # Only names are logged. The password from primary_conninfo must not appear.
            self.assertEqual(logs.output, ['INFO:patroni.postgresql.config:Recovery parameters changed, '
                                           'restart required: primary_conninfo, recovery_min_apply_delay'])
            mock_get_pg_settings.return_value['primary_conninfo'][1] = 'host=1 target_session_attrs=read-write'\
                + ' dbname=postgres passfile=' + re.sub(r'([\'\\ ])', r'\\\1', self.p.config._pgpass)
            mock_get_pg_settings.return_value['recovery_min_apply_delay'][1] = '0'
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
            self.p.config.write_recovery_conf({'standby_mode': 'on', 'primary_conninfo': conninfo.copy()})
            self.p.config.write_postgresql_conf()
            self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
            with patch.object(Postgresql, 'primary_conninfo', Mock(return_value='host=1')):
                mock_get_pg_settings.return_value['primary_conninfo'][1] = 'host=1 dbname=postgres password=a'
                mock_get_pg_settings.return_value['primary_slot_name'] = [
                    'primary_slot_name', '', '', 'string', 'postmaster', self.p.config._postgresql_conf]
                self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))

    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(MockPostmaster, 'create_time', Mock(return_value=1234567), create=True)
    @patch('patroni.postgresql.config.mtime', mock_mtime)
    @patch('patroni.postgresql.validator.logger.warning')
    @patch('patroni.postgresql.config.ConfigHandler._get_pg_settings')
    def test_check_recovery_conf_rejected_value(self, mock_get_pg_settings, mock_warning):
        self.p.call_nowait(CallbackAction.ON_START)
        self.p.set_state(PostgresqlState.STOPPED)  # don't compare postgresql.parameters with pg_settings
        config = deepcopy(self.p.config._config)
        del config['parameters']['trigger_file']
        config['recovery_conf'] = {'restore_command': 'cp /archive/%f %p\n', 'recovery_min_apply_delay': 'abc'}
        for version in (170000, 130000, 110000):
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=version)):
                # rejected values are neither written nor expected
                self.p.config.reload_config(deepcopy(config))
                mock_warning.reset_mock()
                recovery_params = self.p.config.build_recovery_params(None)
                self.assertNotIn('restore_command', recovery_params)
                self.assertNotIn('recovery_min_apply_delay', recovery_params)
                self.p.config.write_recovery_conf(recovery_params)
                self.p.config.write_postgresql_conf()

                # postgres is starting, values that were just written are used for comparison
                if version >= 120000:
                    with patch.object(Postgresql, 'is_starting', Mock(return_value=True)):
                        self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))

                context = 'postmaster' if version < 140000 else 'sighup'
                mock_get_pg_settings.return_value = {
                    'primary_conninfo': ['primary_conninfo', '', None, 'string', context, None],
                    'restore_command': ['restore_command', '', None, 'string', context, None],
                    'recovery_min_apply_delay': ['recovery_min_apply_delay', '0', 'ms', 'integer', 'sighup', None]}
                for _ in range(3):
                    self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
                # the value from the included file is not overridden
                if version >= 120000:
                    mock_get_pg_settings.return_value['restore_command'][1] = 'foo'
                    mock_get_pg_settings.return_value['restore_command'][5] = self.p.config._postgresql_base_conf
                    self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))

                # the warning is logged only once, until the configuration is reloaded
                newline_warnings = [c for c in mock_warning.call_args_list if 'newline' in c[0][0]]
                self.assertEqual(newline_warnings, [
                    mock.call('Removing parameter=%s from the config because its value contains a newline',
                              'restore_command')])
                self.p.config.reload_config(deepcopy(config))
                mock_warning.reset_mock()
                self.p.config.build_recovery_params(None)
                self.assertIn(newline_warnings[0], mock_warning.call_args_list)

                # the parameter is applied when the value is fixed
                fixed_config = deepcopy(config)
                fixed_config['recovery_conf'] = {'restore_command': 'cp /archive/%f %p'}
                self.p.config.reload_config(fixed_config)
                self.assertEqual(self.p.config.check_recovery_conf(None), (True, version < 140000))

    @patch('patroni.postgresql.config.mtime', mock_mtime)
    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(MockPostmaster, 'create_time', Mock(return_value=1234567), create=True)
    @patch('patroni.postgresql.config.ConfigHandler._get_pg_settings')
    def test_recovery_params_match(self, mock_get_pg_settings):
        mock_get_pg_settings.return_value = {
            'primary_conninfo': ['primary_conninfo', '', None, 'string', 'postmaster', self.p.config._auto_conf]}
        # not a standby
        self.assertFalse(self.p.config.recovery_params_match(None))
        self.p.config.write_recovery_conf({'standby_mode': 'on'})
        # current values of recovery parameters are unknown
        with patch.object(Postgresql, 'is_starting', Mock(return_value=True)):
            self.assertFalse(self.p.config.recovery_params_match(None))
        # unlike check_recovery_conf() it doesn't enforce reload when joining running postgres
        with patch.object(Postgresql, 'cb_called', PropertyMock(return_value=False)):
            self.assertTrue(self.p.config.recovery_params_match(None))
        mock_get_pg_settings.return_value['restore_command'] = [
            'restore_command', 'foo', None, 'string', 'sighup', self.p.config._auto_conf]
        self.assertFalse(self.p.config.recovery_params_match(None))

    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000))
    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(MockPostmaster, 'create_time', Mock(return_value=1234567), create=True)
    @patch('patroni.postgresql.config.ConfigHandler._get_pg_settings')
    def test__read_recovery_params(self, mock_get_pg_settings):
        self.p.call_nowait(CallbackAction.ON_START)
        mock_get_pg_settings.return_value = {'primary_conninfo': ['primary_conninfo', '', None, 'string',
                                                                  'postmaster', self.p.config._postgresql_conf]}
        self.p.config.write_recovery_conf({'standby_mode': 'on', 'primary_conninfo': {'password': 'foo'}})
        self.p.config.write_postgresql_conf()
        self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
        self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))

        # Config files changed, but can't connect to postgres
        mock_get_pg_settings.side_effect = PostgresConnectionException('')
        with patch('patroni.postgresql.config.mtime', mock_mtime):
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
            with patch.object(Postgresql, 'is_running', Mock(return_value=MockPostmaster())) as mock_is_running:
                # Postgres was stopped while we were querying it, it must not be started
                def stop_postgres(*args):
                    mock_is_running.return_value = None
                    raise PostgresConnectionException('')

                mock_get_pg_settings.side_effect = stop_postgres
                self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
                # Postgres is already stopped, we don't even try to query it
                mock_get_pg_settings.reset_mock()
                self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))
                mock_get_pg_settings.assert_not_called()
                # Config files changed, therefore current values are unknown
                self.assertFalse(self.p.config.recovery_params_match(None))
            mock_get_pg_settings.side_effect = PostgresConnectionException('')

        # Config files didn't change, but postgres crashed or in crash recovery
        with patch.object(MockPostmaster, 'create_time', Mock(return_value=1234568), create=True):
            self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))

        # Any other exception raised when executing the query
        mock_get_pg_settings.side_effect = Exception
        with patch('patroni.postgresql.config.mtime', mock_mtime):
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
        with patch.object(Postgresql, 'is_starting', Mock(return_value=True)):
            self.assertEqual(self.p.config.check_recovery_conf(None), (False, False))

    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=100000))
    @patch.object(Postgresql, 'is_running', MockPostmaster)
    @patch.object(Postgresql, 'primary_conninfo', Mock(return_value='host=1'))
    def test__read_recovery_params_pre_v12(self):
        self.p.config.write_recovery_conf({'standby_mode': 'off', 'primary_conninfo': {'password': 'foo'}})
        self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
        self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))
        with open(self.p.config._recovery_conf, 'w') as f:
            f.write("restore_command = '\n'\n")
        with patch('patroni.postgresql.config.mtime', mock_mtime):
            self.assertEqual(self.p.config.check_recovery_conf(None), (True, True))

    def test_write_postgresql_and_sanitize_auto_conf(self):
        read_data = 'primary_conninfo = foo\nfoo = bar\n'
        with open(os.path.join(self.p.data_dir, 'postgresql.auto.conf'), 'w') as f:
            f.write(read_data)

        mock_read_auto = mock_open(read_data=read_data)
        mock_read_auto.return_value.__iter__ = lambda o: iter(o.readline, '')
        with patch('builtins.open', Mock(side_effect=[mock_read_auto(), IOError])), \
                patch('os.chmod', Mock()):
            self.p.config.write_postgresql_conf()

        with patch('builtins.open', Mock(side_effect=IOError)), patch('os.chmod', Mock()):
            self.p.config.write_postgresql_conf()
        self.p.config.write_recovery_conf({'foo': 'bar'})
        self.p.config.write_postgresql_conf()

    def test_write_restore_command(self):
        def postgresql_conf():
            with open(self.p.config.postgresql_conf) as f:
                return f.read()

        self.p.config.remove_recovery_conf()
        self.p.config._config['recovery_conf'] = {'restore_command': 'cp /archive/%f %p'}
        self.p.config.write_restore_command(self.leader)
        self.assertIn("restore_command = 'cp /archive/%f %p'", postgresql_conf())

        # the standby cluster leader uses restore_command of the remote member
        self.p.config.write_restore_command(RemoteMember('remote', {'restore_command': 'cp /remote/%f %p'}))
        content = postgresql_conf()
        self.assertIn("restore_command = 'cp /remote/%f %p'", content)
        self.assertNotIn('/archive/', content)
        self.p.config.write_restore_command(RemoteMember('remote', {}))
        self.assertIn("restore_command = 'cp /archive/%f %p'", postgresql_conf())

        # nothing configured: postgresql.conf is not rewritten
        self.p.config._config['recovery_conf'] = {}
        with patch.object(ConfigHandler, 'write_postgresql_conf') as mock_write:
            self.p.config.write_restore_command(self.leader)
            mock_write.assert_not_called()

        # before 12 restore_command lives in recovery.conf: postgresql.conf is not rewritten
        self.p.config._config['recovery_conf'] = {'restore_command': 'cp /archive/%f %p'}
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=110000)), \
                patch.object(ConfigHandler, 'write_postgresql_conf') as mock_write:
            self.p.config.write_restore_command(self.leader)
            mock_write.assert_not_called()

    def test_config_writer(self):
        config_dir = os.path.join(self.p.data_dir, 'config_writer')
        os.makedirs(config_dir)
        filename = os.path.join(config_dir, 'postgresql.conf')
        with open(filename, 'w') as f:
            f.write('old content\n')

        def read():
            with open(filename) as f:
                return f.read()

        # Success: the writer replaces the target and removes the temporary file.
        with ConfigWriter(filename) as f:
            f.write_param('foo', 'bar')
        self.assertTrue(read().endswith("foo = 'bar'\n"))
        self.assertEqual(os.listdir(config_dir), ['postgresql.conf'])

        # A write fails (for example ENOSPC on fsync): the writer keeps the target and removes the temporary file.
        with open(filename, 'w') as f:
            f.write('old content\n')
        with patch('os.fsync', Mock(side_effect=OSError)):
            with self.assertRaises(OSError):
                with ConfigWriter(filename) as f:
                    f.write_param('foo', 'baz')
        self.assertEqual(read(), 'old content\n')
        self.assertEqual(os.listdir(config_dir), ['postgresql.conf'])

        # The fsync of the directory fails after the rename: the writer logs a warning and does not raise.
        with patch('patroni.postgresql.config.fsync_dir', Mock(side_effect=OSError)), \
                patch('patroni.postgresql.config.logger.warning') as mock_warning:
            with ConfigWriter(filename) as f:
                f.write_param('foo', 'qux')
            mock_warning.assert_called_once()
        self.assertTrue(read().endswith("foo = 'qux'\n"))
        with open(filename, 'w') as f:
            f.write('old content\n')

        # The caller raises an exception: the writer keeps the target.
        with self.assertRaises(ValueError):
            with ConfigWriter(filename) as f:
                f.write_param('foo', 'baz')
                raise ValueError
        self.assertEqual(read(), 'old content\n')
        self.assertEqual(os.listdir(config_dir), ['postgresql.conf'])

        # The write of the header fails: the writer keeps the target.
        with patch.object(ConfigWriter, 'writeline', Mock(side_effect=OSError)):
            self.assertRaises(OSError, ConfigWriter(filename).__enter__)
        self.assertEqual(read(), 'old content\n')
        self.assertEqual(os.listdir(config_dir), ['postgresql.conf'])

        # The writer does not raise errors from the cleanup.
        writer = ConfigWriter(filename)
        writer._fd = Mock(close=Mock(side_effect=OSError))
        writer._tmpfile = os.path.join(config_dir, 'does_not_exist')
        with patch('patroni.postgresql.config.logger.error') as mock_error:
            writer._discard()
            mock_error.assert_called_once()

    @unittest.skipIf(os.name == 'nt', "Windows not supported")
    def test_config_writer_permissions(self):
        config_dir = os.path.join(self.p.data_dir, 'config_writer')
        os.makedirs(config_dir)
        filename = os.path.join(config_dir, 'postgresql.conf')

        # The writer sets the permissions of the temporary file before it writes data.
        def set_permissions(tmpfile):
            self.assertEqual(os.path.dirname(tmpfile), os.path.realpath(config_dir))
            self.assertEqual(os.path.getsize(tmpfile), 0)
            os.chmod(tmpfile, 0o604)

        with ConfigWriter(filename, set_permissions) as f:
            f.write_param('foo', 'bar')
        self.assertEqual(stat.S_IMODE(os.stat(filename).st_mode), 0o604)

        # config_writer() sets the permissions with set_file_permissions().
        with self.p.config.config_writer(filename) as f:
            f.write_param('foo', 'baz')
        self.assertEqual(stat.S_IMODE(os.stat(filename).st_mode), pg_perm.file_create_mode)

        # The function that sets the permissions fails: the writer keeps the target.
        with patch('os.chmod', Mock(side_effect=OSError)):
            with self.assertRaises(OSError):
                with self.p.config.config_writer(filename) as f:
                    f.write_param('foo', 'qux')
        with open(filename) as fd:
            self.assertTrue(fd.read().endswith("foo = 'baz'\n"))
        self.assertEqual(os.listdir(config_dir), ['postgresql.conf'])

    @unittest.skipIf(os.name == 'nt', "Windows not supported")
    def test_config_writer_symlink(self):
        config_dir = os.path.join(self.p.data_dir, 'config_writer')
        os.makedirs(config_dir)
        target = os.path.join(config_dir, 'real.conf')
        link = os.path.join(self.p.data_dir, 'link.conf')
        open(target, 'w').close()
        os.symlink(os.path.abspath(target), link)

        with ConfigWriter(link) as f:
            f.write_param('foo', 'bar')
        self.assertTrue(os.path.islink(link))
        with open(target) as f:
            self.assertTrue(f.read().endswith("foo = 'bar'\n"))
        self.assertEqual(os.listdir(config_dir), ['real.conf'])

    @patch.object(Postgresql, 'is_running', Mock(return_value=False))
    @patch.object(Postgresql, 'start', Mock())
    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=170000))
    def test_follow(self):
        self.p.call_nowait(CallbackAction.ON_START)
        m = RemoteMember('1', {'restore_command': '2', 'primary_slot_name': 'foo', 'conn_kwargs': {'host': 'foo,bar'}})
        self.p.follow(m)
        with patch.object(Postgresql, 'ensure_major_version_is_known', Mock(return_value=False)):
            self.assertIsNone(self.p.follow(m))

    @patch.object(MockCursor, 'execute', Mock(side_effect=psycopg.OperationalError))
    def test__query(self):
        self.assertRaises(PostgresConnectionException, self.p._query, 'blabla')
        self.p._state = PostgresqlState.RESTARTING
        self.assertRaises(RetryFailedError, self.p._query, 'blabla')

    def test_query(self):
        self.p.query('select 1')
        self.assertRaises(PostgresConnectionException, self.p.query, 'RetryFailedError')
        self.assertRaises(psycopg.ProgrammingError, self.p.query, 'blabla')

    @patch.object(Postgresql, 'pg_isready', Mock(return_value=PgIsReadyStatus.REJECT))
    def test_is_primary(self):
        self.assertTrue(self.p.is_primary())
        self.p.reset_cluster_info_state(None)
        with patch.object(Postgresql, '_query', Mock(side_effect=RetryFailedError(''))):
            self.assertFalse(self.p.is_primary())

    @patch.object(Postgresql, 'controldata', Mock(return_value={'Database cluster state': 'shut down',
                                                                'Latest checkpoint location': '0/1ADBC18',
                                                                "Latest checkpoint's TimeLineID": '1'}))
    @patch('subprocess.Popen')
    def test_latest_checkpoint_locations(self, mock_popen):
        mock_popen.return_value.communicate.return_value = (None, None)
        self.assertEqual(self.p.latest_checkpoint_locations(), (28163096, 28163096))
        with patch.object(Postgresql, 'controldata', Mock(return_value={'Database cluster state': 'shut down',
                                                                        'Latest checkpoint location': 'k/1ADBC18',
                                                                        "Latest checkpoint's TimeLineID": '1'})):
            self.assertEqual(self.p.latest_checkpoint_locations(), (None, None))
        # 9.3 and 9.4 format
        mock_popen.return_value.communicate.side_effect = [
            (b'rmgr: XLOG        len (rec/tot):     72/   104, tx:          0, lsn: 0/01ADBC18, prev 0/01ADBBB8, '
             + b'bkp: 0000, desc: checkpoint: redo 0/1ADBC18; tli 1; prev tli 1; fpw true; xid 0/727; oid 16386; multi'
             + b' 1; offset 0; oldest xid 715 in DB 1; oldest multi 1 in DB 1; oldest running xid 0; shutdown', None),
            (b'rmgr: Transaction len (rec/tot):     64/    96, tx:        726, lsn: 0/01ADBBB8, prev 0/01ADBB70, '
             + b'bkp: 0000, desc: commit: 2021-02-26 11:19:37.900918 CET; inval msgs: catcache 11 catcache 10', None)]
        self.assertEqual(self.p.latest_checkpoint_locations(), (28163096, 28163096))
        mock_popen.return_value.communicate.side_effect = [
            (b'rmgr: XLOG        len (rec/tot):     72/   104, tx:          0, lsn: 0/01ADBC18, prev 0/01ADBBB8, '
             + b'bkp: 0000, desc: checkpoint: redo 0/1ADBC18; tli 1; prev tli 1; fpw true; xid 0/727; oid 16386; multi'
             + b' 1; offset 0; oldest xid 715 in DB 1; oldest multi 1 in DB 1; oldest running xid 0; shutdown', None),
            (b'rmgr: XLOG        len (rec/tot):      0/    32, tx:          0, lsn: 0/01ADBBB8, prev 0/01ADBBA0, '
             + b'bkp: 0000, desc: xlog switch ', None)]
        self.assertEqual(self.p.latest_checkpoint_locations(), (28163096, 28163000))
        # 9.5+ format
        mock_popen.return_value.communicate.side_effect = [
            (b'rmgr: XLOG        len (rec/tot):    114/   114, tx:          0, lsn: 0/01ADBC18, prev 0/018260F8, '
             + b'desc: CHECKPOINT_SHUTDOWN redo 0/1825ED8; tli 1; prev tli 1; fpw true; xid 0:494; oid 16387; multi 1'
             + b'; offset 0; oldest xid 479 in DB 1; oldest multi 1 in DB 1; oldest/newest commit timestamp xid: 0/0;'
             + b' oldest running xid 0; shutdown', None),
            (b'rmgr: XLOG        len (rec/tot):     24/    24, tx:          0, lsn: 0/018260F8, prev 0/01826080, '
             + b'desc: SWITCH ', None)]
        self.assertEqual(self.p.latest_checkpoint_locations(), (28163096, 25321720))

    def test_reload(self):
        self.assertTrue(self.p.reload())

    @patch.object(Postgresql, 'is_running')
    def test_is_healthy(self, mock_is_running):
        mock_is_running.return_value = True
        self.assertTrue(self.p.is_healthy())
        mock_is_running.return_value = False
        self.assertFalse(self.p.is_healthy())

    @patch('psutil.Popen')
    def test_promote(self, mock_popen):
        mock_popen.return_value.wait.return_value = 0
        task = CriticalTask()
        self.assertTrue(self.p.promote(0, task))

        self.p.set_role(PostgresqlRole.REPLICA)
        with patch('subprocess.call', return_value=1) as pg_ctl:
            self.assertIs(self.p.promote(0, CriticalTask()), False)
            with patch.object(self.p, 'stopping', return_value=False) as stopping:
                self.assertFalse(self.p.promote(0, CriticalTask(), lambda: setattr(stopping, 'return_value', True)))
            pg_ctl.assert_called_once_with([self.p.pgcommand('pg_ctl'), 'promote', '-D', self.p.data_dir, '-W'])
        self.p.config._config['pre_promote'] = 'test'
        with patch('patroni.postgresql.cancellable.CancellableSubprocess.is_cancelled', PropertyMock(return_value=1)):
            with patch('patroni.postgresql.logger.info') as mock_info:
                self.assertFalse(self.p.promote(0, task))
            mock_info.assert_called_with('PostgreSQL promote cancelled.')
        self.assertIsNone(task.result)
        # cancelled after the pre_promote script succeeded
        with patch('patroni.postgresql.cancellable.CancellableSubprocess.is_cancelled',
                   PropertyMock(side_effect=[False, True])):
            self.assertFalse(self.p.promote(0, task))
        self.assertTrue(task.result)

        mock_popen.side_effect = Exception
        self.assertFalse(self.p.promote(0, task))
        task.reset()
        task.cancel()
        self.assertFalse(self.p.promote(0, task))

    def test_notify_peers_after_requesting_promotion(self):
        notify = Mock()
        self.p.set_role(PostgresqlRole.REPLICA)

        def confirm_promotion(_):
            notify.assert_called_once_with()
            self.assertEqual(self.p.role, PostgresqlRole.PROMOTED)
            return True

        with patch.object(self.p, 'pg_ctl', side_effect=(False, True)), \
                patch.object(self.p, '_wait_promote', side_effect=confirm_promotion):
            self.assertFalse(self.p.promote(0, CriticalTask(), after_promote=notify))
            notify.assert_not_called()
            self.assertTrue(self.p.promote(0, CriticalTask(), after_promote=notify))

    def test_timeline_wal_position(self):
        self.assertEqual(self.p.timeline_wal_position(), (1, 2, 1, 1, 1))
        Thread(target=self.p.timeline_wal_position).start()

    @patch.object(PostmasterProcess, 'from_pidfile')
    def test_is_running(self, mock_frompidfile):
        # Cached postmaster running
        mock_postmaster = self.p._postmaster_proc = MockPostmaster()
        self.assertEqual(self.p.is_running(), mock_postmaster)

        # Cached postmaster not running, no postmaster running
        mock_postmaster.is_running.return_value = False
        mock_frompidfile.return_value = None
        self.assertEqual(self.p.is_running(), None)
        self.assertEqual(self.p._postmaster_proc, None)

        # No cached postmaster, postmaster running
        mock_frompidfile.return_value = mock_postmaster2 = MockPostmaster()
        self.assertEqual(self.p.is_running(), mock_postmaster2)
        self.assertEqual(self.p._postmaster_proc, mock_postmaster2)

        replacement = Mock(spec=PostmasterProcess)

        def late_miss(*args):
            self.p._publish_launch(replacement)

        mock_postmaster2.is_running.return_value = False
        mock_frompidfile.side_effect = late_miss
        self.assertIs(self.p.is_running(), replacement)

    @patch('shlex.split', Mock(side_effect=OSError))
    def test_call_nowait(self):
        self.p.set_role(PostgresqlRole.REPLICA)
        self.assertIsNone(self.p.call_nowait(CallbackAction.ON_START))
        self.p.bootstrapping = True
        self.assertIsNone(self.p.call_nowait(CallbackAction.ON_START))

    @patch.object(Postgresql, 'is_running', Mock(return_value=MockPostmaster()))
    @patch.object(Postgresql, '_wait_for_connection_close', Mock())
    def test_is_primary_exception(self):
        self.p.start()
        self.p.query = Mock(side_effect=psycopg.OperationalError("not supported"))
        self.assertTrue(self.p.stop())

    @patch('os.rename', Mock())
    @patch('os.path.exists', Mock(return_value=True))
    @patch('shutil.rmtree', Mock())
    @patch('os.path.isdir', Mock(return_value=True))
    @patch('os.unlink', Mock())
    @patch('os.symlink', Mock())
    @patch('patroni.postgresql.Postgresql.pg_wal_realpath', Mock(return_value={'pg_wal': '/mnt/pg_wal'}))
    @patch('patroni.postgresql.Postgresql.pg_tblspc_realpaths', Mock(return_value={'42': '/mnt/tablespaces/archive'}))
    def test_move_data_directory(self):
        self.p.move_data_directory()
        with patch('os.rename', Mock(side_effect=OSError)):
            self.p.move_data_directory()

    @patch('os.listdir', Mock(return_value=['recovery.conf']))
    @patch('os.path.exists', Mock(return_value=True))
    @patch.object(Postgresql, 'controldata', Mock())
    def test_get_postgres_role_from_data_directory(self):
        self.assertEqual(self.p.get_postgres_role_from_data_directory(), PostgresqlRole.REPLICA)

    @patch('os.remove', Mock())
    @patch('shutil.rmtree', Mock())
    @patch('os.unlink', Mock(side_effect=OSError))
    @patch('os.path.isdir', Mock(return_value=True))
    @patch('os.path.exists', Mock(return_value=True))
    def test_remove_data_directory(self):
        with patch('os.path.islink', Mock(return_value=True)):
            self.p.remove_data_directory()
        with patch('os.path.isfile', Mock(return_value=True)):
            self.p.remove_data_directory()
        with patch('os.path.islink', Mock(side_effect=[False, False, True, True])), \
                patch('os.listdir', Mock(return_value=['12345'])), \
                patch('os.path.realpath', Mock(side_effect=['../foo', '../foo_tsp'])):
            self.p.remove_data_directory()

    @patch('patroni.postgresql.Postgresql._version_file_exists', Mock(return_value=True))
    def test_controldata(self):
        with patch('subprocess.check_output', Mock(return_value=0, side_effect=pg_controldata_string)):
            data = self.p.controldata()
            self.assertEqual(len(data), 50)
            self.assertEqual(data['Database cluster state'], 'shut down in recovery')
            self.assertEqual(data['wal_log_hints setting'], 'on')
            self.assertEqual(int(data['Database block size']), 8192)

        with patch('subprocess.check_output', Mock(side_effect=subprocess.CalledProcessError(1, ''))):
            self.assertEqual(self.p.controldata(), {})

    @patch('patroni.postgresql.Postgresql._version_file_exists', Mock(return_value=True))
    def test_sysid(self):
        with patch('subprocess.check_output', Mock(return_value=0, side_effect=pg_controldata_string)):
            self.assertEqual(self.p.sysid, "6200971513092291716")

    def test_pg_version(self):
        self.assertEqual(self.p.config.pg_version, 99999)  # server_version

        with patch.object(Postgresql, 'server_version', PropertyMock(side_effect=AttributeError)):
            self.assertEqual(self.p.config.pg_version, 140000)  # PG_VERSION==14, postgres --version == 12.1
            with patch('subprocess.check_output', Mock(return_value=b"postgres (PostgreSQL) 14.1")):
                self.assertEqual(self.p.config.pg_version, 140001)

            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=0)):  # no PG_VERSION
                self.assertEqual(self.p.config.pg_version, 120001)

    @patch('os.path.isfile', Mock(return_value=True))
    @patch('shutil.copy', Mock(side_effect=IOError))
    def test_save_configuration_files(self):
        self.p.config.save_configuration_files()

    @patch('os.path.isfile', Mock(side_effect=[False, True, False, True]))
    @patch('shutil.copy', Mock(side_effect=[None, IOError]))
    @patch('os.chmod', Mock())
    def test_restore_configuration_files(self):
        self.p.config.restore_configuration_files()

        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=180000)), \
                patch.object(type(self.p.config), '_configuration_to_save',
                             PropertyMock(return_value=['pg_hosts.conf'])), \
                patch('os.path.isfile', Mock(return_value=False)), \
                patch('builtins.open') as mock_open_file:
            self.p.config.restore_configuration_files()
            mock_open_file.assert_not_called()

    def test_replace_pg_hosts(self):
        self.p.config._config['pg_hosts'] = ['192.0.2.1 example.com']
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=190000)):
            self.assertTrue(self.p.config.replace_pg_hosts())
            with open(self.p.config._pg_hosts_conf) as f:
                self.assertIn('192.0.2.1 example.com', f.read())
            self.p.config.write_postgresql_conf()
            with open(self.p.config.postgresql_conf) as f:
                self.assertIn("hosts_file = '{}'".format(ConfigWriter.escape(self.p.config._pg_hosts_conf)), f.read())

            self.p.config._server_parameters['hosts_file'] = '/tmp/custom_pg_hosts.conf'
            self.assertIsNone(self.p.config.replace_pg_hosts())

        os.unlink(self.p.config._pg_hosts_conf)
        self.p.config._server_parameters.pop('hosts_file')
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=180000)):
            self.assertIsNone(self.p.config.replace_pg_hosts())
            self.assertFalse(os.path.exists(self.p.config._pg_hosts_conf))
            self.p.config.write_postgresql_conf()
            with open(self.p.config.postgresql_conf) as f:
                self.assertNotIn('hosts_file', f.read())

    def test_can_create_replica_without_replication_connection(self):
        self.p.config._config['create_replica_method'] = []
        self.assertFalse(self.p.can_create_replica_without_replication_connection(None))
        self.p.config._config['create_replica_method'] = ['wale', 'basebackup']
        self.p.config._config['wale'] = {'command': 'foo', 'no_leader': 1}
        self.assertTrue(self.p.can_create_replica_without_replication_connection(None))

    def test_replica_method_can_work_without_replication_connection(self):
        self.assertFalse(self.p.replica_method_can_work_without_replication_connection('basebackup'))
        self.assertFalse(self.p.replica_method_can_work_without_replication_connection('foobar'))
        self.p.config._config['foo'] = {'command': 'bar', 'no_leader': 1}
        self.assertTrue(self.p.replica_method_can_work_without_replication_connection('foo'))
        self.p.config._config['foo'] = {'command': 'bar'}
        self.assertFalse(self.p.replica_method_can_work_without_replication_connection('foo'))

    @patch('time.sleep', Mock())
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch('patroni.postgresql.config.logger.info')
    @patch('patroni.postgresql.config.logger.warning')
    def test_reload_config(self, mock_warning, mock_info):
        config = deepcopy(self.p.config._config)

        # Nothing changed
        self.p.reload_config(config)
        mock_info.assert_called_once_with('No PostgreSQL configuration items changed, nothing to reload.')
        mock_warning.assert_not_called()
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()

        # Ignored params changed
        config['parameters']['archive_cleanup_command'] = 'blabla'
        self.p.reload_config(config)
        mock_info.assert_called_once_with('No PostgreSQL configuration items changed, nothing to reload.')
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()

        # Handle wal_buffers
        self.p.config._config['parameters']['wal_buffers'] = '512'
        self.p.reload_config(config)
        mock_info.assert_called_once_with('No PostgreSQL configuration items changed, nothing to reload.')
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()
        config = deepcopy(self.p.config._config)

        # hba/ident/pg_hosts_changed
        config['pg_hba'] = ['']
        config['pg_ident'] = ['']
        config['pg_hosts'] = ['']
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=190000)):
            self.p.reload_config(config)
        mock_info.assert_called_once_with('Reloading PostgreSQL configuration.')
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()

        # Postmaster parameter change (pending_restart)
        init_max_worker_processes = config['parameters']['max_worker_processes']
        config['parameters']['max_worker_processes'] *= 2
        new_max_worker_processes = config['parameters']['max_worker_processes']
        # stale reason to be removed
        self.p._pending_restart_reason = CaseInsensitiveDict({'max_connections': get_param_diff('200', '100')})

        with patch.object(Postgresql, 'get_guc_value', Mock(return_value=str(new_max_worker_processes))), \
             patch('patroni.postgresql.Postgresql._query', Mock(side_effect=[
                 GET_PG_SETTINGS_RESULT, [('max_worker_processes', str(init_max_worker_processes), None, 'integer')]])):
            self.p.reload_config(config)
            self.assertEqual(mock_info.call_args_list[0][0],
                             ("Changed %s from '%s' to '%s' (restart might be required)", 'max_worker_processes',
                              str(init_max_worker_processes), config['parameters']['max_worker_processes']))
            self.assertEqual(mock_info.call_args_list[1][0], ('Reloading PostgreSQL configuration.',))
            self.assertEqual(self.p.pending_restart_reason,
                             CaseInsensitiveDict({'max_worker_processes': get_param_diff(init_max_worker_processes,
                                                                                         new_max_worker_processes)}))

        mock_info.reset_mock()

        # Reset to the initial value without restart
        config['parameters']['max_worker_processes'] = init_max_worker_processes
        self.p.reload_config(config)
        self.assertEqual(mock_info.call_args_list[0][0], ("Changed %s from '%s' to '%s'", 'max_worker_processes',
                                                          init_max_worker_processes * 2,
                                                          config['parameters']['max_worker_processes']))
        self.assertEqual(mock_info.call_args_list[1][0], ('Reloading PostgreSQL configuration.',))
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()

        # User-defined parameter changed (removed)
        config['parameters'].pop('f.oo')
        self.p.reload_config(config)
        self.assertEqual(mock_info.call_args_list[0][0], ("Changed %s from '%s' to '%s'", 'f.oo', 'bar', None))
        self.assertEqual(mock_info.call_args_list[1][0], ('Reloading PostgreSQL configuration.',))
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        mock_info.reset_mock()

        # Non-postmaster parameter change
        config['parameters']['vacuum_cost_delay'] = 2.5
        self.p.reload_config(config)
        self.assertEqual(mock_info.call_args_list[0][0],
                         ("Changed %s from '%s' to '%s'", 'vacuum_cost_delay', '200ms', 2.5))
        self.assertEqual(mock_info.call_args_list[1][0], ('Reloading PostgreSQL configuration.',))
        self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())

        config['parameters']['vacuum_cost_delay'] = 200
        mock_info.reset_mock()

        # Remove invalid parameter
        config['parameters']['invalid'] = 'value'
        self.p.reload_config(config)
        self.assertEqual(mock_warning.call_args_list[0][0],
                         ('Removing invalid parameter `%s` from postgresql.parameters', 'invalid'))
        config['parameters'].pop('invalid')

        mock_warning.reset_mock()
        mock_info.reset_mock()

        # Non-empty result (outside changes)
        with patch.object(Postgresql, 'get_guc_value', Mock(side_effect=['73', None, ''])), \
             patch('patroni.postgresql.Postgresql._query',
                   Mock(side_effect=[GET_PG_SETTINGS_RESULT, [('shared_buffers', '128MB', '8kB', 'integer')]] * 3)):
            # pg_settings shared_buffers (current value) == 128MB (16384)
            # Patroni config shared_buffers == 42MB (should not end up in the restart reason diff)
            # get_guc_value (will be used after restart) == 73 (584kB)
            config['parameters']['shared_buffers'] = '42MB'
            self.p.reload_config(config, True)
            self.assertEqual(mock_info.call_args_list[0][0],
                             ("Changed %s from '%s' to '%s' (restart might be required)",
                              'shared_buffers', '128MB', '42MB'))
            self.assertEqual(mock_info.call_args_list[1][0], ('Reloading PostgreSQL configuration.',))
            self.assertEqual(mock_info.call_args_list[2][0], ("PostgreSQL configuration parameters requiring restart"
                                                              " (%s) seem to be changed bypassing Patroni config."
                                                              " Setting 'Pending restart' flag", 'shared_buffers'))
            self.assertEqual(self.p.pending_restart_reason,
                             CaseInsensitiveDict({'shared_buffers': get_param_diff('128MB', '584kB')}))

            self.p.reload_config(config, True)
            self.assertEqual(self.p.pending_restart_reason,
                             CaseInsensitiveDict({'shared_buffers': get_param_diff('128MB', '?')}))

            self.p.reload_config(config, True)
            self.assertEqual(self.p.pending_restart_reason,
                             CaseInsensitiveDict({'shared_buffers': get_param_diff('128MB', '')}))

        # Exception while querying pending_restart parameters
        with patch('patroni.postgresql.Postgresql._query', Mock(side_effect=[GET_PG_SETTINGS_RESULT, Exception])):
            # Invalid values, just to increase silly coverage in postgresql.validator.
            # One day we will have proper tests there.
            config['parameters']['autovacuum'] = 'o'  # Bool.transform()
            config['parameters']['vacuum_cost_limit'] = 'smth'  # Number.transform()
            self.p.reload_config(config, True)
            self.assertEqual(mock_warning.call_args_list[-1][0][0], 'Exception %r when running query')

    def test_resolve_connection_addresses(self):
        self.p.config._config['use_unix_socket'] = self.p.config._config['use_unix_socket_repl'] = True
        self.p.config.resolve_connection_addresses()
        self.assertEqual(self.p.config.local_replication_address, {'host': '/tmp', 'port': '5432'})
        # a Windows socket directory with a drive letter, as libpq accepts it there
        with patch('os.path.isabs', ntpath.isabs):
            self.p.config._server_parameters['unix_socket_directories'] = 'C:/pgsock'
            self.p.config.resolve_connection_addresses()
            self.assertEqual(self.p.config.local_replication_address, {'host': 'C:/pgsock', 'port': '5432'})
            # but not with PostgreSQL 12 and older on Windows, which have no unix sockets there: fall back to TCP
            with patch('os.name', 'nt'), patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000)):
                self.p.config.resolve_connection_addresses()
                tcp_local_address = self.p.config._get_tcp_local_address()
            self.assertEqual(self.p.config.local_replication_address, {'host': tcp_local_address, 'port': '5432'})
        # the same for a directory without a drive letter
        self.p.config._server_parameters['unix_socket_directories'] = '/pgsock'
        with patch('os.name', 'nt'), patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000)):
            self.p.config.resolve_connection_addresses()
        self.assertEqual(self.p.config.local_replication_address, {'host': tcp_local_address, 'port': '5432'})
        self.p.config._server_parameters.pop('unix_socket_directories')
        self.p.config.resolve_connection_addresses()
        self.assertEqual(self.p.connection_pool.conn_kwargs,
                         {'connect_timeout': 3, 'dbname': 'postgres', 'fallback_application_name': 'Patroni',
                          'options': '-c statement_timeout=2000 -c pg_stat_statements.track=none',
                          'password': 'test', 'port': '5432', 'user': 'foo'})

    def test__get_unix_local_address(self):
        get = self.p.config._get_unix_local_address
        self.assertEqual(get('/tmp'), '/tmp')
        self.assertEqual(get('relative, /var/run/postgresql'), '/var/run/postgresql')
        self.assertEqual(get('relative'), '')  # only an absolute path can be used, so fall back to TCP
        with patch('os.path.isabs', ntpath.isabs):  # what Windows accepts as an absolute path
            self.assertEqual(get('C:/pgsock'), 'C:/pgsock')
            self.assertEqual(get('relative, C:\\pgsock'), 'C:\\pgsock')
            self.assertEqual(get('/tmp'), '/tmp')
            self.assertEqual(get('C:pgsock'), '')  # relative to the current directory of drive C:

    @patch.object(Bootstrap, 'running_custom_bootstrap', PropertyMock(return_value=True))
    def test_replace_pg_hba_custom_bootstrap_on_windows(self):
        with patch('os.name', 'nt'), patch('os.path.isabs', ntpath.isabs), \
                patch.object(ConfigWriter, 'writeline') as mock_writeline, \
                patch('patroni.postgresql.config.getaddrinfo',
                      Mock(return_value=[(0, 0, 0, '', ('127.0.0.1', 5432))])) as mock_getaddrinfo:
            # PostgreSQL 13+ on Windows: a socket directory gets local rules, and isn't resolved as a host name
            self.p.config.local_replication_address = {'host': 'C:/pgsock', 'port': '5432'}
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=130000)):
                self.p.config.replace_pg_hba()
            mock_getaddrinfo.assert_not_called()
            self.assertTrue(mock_writeline.call_args[0][0].startswith('local\t'))
            # PostgreSQL 12 and older on Windows: no unix sockets, so only the TCP address gets rules
            mock_writeline.reset_mock()
            self.p.config.local_replication_address = {'host': '127.0.0.1', 'port': '5432'}
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000)):
                self.p.config.replace_pg_hba()
            self.assertEqual([c[0][0].split('\t')[0] for c in mock_writeline.call_args_list
                              if not c[0][0].startswith('#')], ['host'])  # the header aside

    @patch.object(Postgresql, '_version_file_exists', Mock(return_value=True))
    def test_get_major_version(self):
        with patch('builtins.open', mock_open(read_data='9.4')):
            self.assertEqual(self.p.get_major_version(), 90400)
        with patch('builtins.open', Mock(side_effect=Exception)):
            self.assertEqual(self.p.get_major_version(), 0)

    def test_postmaster_start_time(self):
        now = datetime.datetime.now()
        with patch.object(MockCursor, "fetchall", Mock(return_value=[(now, True, '', '', '', '', False)])):
            self.assertEqual(self.p.postmaster_start_time(), now.isoformat(sep=' '))
            t = Thread(target=self.p.postmaster_start_time)
            t.start()
            t.join()

        with patch.object(MockCursor, "execute", side_effect=psycopg.Error):
            self.assertIsNone(self.p.postmaster_start_time())

    def test_check_for_startup(self):
        with patch('subprocess.call', return_value=0):
            self.p._state = PostgresqlState.STARTING
            self.assertFalse(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.RUNNING)

        with patch('subprocess.call', return_value=1):
            self.p._state = PostgresqlState.STARTING
            self.assertTrue(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.STARTING)

        with patch('subprocess.call', return_value=2):
            self.p._state = PostgresqlState.STARTING
            self.assertFalse(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.START_FAILED)

        with patch('subprocess.call', return_value=0):
            self.p._state = PostgresqlState.RUNNING
            self.assertFalse(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.RUNNING)

        with patch('subprocess.call', return_value=127):
            self.p._state = PostgresqlState.RUNNING
            self.assertFalse(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.RUNNING)

            self.p._state = PostgresqlState.STARTING
            self.assertFalse(self.p.check_for_startup())
            self.assertEqual(self.p.state, PostgresqlState.RUNNING)

    def test_wait_for_startup(self):
        state = {'sleeps': 0, 'num_rejects': 0, 'final_return': 0}
        self.__thread_ident = current_thread().ident

        def increment_sleeps(*args):
            if current_thread().ident == self.__thread_ident:
                print("Sleep")
                state['sleeps'] += 1

        def isready_return(*args):
            ret = 1 if state['sleeps'] < state['num_rejects'] else state['final_return']
            print("Isready {0} {1}".format(ret, state))
            return ret

        def time_in_state(*args):
            return state['sleeps']

        with patch('subprocess.call', side_effect=isready_return):
            with patch('time.sleep', side_effect=increment_sleeps):
                self.p.time_in_state = Mock(side_effect=time_in_state)

                self.p._state = PostgresqlState.STOPPED
                self.assertTrue(self.p.wait_for_startup())
                self.assertEqual(state['sleeps'], 0)

                self.p._state = PostgresqlState.STARTING
                state['num_rejects'] = 5
                self.assertTrue(self.p.wait_for_startup())
                self.assertEqual(state['sleeps'], 5)

                self.p._state = PostgresqlState.STARTING
                state['sleeps'] = 0
                state['final_return'] = 2
                self.assertFalse(self.p.wait_for_startup())

                self.p._state = PostgresqlState.STARTING
                state['sleeps'] = 0
                state['final_return'] = 0
                self.assertFalse(self.p.wait_for_startup(timeout=2))
                self.assertEqual(state['sleeps'], 3)

        with patch.object(Postgresql, 'check_startup_state_changed', Mock(return_value=False)):
            self.p.cancellable.cancel()
            self.p._state = PostgresqlState.STARTING
            self.assertIsNone(self.p.wait_for_startup())

    def test_get_server_parameters(self):
        config = {'parameters': {'wal_level': 'hot_standby', 'max_prepared_transactions': 100}, 'listen': '0'}
        with patch.object(global_config.__class__, 'is_synchronous_mode', PropertyMock(return_value=True)):
            self.p.config.get_server_parameters(config)
            with patch.object(global_config.__class__, 'is_synchronous_mode_strict', PropertyMock(return_value=True)):
                self.p.config.get_server_parameters(config)
                self.p.config.set_synchronous_standby_names('foo')
                self.assertTrue(repr(self.p.config.get_server_parameters(config)).startswith('<CaseInsensitiveDict'))

        # PG17+ with manage_synchronized_standby_slots: cached _server_parameters value must
        # be preserved (i.e. written back) so subsequent reload_config() doesn't reset it.
        self.p._major_version = 170000
        with patch.object(global_config.__class__, 'manage_synchronized_standby_slots_enabled',
                          PropertyMock(return_value=True)):
            # Value cached -> preserved as-is.
            self.p.config._server_parameters['synchronized_standby_slots'] = 'dyn_slot_a,dyn_slot_b'
            params = self.p.config.get_server_parameters(config)
            self.assertEqual(params.get('synchronized_standby_slots'), 'dyn_slot_a,dyn_slot_b')

            # Value cleared -> parameter removed even if present in user config.
            self.p.config._server_parameters.pop('synchronized_standby_slots', None)
            config_with_user_value = {'parameters': {**config['parameters'],
                                                     'synchronized_standby_slots': 'user_slot'},
                                      'listen': '0'}
            params = self.p.config.get_server_parameters(config_with_user_value)
            self.assertNotIn('synchronized_standby_slots', params)

    def test_get_server_parameters_max_locks_per_transaction(self):
        config = {'parameters': Config.get_default_config()['postgresql']['parameters'], 'listen': '0'}
        self.p._major_version = 180000
        self.assertEqual(self.p.config.get_server_parameters(config)['max_locks_per_transaction'], 64)
        self.p._major_version = 190000
        self.assertEqual(self.p.config.get_server_parameters(config)['max_locks_per_transaction'], 128)
        # explicitly configured value is used as is
        config['parameters']['max_locks_per_transaction'] = 64
        self.assertEqual(self.p.config.get_server_parameters(config)['max_locks_per_transaction'], 64)

    @patch('time.sleep', Mock())
    def test__wait_for_connection_close(self):
        mock_postmaster = MockPostmaster()
        with patch.object(Postgresql, 'is_running', Mock(return_value=mock_postmaster)):
            mock_postmaster.is_running.side_effect = [True, False, False]
            mock_callback = Mock()
            self.p.stop(on_safepoint=mock_callback)

            mock_postmaster.is_running.side_effect = [True, False, False]
            with patch.object(MockCursor, "execute", Mock(side_effect=psycopg.Error)):
                self.p.stop(on_safepoint=mock_callback)

    def test_terminate_starting_postmaster(self):
        mock_postmaster = MockPostmaster()
        self.p.terminate_starting_postmaster(mock_postmaster)
        mock_postmaster.signal_stop.assert_called()
        mock_postmaster.wait.assert_called()

    def test_replica_cached_timeline(self):
        self.assertEqual(self.p.replica_cached_timeline(2), 3)
        self.p._major_version = 190000
        with patch.object(Postgresql, '_query', Mock(side_effect=[[(4,)], PostgresConnectionException('')])):
            self.assertEqual(self.p.replica_cached_timeline(2), 4)
            self.assertIsNone(self.p.replica_cached_timeline(2))

    def test_get_primary_timeline(self):
        self.assertEqual(self.p.get_primary_timeline(), 1)

    @patch.object(Postgresql, 'get_postgres_role_from_data_directory',
                  Mock(return_value=PostgresqlRole.REPLICA))
    @patch.object(Postgresql, 'is_running', Mock(return_value=False))
    @patch.object(Bootstrap, 'running_custom_bootstrap', PropertyMock(return_value=True))
    @patch('patroni.postgresql.config.logger')
    def test_effective_configuration(self, mock_logger):
        controldata = {'max_connections setting': '100', 'max_worker_processes setting': '8',
                       'max_locks_per_xact setting': '64', 'max_wal_senders setting': 5}

        with patch.object(Postgresql, 'controldata', Mock(return_value=controldata)), \
             patch.object(Bootstrap, 'keep_existing_recovery_conf', PropertyMock(return_value=True)):
            self.p.cancellable.cancel()
            self.assertFalse(self.p.start())
            self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict())
            mock_logger.warning.assert_called_once()
            self.assertEqual(mock_logger.warning.call_args[0],
                             ('%s is missing from pg_controldata output', 'max_prepared_xacts setting'))

        mock_logger.reset_mock()
        controldata['max_prepared_xacts setting'] = 0
        controldata['max_wal_senders setting'] *= 2

        with patch.object(Postgresql, 'controldata', Mock(return_value=controldata)):
            self.p.config.write_recovery_conf({'pause_at_recovery_target': 'false'})
            self.assertFalse(self.p.start())
            mock_logger.warning.assert_not_called()
            self.assertEqual(self.p.pending_restart_reason, CaseInsensitiveDict({
                'max_wal_senders': get_param_diff('10', '5')
            }))
            mock_logger.info.assert_called_once()
            self.assertEqual(mock_logger.info.call_args[0],
                             ("%s value in pg_controldata: %d, in the global configuration: %d."
                              " pg_controldata value will be used. Setting 'Pending restart' flag",
                              'max_wal_senders', 10, 5))

    @patch('os.path.exists', Mock(return_value=True))
    @patch('os.path.isfile', Mock(return_value=False))
    def test_pgpass_is_dir(self):
        self.assertRaises(PatroniException, self.setUp)

    @patch.object(Postgresql, '_query', Mock(side_effect=RetryFailedError('')))
    def test_received_timeline(self):
        self.p.set_role(PostgresqlRole.STANDBY_LEADER)
        self.p.reset_cluster_info_state(None)
        self.assertRaises(PostgresConnectionException, self.p.received_timeline)

    def test__write_recovery_params(self):
        for value in ('false', 'f'):
            mock_fd = Mock()
            self.p.config._write_recovery_params(mock_fd, {'pause_at_recovery_target': value})
            mock_fd.write_param.assert_called_once_with('recovery_target_action', 'promote')
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=90400)):
            self.p.config._write_recovery_params(Mock(), {'recovery_target_action': 'PROMOTE'})

    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch.object(Postgresql, 'reload', Mock())
    @patch.object(ConfigHandler, 'write_postgresql_conf', Mock())
    def test_set_enforce_hot_standby_feedback(self):
        server_parameters = self.p.config._server_parameters
        server_parameters['work_mem'] = '7MB'  # the current value, it isn't known to the configuration
        self.assertNotIn('hot_standby_feedback', server_parameters)
        self.p.set_enforce_hot_standby_feedback(True)
        self.assertEqual(server_parameters['hot_standby_feedback'], 'on')
        self.assertEqual(server_parameters['work_mem'], '7MB')
        self.p.set_enforce_hot_standby_feedback(False)
        self.assertNotIn('hot_standby_feedback', server_parameters)

        # the configured value is restored when enforcement is disabled
        with patch.dict(self.p.config._config['parameters'], {'hot_standby_feedback': 'off'}):
            self.p.set_enforce_hot_standby_feedback(True)
            self.assertEqual(server_parameters['hot_standby_feedback'], 'on')
            self.p.set_enforce_hot_standby_feedback(False)
            self.assertEqual(server_parameters['hot_standby_feedback'], 'off')

    @patch.object(ConfigHandler, 'write_postgresql_conf')
    def test_reload_config_enforced_hot_standby_feedback(self, mock_write_conf):
        self.p.set_state(PostgresqlState.RUNNING)
        self.p.config._server_parameters['hot_standby_feedback'] = 'on'  # the current value after joining
        settings = CaseInsensitiveDict({name: (name, value, None, 'string', 'sighup')
                                        for name, value in self.p.config._server_parameters.items()})
        self.p.set_enforce_hot_standby_feedback(True)
        mock_write_conf.reset_mock()
        with patch.object(ConfigHandler, '_get_pg_settings', Mock(return_value=settings)), \
                patch('patroni.postgresql.config.logger.info') as mock_info:
            self.p.config.reload_config(self.p.config._config)
        mock_info.assert_called_once_with('No PostgreSQL configuration items changed, nothing to reload.')
        mock_write_conf.assert_not_called()

    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=140000))
    @patch.object(Postgresql, '_cluster_info_state_get', Mock(return_value=True))
    def test_handle_parameter_change(self):
        self.p.handle_parameter_change()

    @patch('patroni.postgresql.validator.logger.warning')
    def test_transform_postgresql_parameter_value(self, mock_warning):
        not_none_values = (
            ('foo.bar', 'foo', 160003),  # name, value, version
            ("allow_in_place_tablespaces", 'true', 130008),
            ("restrict_nonsystem_relation_kind", 'view', 160005),
            ('fork_specific_param', 'no_validation_file', 170001),
            ('compute_query_id', 'regress', 140003),
            ('debug_logical_replication_streaming', 'immediate', 160000),
            ('autovacuum', 'f', 140003),
        )
        for i in not_none_values:
            self.assertIsNotNone(
                transform_postgresql_parameter_value(i[2], i[0], i[1], mock_available_gucs.return_value)
            )

        # the lowest value of maintenance_work_mem is 64kB since PostgreSQL 17 and 1MB before
        for version, value in ((160000, 1024), (170000, '512kB')):
            self.assertEqual(transform_postgresql_parameter_value(version, 'maintenance_work_mem', '512kB',
                                                                  mock_available_gucs.return_value), value)
        mock_warning.reset_mock()

        none_values = (
            ("archive_cleanup_command", 'foo', 160003, False),  # name, value, version, unexpected param
            ("allow_in_place_tablespaces", 'true', 130005, True),
            ("restrict_nonsystem_relation_kind", 'view', 160001, True),
            ('compute_query_id', 'regress', 140002, False),
            ('compute_query_id', 'f', 140003, False),  # enum parameters don't accept prefixes of boolean values
            ('autovacuum', 'o', 140003, False),
            ('debug_logical_replication_streaming', 'immediate', 150000, True),
            ('logical_replication_mode', 'immediate', 160000, True),
        )
        for i in none_values:
            self.assertIsNone(
                transform_postgresql_parameter_value(i[2], i[0], i[1], mock_available_gucs.return_value)
            )
            if i[3]:
                mock_warning.assert_called_once_with(
                    'Removing unexpected parameter=%s value=%s from the config', i[0], i[1])
            mock_warning.reset_mock()

    @patch('patroni.postgresql.validator.logger.warning')
    def test_transform_parameter_value_with_newline(self, mock_warning):
        gucs = mock_available_gucs.return_value
        # a parameter with a validator, a parameter without a validator, an extension parameter
        for name in ('archive_command', 'fork_specific_param', 'foo.bar'):
            for value in ('cp %p /archive/%f\n', 'a\nb'):
                self.assertIsNone(transform_postgresql_parameter_value(170000, name, value, gucs))
                mock_warning.assert_called_once_with(
                    'Removing parameter=%s from the config because its value contains a newline', name)
                mock_warning.reset_mock()
        # recovery parameters, written to postgresql.conf or to recovery.conf
        for version in (170000, 110000):
            self.assertIsNone(transform_recovery_parameter_value(version, 'restore_command', 'cp %f %p\n', gucs))
            mock_warning.assert_called_once()
            mock_warning.reset_mock()
        # a carriage return is allowed
        self.assertEqual(transform_postgresql_parameter_value(170000, 'archive_command', 'a\rb', gucs), 'a\rb')
        self.assertEqual(transform_recovery_parameter_value(170000, 'restore_command', 'a\rb', gucs), 'a\rb')
        mock_warning.assert_not_called()

    def test_validator_factory(self):
        # validator with no type
        validator = {
            'version_from': 90300,
            'version_till': None,
        }
        with self.assertRaises(ValidatorFactoryNoType) as e:
            ValidatorFactory(validator)
        self.assertEqual(str(e.exception), 'Validator contains no type.')

        # validator with invalid type
        validator = {
            'type': 'Random',
            'version_from': 90300,
            'version_till': None,
        }
        with self.assertRaises(ValidatorFactoryInvalidType) as e:
            ValidatorFactory(validator)
        self.assertEqual(str(e.exception), f'Unexpected validator type: `{validator["type"]}`.')

        # validator with missing attributes
        validator = {
            'type': 'Integer',
            'version_from': 90300,
            'min_val': 0,
        }
        with self.assertRaises(ValidatorFactoryInvalidSpec) as e:
            ValidatorFactory(validator)
        type_ = validator.pop('type')
        self.assertRegex(
            str(e.exception),
            rf"Failed to parse `{type_}` validator \(`{validator}`\): `(Number\.)?__init__\(\) missing 1 "
            "required keyword-only argument: 'max_val'`."
        )

        # valid validators
        # Bool
        validator = {
            'type': 'Bool',
            'version_from': 90300,
            'version_till': None,
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, Bool)
        self.assertEqual(
            ret.__dict__,
            Bool(version_from=validator['version_from'], version_till=validator['version_till']).__dict__,
        )

        # Integer
        validator = {
            'type': 'Integer',
            'version_from': 90300,
            'version_till': None,
            'min_val': 1,
            'max_val': 100,
            'unit': None,
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, Integer)
        self.assertEqual(
            ret.__dict__,
            Integer(version_from=validator['version_from'], version_till=validator['version_till'],
                    min_val=validator['min_val'], max_val=validator['max_val'], unit=validator['unit']).__dict__,
        )

        # Real
        validator = {
            'type': 'Real',
            'version_from': 90300,
            'version_till': None,
            'min_val': 1.0,
            'max_val': 100.0,
            'unit': None,
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, Real)
        self.assertEqual(
            ret.__dict__,
            Real(version_from=validator['version_from'], version_till=validator['version_till'],
                 min_val=validator['min_val'], max_val=validator['max_val'], unit=validator['unit']).__dict__,
        )

        # Enum
        validator = {
            'type': 'Enum',
            'version_from': 90300,
            'version_till': None,
            'possible_values': ('abc', 'def'),
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, Enum)
        self.assertEqual(
            ret.__dict__,
            Enum(version_from=validator['version_from'], version_till=validator['version_till'],
                 possible_values=validator['possible_values']).__dict__,
        )

        # EnumBool
        validator = {
            'type': 'EnumBool',
            'version_from': 90300,
            'version_till': None,
            'possible_values': ('abc', 'def'),
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, EnumBool)
        self.assertEqual(
            ret.__dict__,
            EnumBool(version_from=validator['version_from'], version_till=validator['version_till'],
                     possible_values=validator['possible_values']).__dict__,
        )

        # String
        validator = {
            'type': 'String',
            'version_from': 90300,
            'version_till': None,
        }
        ret = ValidatorFactory(validator)
        self.assertIsInstance(ret, String)
        self.assertEqual(
            ret.__dict__,
            String(version_from=validator['version_from'], version_till=validator['version_till']).__dict__,
        )

    def test__get_postgres_guc_validators(self):
        # normal run
        parameter = 'my_parameter'

        config = {
            parameter: [{
                'type': 'Bool',
                'version_from': 90300,
                'version_till': 90500,
            }, {
                'type': 'EnumBool',
                'version_from': 90500,
                'version_till': 90600,
                'possible_values': [
                    'always',
                ],
            }]
        }
        ret = _get_postgres_guc_validators(config, parameter)
        self.assertIsInstance(ret, tuple)
        self.assertEqual(len(ret), 2)
        self.assertIsInstance(ret[0], Bool)
        self.assertIsInstance(ret[1], EnumBool)

        # log exceptions
        del config[parameter][0]['type']

        with patch('patroni.postgresql.validator.logger.warning') as mock_logger:
            ret = _get_postgres_guc_validators(config, parameter)
            self.assertIsInstance(ret, tuple)
            self.assertEqual(len(ret), 1)
            self.assertIsInstance(ret[0], EnumBool)

            mock_logger.assert_called_once()
            mock_call = mock_logger.call_args[0]
            self.assertEqual(mock_call[0], 'Faced an issue while parsing a validator for parameter `%s`: `%r`')
            self.assertEqual(mock_call[1], parameter)
            self.assertIsInstance(mock_call[2], ValidatorFactoryNoType)

    def test__read_postgres_gucs_validators_file(self):
        # raise exception
        with self.assertRaises(InvalidGucValidatorsFile) as exc:
            _read_postgres_gucs_validators_file(Path('random_file.yaml'))
        self.assertEqual(
            str(exc.exception),
            "Unexpected issue while reading parameters file `random_file.yaml`: `[Errno 2] No such file or directory: "
            "'random_file.yaml'`."
        )

    def test__load_postgres_gucs_validators(self):
        # log messages
        file1_attrs = {'is_file.return_value': True, 'is_dir.return_value': False}
        file1_mock = MagicMock(**file1_attrs)
        file1_mock.name = '__init__.py'
        file2_attrs = {'is_file.return_value': False, 'is_dir.return_value': True,
                       'iterdir.side_effect': PermissionError(13, 'Permission denied')}
        file2_mock = MagicMock(**file2_attrs)
        file2_mock.name = '__pycache__'
        file3_attrs = {'is_file.return_value': True, 'is_dir.return_value': False}
        file3_mock = MagicMock(**file3_attrs)
        file3_mock.name = file3_mock.__str__.return_value = 'random.yaml'
        file3_mock.open.side_effect = FileNotFoundError('[Errno 2] No such file or directory: random.yaml')
        file4_attrs = {'is_file.return_value': True, 'is_dir.return_value': False}
        file4_mock = MagicMock(**file4_attrs)
        file4_mock.name = 'file.txt'
        dir_attrs = {'name': 'available_parameters', 'is_file.return_value': False, 'is_dir.return_value': True}
        dir_mock = MagicMock(**dir_attrs)
        dir_mock.iterdir.return_value = [file1_mock, file2_mock, file3_mock, file4_mock]
        with patch('patroni.postgresql.available_parameters.conf_dir', dir_mock), \
             patch('patroni.postgresql.available_parameters.logger.debug') as mock_debug, \
             patch('patroni.postgresql.available_parameters.logger.info') as mock_info, \
             patch('patroni.postgresql.validator.logger.warning') as mock_warning:
            _load_postgres_gucs_validators()
            self.assertEqual(mock_debug.call_args[0][0], "Can't list directory %s: %r")
            mock_info.assert_called_once_with('Ignored a non-YAML file found under `%s` '
                                              'directory: `%s`.', 'available_parameters', file4_mock)
            mock_warning.assert_called_once()
            self.assertIn(
                "Unexpected issue while reading parameters file `random.yaml`: `[Errno 2] No such file or "
                "directory:", mock_warning.call_args[0][0]
            )

    @patch('os.chmod')
    @patch('os.stat')
    @patch('os.umask')
    def test_set_file_permissions(self, mock_umask, mock_stat, mock_chmod):
        pg_conf = os.path.join(self.p.data_dir, 'postgresql.conf')
        mock_stat.return_value.st_mode = stat.S_IRWXU | stat.S_IRGRP | stat.S_IXGRP   # MODE_GROUP
        self.p.config.set_file_permissions(pg_conf)
        mock_chmod.assert_called_with(pg_conf, stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP)

        pg_conf = os.path.join(os.path.abspath(os.sep) + 'tmp', 'postgresql.conf')
        self.p.config.set_file_permissions(pg_conf)
        mock_chmod.assert_called_with(pg_conf, 0o666 & ~pg_perm.orig_umask)

    @patch.object(Postgresql, '_query', Mock(side_effect=psycopg.OperationalError))
    def test__cluster_info_state_get(self):
        self.p.set_role(PostgresqlRole.STANDBY_LEADER)
        with patch.object(psycopg.OperationalError, 'diag') as mock_diag:
            type(mock_diag).sqlstate = PropertyMock(return_value='57014')  # QueryCanceled
            self.p.reset_cluster_info_state(None)
            self.assertRaises(PostgresConnectionException, self.p.received_timeline)
            type(mock_diag).sqlstate = PropertyMock(return_value='54023')  # TooManyArguments
            self.p.reset_cluster_info_state(None)
            self.assertRaises(psycopg.OperationalError, self.p.received_timeline)


@patch('subprocess.call', Mock(return_value=0))
@patch('patroni.psycopg.connect', psycopg_connect)
class TestPostgresql2(BaseTestPostgresql):

    @patch('subprocess.call', Mock(return_value=0))
    @patch('subprocess.check_output', Mock(return_value=b'postgres (PostgreSQL) 19.0'))
    @patch('os.rename', Mock())
    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    def setUp(self):
        super(TestPostgresql2, self).setUp()

    @patch('subprocess.check_output', Mock(return_value='\n'.join(mock_available_gucs.return_value).encode('utf-8')))
    def test_available_gucs(self):
        gucs = self.p.available_gucs
        self.assertIsInstance(gucs, CaseInsensitiveSet)
        self.assertEqual(gucs, mock_available_gucs.return_value)

    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch('patroni.postgresql.config.get_postgres_version', Mock(return_value='14.0'))
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    def test_join_running_postgres(self):
        # config files are written after the first HA loop
        with patch.object(ConfigHandler, 'replace_pg_hba') as mock_replace_pg_hba, \
                patch.object(ConfigHandler, 'write_postgresql_conf') as mock_write_conf:
            p = Postgresql(self.p.config._config, get_mpp({}))
        self.assertEqual(p.state, PostgresqlState.RUNNING)
        mock_replace_pg_hba.assert_not_called()
        mock_write_conf.assert_not_called()

    @patch('patroni.postgresql.CallbackExecutor', Mock())
    @patch('patroni.postgresql.config.get_postgres_version', Mock(return_value='14.0'))
    @patch.object(Postgresql, 'get_major_version', Mock(return_value=140000))
    @patch.object(Postgresql, 'is_running', Mock(return_value=True))
    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, 'reload', Mock())
    @patch.object(ConfigHandler, 'write_postgresql_conf')
    def test_join_starting_standby(self, mock_write_conf):
        with patch.object(Postgresql, 'pg_isready', Mock(return_value=PgIsReadyStatus.REJECT)):
            p = Postgresql(self.p.config._config, get_mpp({}))
        self.assertEqual(p.state, PostgresqlState.STARTING)
        self.assertFalse(p.config.recovery_params_known)

        # postgresql.conf isn't written without recovery parameters
        p.set_enforce_hot_standby_feedback(True)
        self.assertTrue(p.enforce_hot_standby_feedback)
        mock_write_conf.assert_not_called()

        # current parameters are loaded when startup is finished
        with patch.object(Postgresql, 'pg_isready', Mock(return_value=PgIsReadyStatus.RUNNING)):
            self.assertFalse(p.check_for_startup())
        self.assertTrue(p.config.recovery_params_known)
        p.set_enforce_hot_standby_feedback(False)
        mock_write_conf.assert_called_once()

        # current parameters are already known when Postgres is started by Patroni
        p.set_state(PostgresqlState.STARTING)
        p._Postgresql__cb_pending = CallbackAction.ON_START
        with patch.object(ConfigHandler, 'load_current_server_parameters') as mock_load:
            self.assertFalse(p.check_for_startup())
            mock_load.assert_not_called()

    def test_primary_conninfo_application_name(self):
        local_member = Member(0, 'primary', 1, {'conn_url': 'postgres://replicator@127.0.0.1/postgres'})
        params = self.p.config.primary_conninfo_params(local_member)
        self.assertEqual(params['application_name'], self.p.name)

        remote_member = RemoteMember('remote', {'conn_kwargs': {'host': 'remote.example'}})
        params = self.p.config.primary_conninfo_params(remote_member)
        self.assertEqual(params['application_name'], self.p.name)

        remote_member = RemoteMember('remote', {'application_name': 'standby_cluster',
                                                'conn_kwargs': {'host': 'remote.example'}})
        params = self.p.config.primary_conninfo_params(remote_member)
        self.assertEqual(params['application_name'], 'standby_cluster')

        # empty values are dropped, defaults still apply
        conn_kwargs = {'host': 'remote.example', 'sslmode': '', 'sslrootcert': ''}
        remote_member = RemoteMember('remote', {'conn_kwargs': conn_kwargs})
        params = self.p.config.primary_conninfo_params(remote_member)
        self.assertNotIn('sslrootcert', params)
        self.assertEqual(params['sslmode'], 'prefer')

    def test_cluster_info_query(self):
        self.assertIn('diff(pg_catalog.pg_current_wal_flush_lsn(', self.p.cluster_info_query)
        self.assertIn('WHERE NOT temporary', self.p.cluster_info_query)
        self.assertNotIn('(NOT failover OR NOT synced)', self.p.cluster_info_query)
        self.p._major_version = 90600
        self.assertIn('diff(pg_catalog.pg_current_xlog_flush_location(', self.p.cluster_info_query)
        self.assertNotIn('WHERE NOT temporary', self.p.cluster_info_query)
        self.p._major_version = 90500
        self.assertIn('diff(pg_catalog.pg_current_xlog_location(', self.p.cluster_info_query)
        self.assertNotIn('WHERE NOT temporary', self.p.cluster_info_query)
        self.p._major_version = 180000
        self.assertIn('WHERE NOT temporary AND (NOT failover OR NOT synced)', self.p.cluster_info_query)
        self.p.set_role(PostgresqlRole.STANDBY_LEADER)
        self.assertIn('_replay_paused(), timeline_id, CASE', self.p.cluster_info_query)
        self.p._major_version = 190000
        self.assertIn('_replay_paused(), last_replayed_tli, CASE', self.p.cluster_info_query)
        self.assertTrue(self.p.cluster_info_query.endswith('_wal_receiver(), pg_catalog.pg_stat_get_recovery()'))

    @patch.object(Postgresql, 'is_primary', Mock(return_value=False))
    @patch.object(Postgresql, '_query', Mock(return_value=[('primary_conninfo', 'host=a port=5433 passfile=/blabla')]))
    def test_load_current_server_parameters(self):
        keep_values = {name: self.p.config._server_parameters[name]
                       for name, value in self.p.config.CMDLINE_OPTIONS.items() if value[1] == _false_validator}
        self.p.config.load_current_server_parameters()
        self.assertTrue(all(self.p.config._server_parameters[name] == value for name, value in keep_values.items()))
        self.assertEqual(dict(self.p.config._recovery_params),
                         {'primary_conninfo': {'host': 'a', 'port': '5433', 'passfile': '/blabla', 'sslmode': 'prefer',
                          'gssencmode': 'prefer', 'channel_binding': 'prefer', 'sslnegotiation': 'postgres'}})

        # values of parameters defined by Patroni aren't loaded, even if they are missing in the configuration
        del self.p.config._server_parameters['cluster_name']
        with patch.object(Postgresql, 'query', Mock(return_value=[('work_mem', '4MB')])):
            self.p.config.load_current_server_parameters()
        self.assertEqual({'work_mem', 'listen_addresses', 'port'}, set(self.p.config._server_parameters))

    def test_format_dsn(self):
        params = {'host': '1', 'port': 2, 'target_session_attrs': 'read-write', 'gssencmode': 'prefer',
                  'channel_binding': 'prefer', 'sslpassword': 'pwd', 'sslcrldir': '/', 'sslnegotiation': 'postgres',
                  'tcp_user_timeout': 30000}
        self.p._major_version = 90600
        self.assertEqual(self.p.config.format_dsn(params), 'host=1 port=2')
        self.p._major_version = 100000
        self.assertEqual(self.p.config.format_dsn(params), 'host=1 port=2 target_session_attrs=read-write')
        self.p._major_version = 120000
        self.assertEqual(self.p.config.format_dsn(params),
                         'host=1 port=2 gssencmode=prefer target_session_attrs=read-write tcp_user_timeout=30000')
        self.p._major_version = 130000
        self.assertEqual(self.p.config.format_dsn(params),
                         'host=1 port=2 sslpassword=pwd gssencmode=prefer '
                         'channel_binding=prefer target_session_attrs=read-write tcp_user_timeout=30000')
        self.p._major_version = 140000
        self.assertEqual(self.p.config.format_dsn(params),
                         'host=1 port=2 sslpassword=pwd sslcrldir=/ gssencmode=prefer '
                         'channel_binding=prefer target_session_attrs=read-write tcp_user_timeout=30000')
        self.p._major_version = 170000
        self.assertEqual(self.p.config.format_dsn(params),
                         'host=1 port=2 sslpassword=pwd sslcrldir=/ gssencmode=prefer channel_binding=prefer '
                         'target_session_attrs=read-write sslnegotiation=postgres tcp_user_timeout=30000')

        # values that need to be escaped, the result must be the same after parsing; empty values are skipped
        self.p._major_version = 90600
        params = {'user': "it's", 'password': '', 'host': '1', 'sslcert': 'a b',
                  'sslkey': 'a\tb\nc\r', 'sslcrl': 'a\\b'}
        dsn = self.p.config.format_dsn(params)
        self.assertEqual(dsn, "user=it\\'s host=1 sslcert=a\\ b sslkey=a\\\tb\\\nc\\\r sslcrl=a\\\\b")
        del params['password']
        self.assertEqual(_conninfo_dsn_parse(dsn), params)

    def test_keepalive_params(self):
        self.p.config._config.update(ttl=60, loop_wait=5, retry_timeout=10)
        keepalives = 'keepalives_idle=15 keepalives_interval=15 keepalives_count=3'
        self.p._major_version = 110000
        self.assertEqual(self.p.config.format_dsn(self.p.config.keepalive_params), keepalives)
        self.p._major_version = 120000
        self.assertEqual(self.p.config.format_dsn(self.p.config.keepalive_params),
                         keepalives + ' tcp_user_timeout=60000')


class TestPostgresqlStateMetrics(unittest.TestCase):
    """Test PostgreSQL state metrics consistency."""

    def test_postgresql_state_metrics_uniqueness(self):
        """Test that all metrics values are unique."""
        # Collect all metrics values
        metrics_values = []
        for state in PostgresqlState:
            value = state.index
            metrics_values.append(value)

        # Check for duplicates
        unique_values = set(metrics_values)
        self.assertEqual(len(metrics_values), len(unique_values),
                         f"Duplicate metrics values found: {metrics_values}")

    def test_postgresql_state_metrics_stability(self):
        """Test that metrics values are stable and don't change unexpectedly."""
        # Test specific known values to ensure they don't change
        expected_values = {
            PostgresqlState.INITDB: 0,
            PostgresqlState.INITDB_FAILED: 1,
            PostgresqlState.CUSTOM_BOOTSTRAP: 2,
            PostgresqlState.CUSTOM_BOOTSTRAP_FAILED: 3,
            PostgresqlState.CREATING_REPLICA: 4,
            PostgresqlState.RUNNING: 5,
            PostgresqlState.STARTING: 6,
            PostgresqlState.BOOTSTRAP_STARTING: 7,
            PostgresqlState.START_FAILED: 8,
            PostgresqlState.RESTARTING: 9,
            PostgresqlState.RESTART_FAILED: 10,
            PostgresqlState.STOPPING: 11,
            PostgresqlState.STOPPED: 12,
            PostgresqlState.STOP_FAILED: 13,
            PostgresqlState.CRASHED: 14,
        }

        # Iterate over all states to ensure we don't miss any new ones
        for state in PostgresqlState:
            with self.subTest(state=state):
                self.assertIn(state, expected_values,
                              f"New state {state} added but not included in expected_values test")
                expected_value = expected_values[state]
                actual_value = state.index
                self.assertEqual(actual_value, expected_value,
                                 f"Metrics value for {state} changed from {expected_value} to {actual_value}")
