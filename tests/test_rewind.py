from unittest.mock import ANY, call, Mock, mock_open, patch, PropertyMock

from patroni import psycopg
from patroni.dcs import RemoteMember
from patroni.postgresql import Postgresql
from patroni.postgresql.cancellable import CancellableSubprocess
from patroni.postgresql.config import _conninfo_parse, ConfigHandler
from patroni.postgresql.rewind import Rewind

from . import BaseTestPostgresql, MockCursor, psycopg_connect


def mock_cancellable_call(*args, **kwargs):
    communicate = kwargs.pop('communicate', None)
    if isinstance(communicate, dict):
        communicate.update(stdout=b'', stderr=b'pg_rewind: error: could not open file '
                           + b'"data/postgresql0/pg_xlog/000000010000000000000003": No such file')
    return 1


def mock_cancellable_call0(*args, **kwargs):
    communicate = kwargs.pop('communicate', None)
    if isinstance(communicate, dict):
        communicate.update(stdout=b'', stderr=b'')
    return 0


def mock_cancellable_call1(*args, **kwargs):
    communicate = kwargs.pop('communicate', None)
    if isinstance(communicate, dict):
        communicate.update(stdout=b'', stderr=b'')
    return 1


def mock_single_user_mode(self, communicate, options):
    communicate['stdout'] = b'foo'
    communicate['stderr'] = b'bar'
    return 1


@patch('subprocess.call', Mock(return_value=0))
@patch('patroni.psycopg.connect', psycopg_connect)
class TestRewind(BaseTestPostgresql):

    def setUp(self):
        super(TestRewind, self).setUp()
        self.r = Rewind(self.p)

    def test_can_rewind(self):
        with patch.object(Postgresql, 'controldata', Mock(return_value={'wal_log_hints setting': 'on'})):
            self.assertTrue(self.r.can_rewind)
        with patch('subprocess.call', Mock(return_value=1)):
            self.assertFalse(self.r.can_rewind)
        with patch('subprocess.call', side_effect=OSError):
            self.assertFalse(self.r.can_rewind)
        self.p.config._config['use_pg_rewind'] = False
        self.assertFalse(self.r.can_rewind)

    def test_can_rewind_logs_reason(self):
        with patch('patroni.postgresql.rewind.logger.debug') as mock_debug:
            self.p.config._config['use_pg_rewind'] = False
            self.r.can_rewind
            mock_debug.assert_called_with('pg_rewind is not possible: use_pg_rewind is not enabled'
                                          ' in Patroni configuration')

        self.p.config._config['use_pg_rewind'] = True
        with patch('subprocess.call', Mock(return_value=1)), \
                patch('patroni.postgresql.rewind.logger.debug') as mock_debug:
            self.r.can_rewind
            mock_debug.assert_called_with('pg_rewind is not possible: pg_rewind command returned'
                                          ' non-zero exit code %s', 1)

        with patch('subprocess.call', side_effect=OSError('No such file')), \
                patch('patroni.postgresql.rewind.logger.debug') as mock_debug:
            self.r.can_rewind
            args = mock_debug.call_args[0]
            self.assertEqual(args[0], 'pg_rewind is not possible: pg_rewind command is not accessible: %s')
            self.assertIsInstance(args[1], OSError)

        with patch.object(Postgresql, 'controldata',
                          Mock(return_value={'wal_log_hints setting': 'off',
                                             'Data page checksum version': '0'})), \
                patch('patroni.postgresql.rewind.logger.debug') as mock_debug:
            self.r.can_rewind
            mock_debug.assert_called_with('pg_rewind is not possible: neither wal_log_hints nor data checksums'
                                          ' are enabled (wal_log_hints=%s, data_checksums=%s)', 'off', '0')

    def test_trigger_check_diverged_lsn_logs_when_blocked(self):
        self.p.config._config['use_pg_rewind'] = False
        with patch('patroni.postgresql.rewind.logger.debug') as mock_debug:
            self.r.trigger_check_diverged_lsn()
            mock_debug.assert_any_call('not checking diverged timeline: pg_rewind is not possible'
                                       ' and remove_data_directory_on_diverged_timelines is not enabled')

    def test_pg_rewind(self):
        r = {'user': '', 'host': '', 'port': '', 'database': '', 'password': ''}
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=150000)), \
                patch.object(CancellableSubprocess, 'call', Mock(return_value=None)):
            with patch('subprocess.check_output', Mock(return_value=b'boo')):
                self.assertFalse(self.r.pg_rewind(r))
            with patch('subprocess.check_output', Mock(side_effect=Exception)):
                self.assertFalse(self.r.pg_rewind(r))

        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000)), \
                patch('subprocess.check_output', Mock(return_value=b'foo %f %p %r %% % %')):
            with patch.object(CancellableSubprocess, 'call', mock_cancellable_call):
                self.assertFalse(self.r.pg_rewind(r))
            with patch.object(CancellableSubprocess, 'call', mock_cancellable_call0):
                self.assertTrue(self.r.pg_rewind(r))
            with patch.object(CancellableSubprocess, 'call', mock_cancellable_call1):
                self.assertFalse(self.r.pg_rewind(r))

    def test_pg_rewind_keepalives(self):
        member = RemoteMember('leader', {'conn_url': 'postgres://127.0.0.1:5432/postgres'})
        expected = {'host': '127.0.0.1', 'port': '5432', 'user': 'rewind_user',
                    'dbname': 'postgres', 'target_session_attrs': 'read-write'}
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=150000)), \
                patch('subprocess.check_output', return_value=b''), \
                patch.object(CancellableSubprocess, 'call', side_effect=mock_cancellable_call0) as run, \
                patch.object(self.p.config, 'write_pgpass', return_value={'PGPASSFILE': 'test.pgpass'}) as pgpass:
            for keepalives, expected_options in (
                ({'keepalives_idle': 10, 'keepalives_interval': 5, 'keepalives_count': 2},
                 {'keepalives_idle': '10', 'keepalives_interval': '5', 'keepalives_count': '2'}),
                ({'keepalives_idle': 0}, {'keepalives_idle': '0'}),
                ({}, {}),
            ):
                auth = {'rewind': {'username': 'rewind_user', 'password': 'test-password', **keepalives}}
                with self.subTest(keepalives=keepalives), \
                        patch.dict(self.p.config._config, {'authentication': auth}):
                    source = self.r._conn_kwargs(member, self.p.config.rewind_credentials)
                    source_before = source.copy()
                    self.assertTrue(self.r.pg_rewind(source))
                    cmd = run.call_args[0][0]
                    dsn = cmd[cmd.index('--source-server') + 1]
                    self.assertEqual(psycopg.parse_conninfo(dsn, _conninfo_parse), {**expected, **expected_options})
                    self.assertEqual(pgpass.call_args[0][0], source_before)
                    self.assertEqual(run.call_args[1]['env']['PGPASSFILE'], 'test.pgpass')
                    self.assertEqual(source, source_before)

    @patch.object(Postgresql, 'is_running', Mock(return_value=False))
    def test_execute_writes_restore_command(self):
        calls = Mock()
        with patch.object(ConfigHandler, 'write_restore_command', calls.write_restore_command), \
                patch.object(Rewind, 'pg_rewind', calls.pg_rewind), \
                patch.object(Rewind, 'check_leader_is_not_in_recovery', Mock(return_value=True)):
            self.leader.member.data.update(version='4.1.5', role='primary')
            self.r.execute(self.leader)
        self.assertEqual(calls.mock_calls[:2], [call.write_restore_command(self.leader), call.pg_rewind(ANY)])

    def test_pg_rewind_restore_target_wal(self):
        r = {'user': '', 'host': '', 'port': '', 'database': '', 'password': ''}
        for version in (140000, 150000, 180000):
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=version)), \
                    patch.object(ConfigHandler, 'config_dir', PropertyMock(return_value=self.p.data_dir)), \
                    patch('subprocess.check_output', Mock(return_value=b'cp /archive/%f %p')), \
                    patch.object(CancellableSubprocess, 'call', Mock(side_effect=mock_cancellable_call0)) as mock_call:
                self.assertTrue(self.r.pg_rewind(r))
                self.assertIn('--restore-target-wal', mock_call.call_args[0][0])

        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=150000)), \
                patch('subprocess.check_output', Mock(return_value=b'')), \
                patch.object(CancellableSubprocess, 'call', Mock(side_effect=mock_cancellable_call)) as mock_call:
            self.assertFalse(self.r.pg_rewind(r))
            self.assertNotIn('--restore-target-wal', mock_call.call_args[0][0])

    def test_pg_rewind_user_options(self):
        """Test pg_rewind with custom user options."""
        r = {'user': '', 'host': '', 'port': '', 'database': '', 'password': ''}

        def mock_call_with_cmd_capture(self, cmd, *args, **kwargs):
            # Capture the command that was called for verification
            mock_call_with_cmd_capture.last_cmd = cmd
            communicate = kwargs.pop('communicate', None)
            if isinstance(communicate, dict):
                communicate.update(stdout=b'', stderr=b'')
            return 0

        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=150000)), \
             patch('subprocess.check_output', Mock(return_value=b'foo %f %p %r %% % %')), \
             patch.object(CancellableSubprocess, 'call', mock_call_with_cmd_capture):

            # Test with valid user options as list of dicts
            self.p.config._config['rewind'] = [{'sync-method': 'fsync'}, {'custom-option': 'custom-value'}]
            self.assertTrue(self.r.pg_rewind(r))
            # Verify user options were added to command
            cmd = mock_call_with_cmd_capture.last_cmd
            self.assertIn('--sync-method=fsync', cmd)
            self.assertIn('--custom-option=custom-value', cmd)

            # Test with valid user options as list of strings
            self.p.config._config['rewind'] = ['debug', 'progress']
            self.assertTrue(self.r.pg_rewind(r))
            cmd = mock_call_with_cmd_capture.last_cmd
            self.assertIn('--debug', cmd)
            self.assertIn('--progress', cmd)

            # Test with mix of valid options
            self.p.config._config['rewind'] = ['debug', {'sync-method': 'fsync'}]
            self.assertTrue(self.r.pg_rewind(r))
            cmd = mock_call_with_cmd_capture.last_cmd
            self.assertIn('--debug', cmd)
            self.assertIn('--sync-method=fsync', cmd)

            # Test that not allowed options are filtered out
            with patch('patroni.postgresql.rewind.logger.error') as mock_error:
                self.p.config._config['rewind'] = ['dry-run', 'debug']
                self.assertTrue(self.r.pg_rewind(r))
                # Verify error was logged for not allowed option
                mock_error.assert_called_with('dry-run option for rewind is not allowed')
                # Verify only allowed option is in command
                cmd = mock_call_with_cmd_capture.last_cmd
                self.assertNotIn('--dry-run', cmd)
                self.assertIn('--debug', cmd)

            # Test with empty options
            self.p.config._config['rewind'] = []
            self.assertTrue(self.r.pg_rewind(r))

            # Test with no rewind options configured
            if 'rewind' in self.p.config._config:
                del self.p.config._config['rewind']
            self.assertTrue(self.r.pg_rewind(r))

    def test_pg_rewind_progress(self):
        """Test that pg_rewind output is streamed to the log when --progress is among user options."""
        r = {'user': '', 'host': '', 'port': '', 'database': '', 'password': ''}

        def mock_call_with_stream_cb(self, cmd, *args, **kwargs):
            mock_call_with_stream_cb.stream_cb = kwargs.pop('stream_cb', None)
            communicate = kwargs.pop('communicate', None)
            if isinstance(communicate, dict):
                communicate.update(stdout=b'', stderr=b'')
            return 0

        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=150000)), \
                patch('subprocess.check_output', Mock(return_value=b'foo %f %p %r %% % %')), \
                patch.object(CancellableSubprocess, 'call', mock_call_with_stream_cb):

            self.p.config._config['rewind'] = ['progress']
            with patch('patroni.postgresql.rewind.logger.info') as mock_info:
                self.assertTrue(self.r.pg_rewind(r))
                # the stdout/stderr summary is not logged, the output has already been streamed line by line
                mock_info.assert_called_with('pg_rewind exit code=%s', 0)
                self.assertEqual(mock_info.call_count, 2)
            self.assertEqual(mock_call_with_stream_cb.stream_cb, Rewind._log_output_line)

            del self.p.config._config['rewind']
            with patch('patroni.postgresql.rewind.logger.info') as mock_info:
                self.assertTrue(self.r.pg_rewind(r))
                self.assertEqual(mock_info.call_args_list[-2:],
                                 [call(' stdout=%s', ''), call(' stderr=%s', '')])
            self.assertIsNone(mock_call_with_stream_cb.stream_cb)

        with patch('patroni.postgresql.rewind.logger.info') as mock_info:
            Rewind._log_output_line('stderr', b'271/271 MB (100%) copied')
            mock_info.assert_called_once_with('pg_rewind: %s', '271/271 MB (100%) copied')

        with patch('patroni.postgresql.rewind.logger.info') as mock_info:
            # pg_rewind writes empty lines, they must not pollute the log
            Rewind._log_output_line('stdout', b'')
            mock_info.assert_not_called()

        with patch('patroni.postgresql.rewind.logger.info') as mock_info:
            # the output is produced in the user's locale and must never break the callback
            Rewind._log_output_line('stderr', b'pg_rewind: \xff')
            mock_info.assert_called_once_with('pg_rewind: %s', 'pg_rewind: \ufffd')

        def mock_call_missing_wal(self, cmd, *args, **kwargs):
            mock_call_missing_wal.stream_cb = kwargs.pop('stream_cb', None)
            communicate = kwargs.pop('communicate', None)
            if isinstance(communicate, dict):
                communicate.update(stdout=b'', stderr=b'')
                communicate[mock_call_missing_wal.pipe] = \
                    b'pg_rewind: error: could not open file ' \
                    b'"data/postgresql0/pg_xlog/000000010000000000000003": No such file'
            return 1

        # On PostgreSQL < 15 the streamed output must remain available for the missing WAL detection,
        # no matter whether pg_rewind reported the missing file on stderr or stdout
        for pipe in ('stderr', 'stdout'):
            mock_call_missing_wal.pipe = pipe
            with patch.object(Postgresql, 'major_version', PropertyMock(return_value=120000)), \
                    patch('subprocess.check_output', Mock(return_value=b'foo %f %p %r %% % %')), \
                    patch.object(CancellableSubprocess, 'call', mock_call_missing_wal), \
                    patch.object(Rewind, '_fetch_missing_wal', Mock(return_value=False)) as mock_fetch:
                self.p.config._config['rewind'] = ['progress']
                self.assertFalse(self.r.pg_rewind(r))
                del self.p.config._config['rewind']
                self.assertIsNotNone(mock_call_missing_wal.stream_cb)
                mock_fetch.assert_called_once_with('foo %f %p %r %% % %', '000000010000000000000003')

    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    def test__get_local_timeline_lsn(self):
        self.r.trigger_check_diverged_lsn()
        with patch.object(Postgresql, 'controldata',
                          Mock(return_value={'Database cluster state': 'shut down in recovery',
                                             'Minimum recovery ending location': '0/0',
                                             "Min recovery ending loc's timeline": '0',
                                             'Latest checkpoint location': '0/'})):
            self.r.rewind_or_reinitialize_needed_and_possible(self.leader)

        with patch.object(Postgresql, 'is_running', Mock(return_value=True)), \
                patch.object(MockCursor, 'fetchone', Mock(side_effect=Exception)):
            with patch.object(MockCursor, 'fetchall',
                              Mock(return_value=[(0, 0, 1, 1, 0, 0, 0, 0, 0, None, None, None)])):
                self.r.rewind_or_reinitialize_needed_and_possible(self.leader)

            self.p.reset_cluster_info_state(None)
            with patch.object(MockCursor, 'fetchall', Mock(side_effect=Exception)):
                self.r.rewind_or_reinitialize_needed_and_possible(self.leader)

                with patch.object(Postgresql, 'controldata',
                                  Mock(return_value={'Database cluster state': 'in archive recovery',
                                                     'Minimum recovery ending location': '0/1',
                                                     "Min recovery ending loc's timeline": '1',
                                                     'Latest checkpoint location': '0/1'})), \
                        patch.object(Postgresql, 'is_starting', Mock(return_value=True)):
                    self.r.rewind_or_reinitialize_needed_and_possible(self.leader)

    @patch.object(CancellableSubprocess, 'call', mock_cancellable_call)
    @patch.object(Postgresql, 'get_guc_value', Mock(return_value=''))
    @patch.object(Postgresql, 'checkpoint', side_effect=['', '1'])
    @patch.object(Postgresql, 'stop', Mock(return_value=False))
    @patch.object(Postgresql, 'start', Mock())
    def test_execute(self, mock_checkpoint):
        with patch('patroni.postgresql.rewind.logger.info') as mock_logger:
            self.r.execute(self.leader)
            self.assertEqual(mock_logger.call_args_list[0][0],
                             ('running pg_rewind from %s', 'dbname=postgres user=foo host=127.0.0.1 port=5435'))
        with patch.object(Postgresql, 'major_version', PropertyMock(return_value=130000)):
            self.r.execute(self.leader)
            with patch.object(MockCursor, 'fetchone', Mock(side_effect=Exception)):
                self.r.execute(self.leader)

        with patch.object(Rewind, 'pg_rewind', Mock(return_value=False)):
            mock_checkpoint.side_effect = ['1', '', '', '']
            self.r.execute(self.leader)
            self.r.execute(self.leader)
            with patch.object(Rewind, 'check_leader_is_not_in_recovery', Mock(return_value=False)):
                self.r.execute(self.leader)
            self.p.config._config['remove_data_directory_on_rewind_failure'] = False
            self.r.trigger_check_diverged_lsn()
            self.r.execute(self.leader)

        self.leader.member.data.update(version='1.5.7', checkpoint_after_promote=False, role='primary')
        self.assertIsNone(self.r.execute(self.leader))

        del self.leader.member.data['checkpoint_after_promote']
        with patch.object(Rewind, 'check_leader_is_not_in_recovery', Mock(return_value=False)):
            self.assertIsNone(self.r.execute(self.leader))

        with patch.object(Postgresql, 'is_running', Mock(return_value=True)):
            self.r.execute(self.leader)

    @patch('patroni.postgresql.rewind.logger.info')
    def test__log_primary_history(self, mock_logger):
        history = [[n, n, ''] for n in range(1, 10)]
        self.r._log_primary_history(history, 1)
        expected = '\n'.join(['{0}\t0/{0}\t'.format(n) for n in range(1, 4)] + ['...', '9\t0/9\t'])
        self.assertEqual(mock_logger.call_args[0][1], expected)

    @patch.object(Postgresql, 'start', Mock())
    @patch.object(Rewind, 'can_rewind', PropertyMock(return_value=True))
    @patch.object(Rewind, '_get_local_timeline_lsn')
    @patch.object(Rewind, 'check_leader_is_not_in_recovery')
    def test__check_timeline_and_lsn(self, mock_check_leader_is_not_in_recovery, mock_get_local_timeline_lsn):
        mock_get_local_timeline_lsn.return_value = (True, 2, 67197377)
        mock_check_leader_is_not_in_recovery.return_value = False
        self.r.trigger_check_diverged_lsn()
        self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        self.leader = self.leader.member
        self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        mock_check_leader_is_not_in_recovery.return_value = True
        self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        self.r.trigger_check_diverged_lsn()
        with patch.object(MockCursor, 'fetchone', Mock(side_effect=[('', 3, '0/0'), ('', b'4\t0/40159C0\tn\n')])):
            self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        self.r.reset_state()
        self.r.trigger_check_diverged_lsn()
        with patch('patroni.psycopg.connect', Mock(side_effect=Exception)):
            self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        self.r.trigger_check_diverged_lsn()
        with patch.object(MockCursor, 'fetchone', Mock(side_effect=[('', 3, '0/0'), ('', b'1\t0/40159C0\tn\n')])):
            self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
        self.r.reset_state()
        self.r.trigger_check_diverged_lsn()
        with patch.object(MockCursor, 'fetchone', Mock(return_value=('', 1, '0/0'))):
            with patch.object(Rewind, '_get_local_timeline_lsn', Mock(return_value=(True, 1, '0/0'))):
                self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))
            self.r.trigger_check_diverged_lsn()
            self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

        self.r.reset_state()
        self.r.trigger_check_diverged_lsn()
        mock_get_local_timeline_lsn.return_value = (False, 2, 67296664)
        self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

        with patch('subprocess.Popen') as mock_popen:
            mock_popen.return_value.communicate.return_value = (
                b'0, lsn: 0/040159C1, prev 0/\n',
                b'pg_waldump: fatal: error in WAL record at 0/40159C1: invalid record length at /: wanted 24, got 0\n'
            )
            self.r.reset_state()
            self.r.trigger_check_diverged_lsn()
            mock_get_local_timeline_lsn.return_value = (False, 2, 67197377)
            self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

            mock_popen.return_value.communicate.return_value = (
                b'0, lsn: 0/040159C1, prev 0/\n',
                b'pg_waldump: fatal: error in WAL record at 0/040159C1: invalid record '
                b'length at 0/402DD98: expected at least 24, got 0\n'
            )
            self.r.reset_state()
            self.r.trigger_check_diverged_lsn()
            self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

            mock_popen.return_value.communicate.return_value = (
                b'0, lsn: 0/040159C1, prev 0/\n',
                b'pg_waldump: fatal: error in WAL record at 0/40159C1: invalid record length at 0/402DD98\n'
            )
            self.r.reset_state()
            self.r.trigger_check_diverged_lsn()
            self.assertFalse(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

            self.r.reset_state()
            self.r.trigger_check_diverged_lsn()
            mock_popen.side_effect = Exception
            self.assertTrue(self.r.rewind_or_reinitialize_needed_and_possible(self.leader))

    @patch.object(MockCursor, 'fetchone', Mock(side_effect=[(True,), Exception]))
    def test_check_leader_is_not_in_recovery(self):
        self.r.check_leader_is_not_in_recovery({})
        self.r.check_leader_is_not_in_recovery({})

    def test_read_postmaster_opts(self):
        m = mock_open(read_data='/usr/lib/postgres/9.6/bin/postgres "-D" "data/postgresql0" \
"--listen_addresses=127.0.0.1" "--port=5432" "--hot_standby=on" "--wal_level=hot_standby" \
"--wal_log_hints=on" "--max_wal_senders=5" "--max_replication_slots=5"\n')
        with patch('builtins.open', m):
            data = self.r.read_postmaster_opts()
            self.assertEqual(data['wal_level'], 'hot_standby')
            self.assertEqual(int(data['max_replication_slots']), 5)
            self.assertEqual(data.get('D'), None)

            m.side_effect = IOError
            data = self.r.read_postmaster_opts()
            self.assertEqual(data, dict())

    @patch('psutil.Popen')
    def test_single_user_mode(self, subprocess_popen_mock):
        subprocess_popen_mock.return_value.wait.return_value = 0
        subprocess_popen_mock.return_value.communicate.return_value = ('', '')
        self.assertEqual(self.r.single_user_mode({'input': 'CHECKPOINT'}, {'archive_mode': 'on'}), 0)

    @patch('os.listdir', Mock(side_effect=[OSError, ['a', 'b']]))
    @patch('os.unlink', Mock(side_effect=OSError))
    @patch('os.remove', Mock())
    @patch('os.path.islink', Mock(side_effect=[True, False]))
    @patch('os.path.isfile', Mock(return_value=True))
    def test_cleanup_archive_status(self):
        self.r.cleanup_archive_status()
        self.r.cleanup_archive_status()

    @patch('os.path.isfile', Mock(return_value=True))
    @patch('shutil.move', Mock(side_effect=OSError))
    @patch('patroni.postgresql.rewind.logger.info')
    def test_archive_ready_wals(self, mock_logger_info):
        with patch('os.listdir', Mock(side_effect=OSError)), \
             patch.object(Postgresql, 'get_guc_value', Mock(side_effect=['on', 'command %f'])):
            self.r._archive_ready_wals()
            mock_logger_info.assert_not_called()

        # each assert_not_called() calls get_guc_value('archive_mode') + get_guc_value('archive_command')
        get_guc_value_res = [
            '', 'command %f',
            'on', '',
        ]
        with patch.object(Postgresql, 'get_guc_value', Mock(side_effect=get_guc_value_res)):
            for _ in range(len(get_guc_value_res) // 2):
                self.r._archive_ready_wals()
                mock_logger_info.assert_not_called()

        with patch('os.listdir', Mock(return_value=['000000000000000000000000.ready'])):
            # successful archive_command call
            with patch.object(CancellableSubprocess, 'call', Mock(return_value=0)) as mock_subprocess_call:
                get_guc_value_res = [
                    'on', 'command %f',
                    'always', 'command %f',
                ]
                with patch.object(Postgresql, 'get_guc_value', Mock(side_effect=get_guc_value_res)):
                    for _ in range(len(get_guc_value_res) // 2):
                        self.r._archive_ready_wals()
                        mock_logger_info.assert_called_once()
                        self.assertEqual(('Trying to archive %s: %s',
                                          '000000000000000000000000', 'command 000000000000000000000000'),
                                         mock_logger_info.call_args[0])
                        mock_logger_info.reset_mock()
                        mock_subprocess_call.assert_called_once()
                        self.assertEqual(mock_subprocess_call.call_args[0][0], ['command 000000000000000000000000'])
                        self.assertEqual(mock_subprocess_call.call_args[1]['shell'], True)
                        mock_subprocess_call.reset_mock()

            # failed archive_command call
            with patch.object(CancellableSubprocess, 'call', Mock(return_value=1)):
                with patch.object(Postgresql, 'get_guc_value', Mock(side_effect=['on', 'command %f'])):
                    self.r._archive_ready_wals()
                    self.assertEqual(('Trying to archive %s: %s',
                                      '000000000000000000000000', 'command 000000000000000000000000'),
                                     mock_logger_info.call_args_list[0][0])
                    self.assertEqual(('Failed to archive WAL segment %s', '000000000000000000000000'),
                                     mock_logger_info.call_args_list[1][0])
                    mock_logger_info.reset_mock()

        wal_files_to_skip = [
            '000000000000000000000000.done',
            '000000000000000000000001.partial.done',
            '002.ready',
            'U00000000000000000000001.ready',
        ]
        with patch('os.listdir', Mock(return_value=wal_files_to_skip)):
            self.r._archive_ready_wals()
            mock_logger_info.assert_not_called()

    @patch.object(Postgresql, 'major_version', PropertyMock(return_value=100000))
    @patch('os.listdir', Mock(side_effect=[OSError, ['something', 'something_else']]))
    @patch('shutil.rmtree', Mock())
    @patch('patroni.postgresql.rewind.fsync_dir', Mock())
    @patch('patroni.postgresql.rewind.logger.warning')
    def test_maybe_clean_pg_replslot(self, mock_logger):
        # failed to list pg_replslot/
        self.assertIsNone(self.r._maybe_clean_pg_replslot())
        mock_logger.assert_called_once()
        mock_logger.reset_mock()

        self.assertIsNone(self.r._maybe_clean_pg_replslot())

    @patch('os.unlink', Mock())
    @patch('os.listdir', Mock(return_value=[]))
    @patch('os.path.isfile', Mock(return_value=True))
    @patch.object(Rewind, 'read_postmaster_opts', Mock(return_value={}))
    @patch.object(Rewind, 'single_user_mode', mock_single_user_mode)
    def test_ensure_clean_shutdown(self):
        self.assertIsNone(self.r.ensure_clean_shutdown())

    @patch('patroni.thread_pool.get_executor')
    @patch.object(Postgresql, 'controldata')
    @patch.object(Postgresql, 'checkpoint')
    @patch.object(Postgresql, 'get_primary_timeline')
    def test_ensure_checkpoint_after_promote(self, mock_get_primary_timeline,
                                             mock_checkpoint, mock_controldata, mock_executor):
        mock_executor.return_value.submit = lambda f, p1, p2: f(p1, p2)
        mock_controldata.return_value = {"Latest checkpoint's TimeLineID": 1}
        mock_get_primary_timeline.return_value = 1
        self.r.ensure_checkpoint_after_promote(Mock())

        self.r.reset_state()
        mock_get_primary_timeline.return_value = 2
        mock_checkpoint.return_value = 0
        self.r.ensure_checkpoint_after_promote(Mock())
        self.r.ensure_checkpoint_after_promote(Mock())

        self.r.reset_state()

        mock_controldata.side_effect = TypeError
        mock_checkpoint.side_effect = Exception
        self.r.ensure_checkpoint_after_promote(Mock())

    @patch.object(CancellableSubprocess, 'call', mock_cancellable_call0)
    @patch('patroni.postgresql.rewind.logger.error')
    def test_archive_shutdown_checkpoint_wal(self, mock_logger):
        with patch.object(Postgresql, 'controldata',
                          Mock(return_value={"Latest checkpoint's REDO WAL file": '000000020000000000000009'})):
            self.r.archive_shutdown_checkpoint_wal('lala')
            mock_logger.assert_not_called()
            with patch.object(CancellableSubprocess, 'call', Mock(return_value=1)):
                self.r.archive_shutdown_checkpoint_wal('lala')
                mock_logger.assert_called_with("Failed to archive WAL file with the shutdown checkpoint")
        self.r.archive_shutdown_checkpoint_wal('lala')
        mock_logger.assert_called_with("Cannot extract latest checkpoint's WAL file name")
