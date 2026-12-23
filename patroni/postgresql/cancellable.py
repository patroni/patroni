import logging
import re
import subprocess

from io import BufferedReader
from threading import Lock
from typing import Any, Callable, cast, Dict, List, Optional, Tuple

import psutil

from patroni import thread_pool
from patroni.exceptions import PostgresException
from patroni.utils import polling_loop

logger = logging.getLogger(__name__)

# Records are terminated with LF, CRLF (Windows), or a bare CR. The latter is used by progress reports of
# pg_basebackup (PostgreSQL 10 and older) and pg_rewind (PostgreSQL 11 and older), which don't check whether
# the output is a terminal and therefore keep writing CR even when it is a pipe.
LINE_SEPARATOR_RE = re.compile(b'\r\n|\r|\n')


class CancellableExecutor(object):

    """
    There must be only one such process so that AsyncExecutor can easily cancel it.
    """

    def __init__(self) -> None:
        self._process = None
        self._process_cmd = None
        self._process_children: List[psutil.Process] = []
        self._lock = Lock()

    def _start_process(self, cmd: List[str], *args: Any, **kwargs: Any) -> Optional[bool]:
        """This method must be executed only when the `_lock` is acquired"""

        try:
            self._process_children = []
            self._process_cmd = cmd
            self._process = psutil.Popen(cmd, *args, **kwargs)
        except Exception:
            return logger.exception('Failed to execute %s', cmd)
        return True

    def _collect_children(self) -> None:
        """Remember the running children of the process, keeping the ones that are already known.

        This method must be executed only when the `_lock` is acquired"""

        if self._process is None:
            return
        try:
            known = {child.pid for child in self._process_children}
            self._process_children.extend(child for child in self._process.children(recursive=True)
                                          if child.pid not in known)
        except psutil.Error:
            pass

    def _kill_process(self) -> None:
        with self._lock:
            if self._process is not None and self._process.is_running():
                try:
                    self._process.suspend()  # Suspend the process before getting list of children
                except psutil.Error as e:
                    logger.info('Failed to suspend the process: %s', e)

                self._collect_children()

                try:
                    self._process.kill()
                    logger.warning('Killed %s because it was still running', self._process_cmd)
                except psutil.NoSuchProcess:
                    pass
                except psutil.AccessDenied as e:
                    logger.warning('Failed to kill the process: %s', e.msg)

    def _kill_children(self) -> None:
        waitlist: List[psutil.Process] = []
        with self._lock:
            for child in self._process_children:
                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    continue
                except psutil.AccessDenied as e:
                    logger.info('Failed to kill child process: %s', e.msg)
                waitlist.append(child)
        psutil.wait_procs(waitlist)


class CancellableSubprocess(CancellableExecutor):

    def __init__(self, stopping: Callable[[], bool] = lambda: False) -> None:
        """Set up a cancellable subprocess runner.

        :param stopping: callback returning ``True`` when shutdown should prevent launching another subprocess.
        """
        super(CancellableSubprocess, self).__init__()
        self._stopping = stopping
        self._is_cancelled = False

    def _communicate_streaming(self, stream_cb: Callable[[str, bytes], None]) -> Tuple[bytes, bytes]:
        """Read the running process' stdout/stderr line-by-line as it arrives.

        ``stderr`` is drained by a single helper thread while ``stdout`` is read inline, so both pipes are drained
        concurrently with only one extra thread. ``read1()`` returns as soon as any data is available, so slowly
        produced lines are delivered promptly. Lines are split on LF, CRLF, or a bare CR, so that progress reports
        of old ``pg_basebackup``/``pg_rewind`` versions are streamed as well. Exceptions from ``stream_cb`` are
        swallowed so streaming continues; only read/OS errors abort (after both streams are drained).

        :param stream_cb: called as ``stream_cb(stream_name, line)`` for every complete line of *stdout*/*stderr*.

        :returns: ``(stdout_bytes, stderr_bytes)``.
        """
        process = cast(psutil.Popen, self._process)

        stdout_chunks: List[bytes] = []
        stderr_chunks: List[bytes] = []

        def emit(name: str, line: bytes) -> None:
            try:
                stream_cb(name, line)
            except Exception:
                pass  # keep streaming despite a bad callback

        def reader(stream: BufferedReader, name: str, sink: List[bytes]) -> None:
            buf = b''
            pending_cr = False
            try:
                while True:
                    # read1() -> a single underlying read: returns as soon as data is available
                    chunk = stream.read1(32768)
                    if not chunk:  # b'' -> EOF
                        break
                    sink.append(chunk)  # the caller gets the output with the original line endings
                    if pending_cr and chunk[:1] == b'\n':
                        chunk = chunk[1:]  # the LF of a CRLF that got split between two chunks
                    # a chunk ending with CR is emitted right away rather than awaiting a possible LF,
                    # otherwise a CR-terminated progress report would be delayed until the next one
                    pending_cr = chunk[-1:] == b'\r'
                    buf += chunk
                    *lines, buf = LINE_SEPARATOR_RE.split(buf)
                    for line in lines:
                        emit(name, line)
                if buf:  # trailing data without a final line separator
                    emit(name, buf)
            finally:
                stream.close()

        # A single helper task (from the global pool) drains stderr; stdout is read inline below.
        stderr_future = thread_pool.get_executor().submit(reader, process.stderr, 'stderr', stderr_chunks) \
            if process.stderr else None

        try:
            if process.stdout:
                reader(process.stdout, 'stdout', stdout_chunks)
        finally:
            if stderr_future is not None:
                stderr_future.result()

        return b''.join(stdout_chunks), b''.join(stderr_chunks)

    def call(self, *args: Any, stopping: Optional[Callable[[], bool]] = None, **kwargs: Any) -> Optional[int]:
        """Start a cancellable subprocess, optionally capture/stream its output, and wait for it to finish.

        :param args: positional arguments for :class:`psutil.Popen`, including the command to run.
        :param stopping: optional callback overriding the runner's default check for this call. Returning ``True``
                         prevents launch even if the executor has not been cancelled.
        :param kwargs: keyword arguments for :class:`psutil.Popen`, except for the following options consumed here.
        :keyword communicate: optional :class:`dict` used to exchange data with the process. When provided,
                              *stdout* and *stderr* are captured and stored back into it under the ``stdout`` and
                              ``stderr`` keys, and an optional ``input`` value is sent to *stdin*.
        :keyword stream_cb: optional callback invoked as ``stream_cb(stream_name, line)`` for every complete line
                            of *stdout*/*stderr* as it arrives. Effective only when there is no ``input`` to send;
                            forces binary pipes.

        :raises PostgresException: if the executor was already cancelled.

        :returns: the process' exit code, or ``None`` if launch was refused or failed.
        """
        communicate: Optional[Dict[str, Any]] = kwargs.pop('communicate', None)
        input_data = None
        if isinstance(communicate, dict):
            input_data = communicate.get('input')
            if input_data:
                if input_data[-1] != '\n':
                    input_data += '\n'
                input_data = input_data.encode('utf-8')

        stream_cb: Optional[Callable[[str, bytes], None]] = kwargs.pop('stream_cb', None)
        if stream_cb or isinstance(communicate, dict):
            kwargs['stdin'] = subprocess.PIPE if input_data else subprocess.DEVNULL
            kwargs['stdout'] = subprocess.PIPE
            kwargs['stderr'] = subprocess.PIPE

        if stream_cb and not input_data:
            # streaming reads raw bytes, so force binary pipes
            for key in ('text', 'universal_newlines', 'encoding', 'errors'):
                kwargs.pop(key, None)

        try:
            with self._lock:
                if self._is_cancelled:
                    raise PostgresException('cancelled')

                self._is_cancelled = False
                started = not (stopping or self._stopping)() and self._start_process(*args, **kwargs)

            if started and self._process is not None:
                if stream_cb and not input_data:
                    stdout, stderr = self._communicate_streaming(stream_cb)
                    if isinstance(communicate, dict):
                        # hand the full captured output back to the caller, if requested
                        communicate.update(stdout=stdout, stderr=stderr)
                elif isinstance(communicate, dict):
                    communicate['stdout'], communicate['stderr'] = \
                        self._process.communicate(input_data)  # pyright: ignore [reportGeneralTypeIssues]

                return self._process.wait()
        finally:
            with self._lock:
                self._process = None
            self._kill_children()

    def reset_is_cancelled(self) -> None:
        with self._lock:
            self._is_cancelled = False

    @property
    def is_cancelled(self) -> bool:
        with self._lock:
            return self._is_cancelled

    def cancel(self, kill: bool = False) -> None:
        with self._lock:
            self._is_cancelled = True
            if self._process is None or not self._process.is_running():
                return

            logger.info('Terminating %s', self._process_cmd)
            # The process may exit on SIGTERM without stopping its children, find them while it is still alive
            self._collect_children()
            self._process.terminate()

        exited = False
        for _ in polling_loop(10):
            with self._lock:
                if self._process is None:
                    return
                try:
                    # an exited process stays a zombie while call() is still reading its pipes
                    exited = not self._process.is_running() or self._process.status() == psutil.STATUS_ZOMBIE
                except psutil.NoSuchProcess:
                    exited = True
            if exited or kill:
                break

        if not exited:
            self._kill_process()
        # children that inherited the pipes keep call() from reaching its finally block
        self._kill_children()
