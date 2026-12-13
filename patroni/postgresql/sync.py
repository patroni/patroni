import logging
import re
import time

from collections import OrderedDict
from copy import deepcopy
from itertools import zip_longest
from typing import Any, Collection, Dict, List, NamedTuple, Optional, TYPE_CHECKING

from .. import global_config, thread_pool
from ..collections import CaseInsensitiveDict, CaseInsensitiveSet
from ..dcs import Cluster, Member
from ..exceptions import PostgresException
from ..psycopg import quote_ident
from ..quorum import quorum_catchup_required
from ..utils import SyncCrossSiteMode
from .connection import get_connection_cursor
from .misc import PostgresqlState

if TYPE_CHECKING:  # pragma: no cover
    from concurrent.futures import Future

    from . import Postgresql

logger = logging.getLogger(__name__)

SYNC_STRICT_PLACEHOLDER = '__patroni_strict_sync_replica_placeholder__'
SYNC_STANDBY_NAME_RE = re.compile(r'^[A-Za-z_][A-Za-z_0-9\$]*$')
SYNC_REP_PARSER_RE = re.compile(r"""
           (?P<first> [fF][iI][rR][sS][tT] )
         | (?P<any> [aA][nN][yY] )
         | (?P<space> \s+ )
         | (?P<ident> [A-Za-z_][A-Za-z_0-9\$]* )
         | (?P<dquot> " (?: [^"]+ | "" )* " )
         | (?P<star> [*] )
         | (?P<num> \d+ )
         | (?P<comma> , )
         | (?P<parenstart> \( )
         | (?P<parenend> \) )
         | (?P<JUNK> . )
        """, re.X)
CHECKPOINTER_CHECK_TIMEOUT = 300  # seconds that each step of a checkpointer verification may wait for PostgreSQL


def quote_standby_name(value: str) -> str:
    """Quote provided *value* if it is nenecessary.

    :param value: name of a synchronous standby.

    :returns: a quoted value if it is required or the original one.
    """
    return value if SYNC_STANDBY_NAME_RE.match(value) and value.lower() not in ('first', 'any') else quote_ident(value)


class _SSN(NamedTuple):
    """class representing "synchronous_standby_names" value after parsing.

    :ivar sync_type: possible values: 'off', 'priority', 'quorum'
    :ivar has_star: is set to `True` if "synchronous_standby_names" contains '*'
    :ivar num: how many nodes are required to be synchronous
    :ivar members: collection of standby names listed in "synchronous_standby_names"
    """
    sync_type: str
    has_star: bool
    num: int
    members: CaseInsensitiveSet


_EMPTY_SSN = _SSN('off', False, 0, CaseInsensitiveSet())


def parse_sync_standby_names(value: str) -> _SSN:
    """Parse postgresql synchronous_standby_names to constituent parts.

    :param value: the value of `synchronous_standby_names`
    :returns: :class:`_SSN` object
    :raises `ValueError`: if the configuration value can not be parsed

    >>> parse_sync_standby_names('').sync_type
    'off'

    >>> parse_sync_standby_names('FiRsT').sync_type
    'priority'

    >>> 'first' in parse_sync_standby_names('FiRsT').members
    True

    >>> set(parse_sync_standby_names('"1"').members)
    {'1'}

    >>> parse_sync_standby_names(' a , b ').members == {'a', 'b'}
    True

    >>> parse_sync_standby_names(' a , b ').num
    1

    >>> parse_sync_standby_names('ANY 4("a",*,b)').has_star
    True

    >>> parse_sync_standby_names('ANY 4("a",*,b)').num
    4

    >>> parse_sync_standby_names('ANY 1(__patroni_strict_sync_replica_placeholder__)').members == set()
    True

    >>> parse_sync_standby_names('1')  # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ValueError: Unparsable synchronous_standby_names value

    >>> parse_sync_standby_names('a,')  # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ValueError: Unparsable synchronous_standby_names value

    >>> parse_sync_standby_names('ANY 4("a" b,"c c")')  # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ValueError: Unparsable synchronous_standby_names value

    >>> parse_sync_standby_names('FIRST 4("a",)')  # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ValueError: Unparsable synchronous_standby_names value

    >>> parse_sync_standby_names('2 (,)')  # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ValueError: Unparsable synchronous_standby_names value
    """
    tokens = [(m.lastgroup, m.group(0), m.start())
              for m in SYNC_REP_PARSER_RE.finditer(value)
              if m.lastgroup != 'space']
    if not tokens:
        return deepcopy(_EMPTY_SSN)

    if [t[0] for t in tokens[0:3]] == ['any', 'num', 'parenstart'] and tokens[-1][0] == 'parenend':
        sync_type = 'quorum'
        num = int(tokens[1][1])
        synclist = tokens[3:-1]
    elif [t[0] for t in tokens[0:3]] == ['first', 'num', 'parenstart'] and tokens[-1][0] == 'parenend':
        sync_type = 'priority'
        num = int(tokens[1][1])
        synclist = tokens[3:-1]
    elif [t[0] for t in tokens[0:2]] == ['num', 'parenstart'] and tokens[-1][0] == 'parenend':
        sync_type = 'priority'
        num = int(tokens[0][1])
        synclist = tokens[2:-1]
    else:
        sync_type = 'priority'
        num = 1
        synclist = tokens

    has_star = False
    members = CaseInsensitiveSet()
    for i, (a_type, a_value, a_pos) in enumerate(synclist):
        if i % 2 == 1:  # odd elements are supposed to be commas
            if len(synclist) == i + 1:  # except the last token
                raise ValueError("Unparsable synchronous_standby_names value %r: Unexpected token %s %r at %d" %
                                 (value, a_type, a_value, a_pos))
            if a_type != 'comma':
                raise ValueError("Unparsable synchronous_standby_names value %r: ""Got token %s %r while"
                                 " expecting comma at %d" % (value, a_type, a_value, a_pos))
        elif a_type in {'ident', 'first', 'any'}:
            members.add(a_value)
        elif a_type == 'star':
            members.add(a_value)
            has_star = True
        elif a_type == 'dquot':
            members.add(a_value[1:-1].replace('""', '"'))
        else:
            raise ValueError("Unparsable synchronous_standby_names value %r: Unexpected token %s %r at %d" %
                             (value, a_type, a_value, a_pos))

    if members == CaseInsensitiveSet([SYNC_STRICT_PLACEHOLDER]):
        # sync replication handlers in ha.py:Ha don't need to know about "__patroni_strict_sync_replica_placeholder__".
        members = CaseInsensitiveSet()

    return _SSN(sync_type, has_star, num, members)


class _SyncState(NamedTuple):
    """Class representing the current synchronous state.

    :ivar sync_type: possible values: ``off``, ``priority``, ``quorum``
    :ivar numsync: how many nodes are required to be synchronous (according to ``synchronous_standby_names``).
                   Is ``0`` if ``synchronous_standby_names`` value is invalid or contains ``*``.
    :ivar sync: collection of synchronous node names from ``synchronous_standby_names``.
    :ivar sync_confirmed: collection of synchronous node names from ``synchronous_standby_names`` that are
                          confirmed to be synchronous according to the ``pg_stat_replication`` view.
                          Only nodes that caught up with the :attr:`SyncHandler._primary_flush_lsn` are counted.
    :ivar active: collection of node names that are streaming and have no restrictions to become synchronous.
    """
    sync_type: str
    numsync: int
    sync: CaseInsensitiveSet
    sync_confirmed: CaseInsensitiveSet
    active: CaseInsensitiveSet


# pg_stat_replication columns ordered by what they prove: replayed WAL was flushed, and flushed WAL was written
_LSN_COLUMNS = ('write_lsn', 'flush_lsn', 'replay_lsn')


class _Replica(NamedTuple):
    """Class representing a single replica that is eligible to be synchronous.

    Attributes are taken from ``pg_stat_replication`` view and respective ``Cluster.members``.

    :ivar pid: PID of walsender process.
    :ivar application_name: matches with the ``Member.name``.
    :ivar sync_state: possible values are: ``async``, ``potential``, ``quorum``, and ``sync``.
    :ivar lsn: ``write_lsn``, ``flush_lsn``, or ``replay_lsn``, depending on the value of ``synchronous_commit`` GUC.
    :ivar nofailover: whether the corresponding member has ``nofailover`` tag set to ``True``.
    :ivar site: site of the corresponding member, ``None`` if it is not set.
    """
    pid: int
    application_name: str
    sync_state: str
    lsn: int
    nofailover: bool
    sync_priority: int
    site: Optional[str]


class _ReplicaList(List[_Replica]):
    """A collection of :class:``_Replica`` objects.

    Values are reverse ordered by ``_Replica.sync_state`` and ``_Replica.lsn``.
    That is, first there will be replicas that have ``sync_state`` == ``sync``, even if they are not
    the most up-to-date in term of write/flush/replay LSN. It helps to keep the result of choosing new
    synchronous nodes consistent in case if a synchronous standby member is slowed down OR async node
    is receiving changes faster than the sync member. Such cases would trigger sync standby member
    swapping, but only if lag on this member is exceeding a threshold (``maximum_lag_on_syncnode``).

    :ivar max_lsn: maximum value of ``_Replica.lsn`` among all values. In case if there is just one
                   element in the list we take value of ``pg_current_wal_flush_lsn()``.
    :ivar sort_col: column of ``pg_stat_replication`` used for ``_Replica.lsn``.
    """

    def __init__(self, postgresql: 'Postgresql', cluster: Cluster) -> None:
        """Create :class:``_ReplicaList`` object.

        :param postgresql: reference to :class:``Postgresql`` object.
        :param cluster: currently known cluster state from DCS.
        """
        super().__init__()

        # We want to prioritize candidates based on `write_lsn``, ``flush_lsn``, or ``replay_lsn``.
        # Which column exactly to pick depends on the values of ``synchronous_commit`` GUC.
        sort_col = {
            'remote_apply': 'replay',
            'remote_write': 'write'
        }.get(postgresql.synchronous_commit(), 'flush') + '_lsn'
        self.sort_col = sort_col

        members = CaseInsensitiveDict({m.name: m for m in cluster.members
                                       if m.is_running and not m.nosync and m.name.lower() != postgresql.name.lower()})
        replication = CaseInsensitiveDict({row['application_name']: row for row in postgresql.pg_stat_replication()
                                           if row[sort_col] is not None and row['application_name'] in members})
        for row in replication.values():
            member = members.get(row['application_name'])

            # We want to consider only rows from ``pg_stat_replication` that:
            # 1. are known to be streaming (write/flush/replay LSN are not NULL).
            # 2. can be mapped to a ``Member`` of the ``Cluster``:
            #   a. ``Member`` doesn't have ``nosync`` tag set;
            #   b. PostgreSQL on the member is known to be running and accepting client connections.
            #   c. ``Member`` isn't supposed to stream from another standby (``replicatefrom`` tag).
            if member and row[sort_col] is not None and not self._should_cascade(members, replication, member):
                self.append(_Replica(row['pid'], row['application_name'],
                                     row['sync_state'], row[sort_col],
                                     bool(member.nofailover), member.sync_priority, member.site))

        # Prefer replicas with higher ``sync_priority`` value, in state ``sync``,
        # and higher values of ``write``/``flush``/``replay`` LSN.
        self.sort(key=lambda r: (r.sync_priority, r.sync_state, r.lsn), reverse=True)

        # When checking ``maximum_lag_on_syncnode`` we want to compare with the most
        # up-to-date replica otherwise with cluster LSN if there is only one replica.
        self.max_lsn = max(self, key=lambda x: x.lsn).lsn if len(self) > 1 else postgresql.last_operation()

    @staticmethod
    def _should_cascade(members: CaseInsensitiveDict, replication: CaseInsensitiveDict, member: Member) -> bool:
        """Check whether *member* is supposed to cascade from another standby node.

        :param members: members that are eligible to stream (state=running and don't have nosync tag)
        :param replication: state of ``pg_stat_replication``, already filtered by member names from *members*
        :param member: member that we want to check

        :returns: ``True`` if provided member should stream from other standby node in
                  the cluster (according to ``replicatefrom`` tag), because some standbys
                  in a chain already streaming from the primary, otherwise ``False``
        """
        if not member.replicatefrom or member.replicatefrom not in members:
            return False

        member = members[member.replicatefrom]
        if not member.replicatefrom:
            return member.name in replication

        return _ReplicaList._should_cascade(members, replication, member)


class _CheckpointerCheck(NamedTuple):
    """Verification that the checkpointer processed ``synchronous_standby_names``, see
    :meth:`SyncHandler._checkpointer_applied`.

    :ivar retry_at: :func:`time.monotonic` value ``loop_wait`` seconds after the submission, before which a failed
                    verification isn't retried.
    :ivar job: the verification in the thread pool, ``None`` once its success was accepted.
    :ivar stale: ``True`` after an empty value was requested or noticed. The result doesn't count, but a running job
                 is still waited for.
    """

    retry_at: float
    job: Optional['Future[bool]']
    stale: bool


def _verify_checkpointer(conn_kwargs: Dict[str, Any], expected: str) -> bool:
    """Check that the checkpointer processed a reload with a non-empty ``synchronous_standby_names``.

    Commits wait for synchronous replication only after the checkpointer processed the reload. The check runs in the
    thread pool. It requests a reload and two ``CHECKPOINT``. It waits at most :data:`CHECKPOINTER_CHECK_TIMEOUT`
    seconds until the reload is forwarded, and each statement after that gets a ``statement_timeout`` of the same
    length. Like Patroni's other queries, it keeps waiting while PostgreSQL doesn't respond at all, and connection
    timeouts don't cover host name resolution.

    :param conn_kwargs: parameters for new local connections.
    :param expected: the value that Patroni noticed, for the log.

    :returns: ``True`` if the checkpointer is known to have processed a reload with a non-empty value.
    """
    deadline = time.monotonic() + CHECKPOINTER_CHECK_TIMEOUT
    # psycopg 3 parses timestamptz values only in the ISO format
    conn_kwargs = {**conn_kwargs, 'options': '{0} -c DateStyle=ISO'.format(conn_kwargs.get('options', ''))}
    try:
        with get_connection_cursor(**conn_kwargs) as cur:
            # pg_reload_conf() is called only if the condition holds, a standby isn't reloaded
            cur.execute('SELECT pg_catalog.pg_conf_load_time(), pg_catalog.pg_postmaster_start_time(),'
                        ' pg_catalog.pg_reload_conf() WHERE NOT pg_catalog.pg_is_in_recovery()')
            loaded, started, requested = cur.fetchone() or (None, None, False)
            if not requested:
                raise PostgresException('PostgreSQL is in recovery or failed to request a reload')
            # The backend of a new connection loads the configuration again only when the postmaster forwards a reload
            # that started later. The postmaster signals the checkpointer in the same reload.
            while True:
                cur.execute('SELECT pg_catalog.pg_conf_load_time() <> %s', (loaded,))
                if (cur.fetchone() or (False,))[0]:
                    break
                if time.monotonic() >= deadline:
                    raise PostgresException('the reload was not forwarded in time')
                time.sleep(0.1)

        # each statement gets the full time, a retry would repeat both checkpoints
        options = '{0} -c statement_timeout={1}s'.format(conn_kwargs.get('options', ''), CHECKPOINTER_CHECK_TIMEOUT)
        # The postmaster finishes the reload, which signals the checkpointer, before it starts the next backend
        with get_connection_cursor(**{**conn_kwargs, 'options': options}) as cur:
            # commits wait for synchronous replication with any non-empty value
            cur.execute('SELECT pg_catalog.pg_postmaster_start_time() = %s AND NOT pg_catalog.pg_is_in_recovery()'
                        " AND pg_catalog.current_setting('synchronous_standby_names') <> ''", (started,))
            if not (cur.fetchone() or (False,))[0]:
                raise PostgresException('PostgreSQL was restarted or synchronous_standby_names is empty')
            # The checkpointer processes a reload before it starts a requested checkpoint, but the first request might
            # arrive just after that. The second one waits for a checkpoint that starts after the first one finished.
            cur.execute('CHECKPOINT')
            cur.execute('CHECKPOINT')
        return True
    except Exception as e:
        logger.warning('Failed to verify that checkpointer processed synchronous_standby_names=%s: %s', expected, e)
        return False


class SyncHandler(object):
    """Class responsible for working with the `synchronous_standby_names`.

    Sync standbys are chosen based on their state in `pg_stat_replication`.
    When `synchronous_standby_names` is changed we memorize the `_primary_flush_lsn`
    and the `current_state()` method will count newly added names as "sync" only when
    they reached memorized LSN and also reported as "sync" by `pg_stat_replication`.
    After an empty value replicas need more evidence, see `_process_first_admission()`."""

    def __init__(self, postgresql: 'Postgresql') -> None:
        self._postgresql = postgresql
        self._checkpointer_check: Optional[_CheckpointerCheck] = None  # outlives reset_state(), its job might run
        self.reset_state()

    def reset_state(self) -> None:
        """Forget everything known about ``synchronous_standby_names`` and replicas.

        Must be called when the node stops being a primary. Otherwise values cached during the previous primary
        tenure would be trusted after the next promotion. For example, if ``synchronous_standby_names`` set before
        promote is equal to the last value observed by the former primary, replicas would be counted as synchronous
        without reaching the WAL position of the new primary.
        """
        self._synchronous_standby_names: Optional[str] = None  # last known value of synchronous_standby_names
        self._ssn_data = deepcopy(_EMPTY_SSN)
        self._primary_flush_lsn = 0
        # position that each replication connection has to reach in quorum commit mode or during the first admission
        # keys: member names, values: (connection pid, LSN), pid is None if a new position has to be sampled
        self._replica_targets = CaseInsensitiveDict({})
        # "sync" replication connections, that were verified to reach self._primary_flush_lsn at some point
        self._ready_replicas = CaseInsensitiveDict({})  # keys: member names, values: connection pids
        self._ready_lsn_column = 'write_lsn'  # weakest pg_stat_replication column used to verify self._ready_replicas
        self._ready_quorum_commit = False  # quorum commit mode was used to verify self._ready_replicas and targets
        # synchronous_standby_names became stricter in quorum commit mode and the /sync key doesn't reflect it yet
        self._quorum_catchup_pending = False
        self._first_admission = False  # synchronous_standby_names was empty, see _process_first_admission()

    @property
    def quorum_catchup_pending(self) -> bool:
        """``True`` if quorum catch-up is pending, as of the last :meth:`current_state` call.

        It starts when ``synchronous_standby_names`` becomes stricter in quorum commit mode, see
        :func:`~patroni.quorum.quorum_catchup_required`. It ends when the ``/sync`` key reflects the stricter value,
        that is any ``len(voters) - quorum`` voters include the required number of nodes from
        ``synchronous_standby_names``. During the first admission it is pending in quorum commit mode, unless the
        ``/sync`` key is empty and a listed replica is confirmed, see :meth:`current_state`.
        """
        return self._quorum_catchup_pending

    def _handle_synchronous_standby_names_change(self) -> None:
        """Handles changes of "synchronous_standby_names" GUC.

        If "synchronous_standby_names" was changed, we need to check that newly added replicas have
        reached `self._primary_flush_lsn`. Only after that they could be counted as synchronous.

        In quorum commit mode a stricter value doesn't prove that remaining replicas have WAL that was acknowledged
        under the previous value. Therefore all of them need to reach `self._primary_flush_lsn` again and the quorum
        catch-up is pending until the ``/sync`` key reflects the new value. The same applies to the first value
        after :meth:`reset_state`, because the previous value is unknown. A less strict value doesn't change the
        position that remaining replicas have to reach, as long as they use the same replication connection.

        An empty value starts the first admission, until it completes targets are kept without quorum commit as well.
        """
        synchronous_standby_names = self._postgresql.synchronous_standby_names()
        if synchronous_standby_names == self._synchronous_standby_names:
            return

        unknown = self._synchronous_standby_names is None
        self._synchronous_standby_names = synchronous_standby_names
        if not synchronous_standby_names:
            self._first_admission = True
            if self._checkpointer_check:  # commits stop waiting once the checkpointer processes it
                self._checkpointer_check = self._checkpointer_check._replace(stale=True)
        if unknown and not synchronous_standby_names:
            return  # nothing to confirm, and during promotion the WAL marker below would fail in recovery
        ssn_data = self._ssn_data
        try:
            self._ssn_data = parse_sync_standby_names(synchronous_standby_names)
        except ValueError as e:
            logger.warning('%s', e)
            self._ssn_data = deepcopy(_EMPTY_SSN)

        catchup_required = unknown or bool(ssn_data.members) \
            and quorum_catchup_required(ssn_data.num, ssn_data.members, self._ssn_data.num, self._ssn_data.members)
        if global_config.is_quorum_commit_mode and self._ssn_data.members and catchup_required:
            self._ready_replicas.clear()
            self._quorum_catchup_pending = True

        # Invalidate cache of "sync" connections
        for app_name in list(self._ready_replicas.keys()):
            if app_name not in self._ssn_data.members:
                del self._ready_replicas[app_name]

        for app_name, (pid, _) in list(self._replica_targets.items()):
            # invalidated targets (pid is None) are kept, so that quorum commit doesn't use self._primary_flush_lsn
            if app_name not in self._ssn_data.members or (catchup_required if global_config.is_quorum_commit_mode
                                                          else not self._first_admission and pid is not None):
                del self._replica_targets[app_name]

        # Newly connected replicas will be counted as sync only when reached self._primary_flush_lsn
        self._primary_flush_lsn = self._postgresql.last_operation()
        # Ensure some WAL traffic to move replication
        self._postgresql.query("""DO $$
BEGIN
    SET local synchronous_commit = 'off';
    PERFORM * FROM pg_catalog.txid_current();
END;$$""")
        self._postgresql.reset_cluster_info_state(None)  # Reset internal cache to query fresh values

    def _participates(self, replica: _Replica) -> bool:
        """Check whether the walsender of *replica* counts for synchronous commits.

        :param replica: replica to check.

        :returns: ``True`` for the ``sync`` state without quorum commit, and for the ``quorum`` state with quorum
                  commit, regardless of the method that ``synchronous_standby_names`` still uses. If quorum commit is
                  emulated with the priority method, also for the ``sync`` and ``potential`` states.
        """
        if not global_config.is_quorum_commit_mode:
            return replica.sync_state == 'sync'
        return replica.sync_state == 'quorum'\
            or (not self._postgresql.supports_quorum_commit and replica.sync_state in ('sync', 'potential'))

    def _process_first_admission(self, cluster: Cluster, replica_list: _ReplicaList) -> None:
        """Flags replicas as truly "synchronous" after an empty ``synchronous_standby_names``.

        PostgreSQL processes might apply a named value at different times, therefore a replica has to reach the WAL
        position sampled after its walsender was seen counting for commits, see :meth:`_participates`. It is not a
        proof that commits wait for synchronous replication by then. Nothing is admitted until monitoring sees the
        value that Patroni requested. The first admission completes when the ``/sync`` key lists the required number
        of admitted replicas and its quorum reflects ``synchronous_standby_names``.

        While the ``/sync`` key lists no standby, the position is sampled only after the checkpointer is known to have
        processed a non-empty value, see :meth:`_checkpointer_applied`. This applies after a restart as well, because
        Patroni doesn't know whether the value was set just before, see :meth:`current_state`.

        :param cluster: current cluster topology from DCS
        :param replica_list: collection of replicas that we want to evaluate.
        """
        # with a value left by quorum commit, listed replicas didn't have to acknowledge each commit
        left_by_quorum_commit = not global_config.is_quorum_commit_mode\
            and self._ssn_data.num < len(self._ssn_data.members)

        # Invalidate the evidence of a replica that doesn't count for commits, unless the /sync key lists the admitted
        # replica and the value wasn't left by quorum commit. Before the WAL position is queried, which might fail.
        participating = CaseInsensitiveSet([r.application_name for r in replica_list if self._participates(r)])
        for name in list(self._replica_targets.keys()):
            if name not in participating\
                    and (name not in self._ready_replicas or not cluster.sync.matches(name) or left_by_quorum_commit):
                self._ready_replicas.pop(name, None)
                self._replica_targets[name] = (None, 0)

        # a pending check holds back admissions, evidence was still invalidated above
        if self._ssn_data.members and not cluster.sync.voters and not self._checkpointer_applied():
            self._ready_replicas.clear()
            return

        applied = self._synchronous_standby_names == (self._postgresql.config.requested_synchronous_standby_names or '')
        wal_position: Optional[int] = None  # read at most once, when the first new target is needed
        for replica in replica_list:
            name = replica.application_name
            if self._ready_replicas.get(name, replica.pid) != replica.pid:  # a new connection has to be admitted again
                del self._ready_replicas[name]
            if not applied or name in self._ready_replicas or name not in self._ssn_data.members:
                continue
            pid, lsn = self._replica_targets.get(name, (None, 0))  # a missing target is like an invalidated one
            if pid != replica.pid and name in participating:
                if wal_position is None:  # the cached position was read before pg_stat_replication
                    self._postgresql.reset_cluster_info_state(None)
                    wal_position = self._postgresql.last_operation()
                pid, lsn = replica.pid, wal_position
            self._replica_targets[name] = (pid, lsn)
            if pid == replica.pid and replica.lsn >= lsn:  # the current connection reached its own target
                self._ready_replicas[name] = replica.pid

        # targets stay authoritative until then, e.g. if updating the /sync key failed and synchronous_commit changed,
        # and while a value left by quorum commit is in place, because the regular checks trust the /sync key
        numsync = min(self._ssn_data.num, len(self._ssn_data.members))
        if self._ssn_data.members and not left_by_quorum_commit and self._sync_key_reflects_value(cluster)\
                and len(CaseInsensitiveSet(cluster.sync.voters) & self._ready_replicas.keys()) >= numsync:
            self._first_admission = False

    def _sync_key_reflects_value(self, cluster: Cluster) -> bool:
        """Check whether the ``/sync`` key reflects ``synchronous_standby_names``.

        :param cluster: current cluster topology from DCS

        :returns: ``True`` if any ``len(voters) - quorum`` voters from the ``/sync`` key include the required number of
                  nodes from ``synchronous_standby_names``, see :func:`~patroni.quorum.quorum_catchup_required`.
        """
        voters = CaseInsensitiveSet(cluster.sync.voters)
        # the /sync key can't lose commits that reached len(voters) - quorum voters
        return not quorum_catchup_required(len(voters) - cluster.sync.quorum, voters,
                                           min(self._ssn_data.num, len(self._ssn_data.members)), self._ssn_data.members)

    def _checkpointer_applied(self) -> bool:
        """Check that the checkpointer is known to have processed a non-empty ``synchronous_standby_names``.

        A job in the thread pool verifies it, see :func:`_verify_checkpointer`. It starts only when PostgreSQL runs as a
        primary. Its result stops counting when Patroni requests an empty value, even if monitoring doesn't notice it,
        or when monitoring notices one. Other changes keep it, because the checkpointer only tracks whether the value
        is empty. Only one job runs at a time, and a failed one is retried no earlier than ``loop_wait`` seconds after
        it was submitted.

        When a success is accepted, admissions and targets are invalidated, so that replicas have to reach a WAL
        position sampled afterwards.

        :returns: ``True`` if the verification succeeded.
        """
        if not self._postgresql.get_primary_timeline():  # still in recovery, e.g. during promotion
            return False
        check = self._checkpointer_check
        if check and not check.stale:
            if not check.job:
                return True
            if check.job.done() and not check.job.result() and time.monotonic() >= check.retry_at:
                check = None
        elif check and check.job and not check.job.done():
            return False
        else:
            check = None

        if not check:
            job = thread_pool.get_executor().submit(_verify_checkpointer, self._postgresql.connection_pool.conn_kwargs,
                                                    self._synchronous_standby_names or '')
            self._checkpointer_check = check = _CheckpointerCheck(
                time.monotonic() + global_config.get_int('loop_wait', 10), job, stale=False)
        if check.job and check.job.done() and check.job.result():
            logger.info('Checkpointer processed a non-empty synchronous_standby_names')
            self._checkpointer_check = check._replace(job=None)
            self._ready_replicas.clear()
            self._replica_targets.update({name: (None, 0) for name in self._replica_targets})
            return True
        return False

    def _process_replica_readiness(self, cluster: Cluster, replica_list: _ReplicaList) -> None:
        """Flags replicas as truly "synchronous" when they have caught up with ``_primary_flush_lsn``.

        :param cluster: current cluster topology from DCS
        :param replica_list: collection of replicas that we want to evaluate.
        """
        # reaching write_lsn doesn't prove a flush, but reaching replay_lsn does
        if _LSN_COLUMNS.index(replica_list.sort_col) > _LSN_COLUMNS.index(self._ready_lsn_column):
            self._ready_replicas.clear()
        self._ready_lsn_column = replica_list.sort_col
        # readiness doesn't carry over: quorum standbys can miss commits, and without quorum commit /sync is trusted
        if self._ready_quorum_commit != global_config.is_quorum_commit_mode:
            self._ready_replicas.clear()
            # invalidated, not removed: without an entry the quorum commit branch would use _primary_flush_lsn
            self._replica_targets.update({name: (None, 0) for name in self._replica_targets})
        self._ready_quorum_commit = global_config.is_quorum_commit_mode
        if self._first_admission:
            return self._process_first_admission(cluster, replica_list)
        for replica in replica_list:
            # a new replication connection, e.g. after reinitialize, has to be confirmed again
            if self._ready_replicas.get(replica.application_name, replica.pid) != replica.pid:
                del self._ready_replicas[replica.application_name]
            # if standby name is listed in the /sync key we can count it as synchronous, otherwise
            # it becomes really synchronous when sync_state = 'sync' and it is known that it managed to catch up
            if replica.application_name not in self._ready_replicas\
                    and replica.application_name in self._ssn_data.members:
                if global_config.is_quorum_commit_mode:
                    # When quorum commit is enabled we can't check against cluster.sync because nodes
                    # are written there when at least one of them caught up with _primary_flush_lsn.
                    pid, lsn = self._replica_targets.get(replica.application_name,
                                                         (replica.pid, self._primary_flush_lsn))
                    if pid != replica.pid:  # the new connection might lack WAL acknowledged by the old one
                        lsn = self._postgresql.last_operation()
                    self._replica_targets[replica.application_name] = (replica.pid, lsn)
                    if replica.lsn >= lsn and self._participates(replica):
                        self._ready_replicas[replica.application_name] = replica.pid
                elif cluster.sync.matches(replica.application_name)\
                        or replica.sync_state == 'sync' and replica.lsn >= self._primary_flush_lsn:
                    # if standby name is listed in the /sync key we can count it as synchronous, otherwise it becomes
                    # "really" synchronous when sync_state = 'sync' and we known that it managed to catch up
                    self._ready_replicas[replica.application_name] = replica.pid

    @staticmethod
    def pick_replicas_site_balanced(current_site: str, replicas: List[_Replica]) -> List[_Replica]:
        """Order *replicas* round-robin across sites, for the ``balanced`` mode of ``synchronous_cross_site``.

        The first replica of each remote site comes first, then the first replica of *current_site*, then the second
        replica of each remote site, and so on. Remote sites are ordered by their first replica in *replicas*.
        Replicas without a site are added at the end.

        :param current_site: site of the primary.
        :param replicas: replicas sorted by preference.

        :returns: *replicas* in the round-robin order, keeping their order within each site.
        """
        site_replicas: OrderedDict[str, List[_Replica]] = OrderedDict()
        for replica in replicas:
            site_replicas.setdefault(replica.site or '', []).append(replica)

        remote_lists = [val for site, val in site_replicas.items() if site not in (current_site, '')]
        all_iters = remote_lists + [site_replicas.get(current_site, [])]
        result = [replica for vals in zip_longest(*all_iters) for replica in vals if replica is not None]

        return result + site_replicas.get('', [])

    def current_state(self, cluster: Cluster) -> _SyncState:
        """Find the best candidates to be the synchronous standbys.

        Current synchronous standby is always preferred, unless it has disconnected or does not want to be a
        synchronous standby any longer.

        Standbys are selected based on values from the global configuration:

            - ``maximum_lag_on_syncnode``: would help swapping unhealthy sync replica in case it stops
              responding (or hung). Please set the value high enough, so it won't unnecessarily swap sync
              standbys during high loads. Any value less or equal to ``0`` keeps the behavior backwards compatible.
              Please note that it will also not swap sync standbys when all replicas are hung.

            - ``synchronous_node_count``: controls how many nodes should be set as synchronous.

        :param cluster: current cluster topology from DCS

        :returns: current synchronous replication state as a :class:`_SyncState` object
        """
        # The previous value is unknown after a restart. Unless the /sync key lists a standby, the checkpointer might
        # not have processed a named value yet.
        if self._synchronous_standby_names is None and not cluster.sync.voters:
            self._first_admission = True
        self._handle_synchronous_standby_names_change()

        replica_list = _ReplicaList(self._postgresql, cluster)
        self._process_replica_readiness(cluster, replica_list)

        active = CaseInsensitiveSet()
        sync_confirmed = CaseInsensitiveSet()

        sync_node_count = global_config.synchronous_node_count if self._postgresql.supports_multiple_sync else 1
        sync_node_maxlag = global_config.maximum_lag_on_syncnode

        # Prefer members without nofailover tag. We are relying on the fact that sorts are guaranteed to be stable.
        # Lagging replicas are skipped before the site-based ordering, otherwise balanced could skip a healthy site.
        sorted_replicas = [node for node in sorted(replica_list, key=lambda x: x.nofailover)
                           if sync_node_maxlag <= 0 or replica_list.max_lsn - node.lsn <= sync_node_maxlag]
        current_site_replicas: List[_Replica] = [r for r in sorted_replicas if r.site == self._postgresql.site]
        remote_replicas: List[_Replica] = [r for r in sorted_replicas if r.site and r.site != self._postgresql.site]
        additional_replicas: List[_Replica] = []

        cross_site_mode = global_config.sync_cross_site_mode

        if not self._postgresql.site or cross_site_mode == SyncCrossSiteMode.ANY:
            selection_order = sorted_replicas
        elif cross_site_mode == SyncCrossSiteMode.BALANCED:
            selection_order = self.pick_replicas_site_balanced(self._postgresql.site, sorted_replicas)
        elif cross_site_mode in (SyncCrossSiteMode.REMOTE_ONLY, SyncCrossSiteMode.PREFER_REMOTE):
            selection_order = remote_replicas
            if cross_site_mode == SyncCrossSiteMode.PREFER_REMOTE:
                additional_replicas = current_site_replicas
        else:  # SyncCrossSiteMode.LOCAL_ONLY, SyncCrossSiteMode.PREFER_LOCAL
            selection_order = current_site_replicas
            if cross_site_mode == SyncCrossSiteMode.PREFER_LOCAL:
                additional_replicas = remote_replicas

        # Replicas from the other sites only make up for missing promotable replicas.
        additional_count = max(0, sync_node_count - sum(not node.nofailover for node in selection_order))
        # Promotable replicas first, the site-based order is kept otherwise.
        candidates = sorted(selection_order + additional_replicas[:additional_count], key=lambda x: x.nofailover)
        for replica in candidates:
            if global_config.is_quorum_commit_mode:
                # We do not add nodes with `nofailover` enabled because that reduces availability.
                # We need to check LSN quorum only among nodes that are promotable because
                # there is a chance that a non-promotable node is ahead of a promotable one.
                if not replica.nofailover or len(active) < sync_node_count:
                    if replica.application_name in self._ready_replicas:
                        sync_confirmed.add(replica.application_name)
                    active.add(replica.application_name)
            else:
                active.add(replica.application_name)
                if replica.sync_state == 'sync' and replica.application_name in self._ready_replicas:
                    sync_confirmed.add(replica.application_name)
                if len(active) >= sync_node_count:
                    break

        if self._first_admission:
            # voters in the /sync key might lack WAL that wasn't replicated synchronously, but the first update of an
            # empty /sync key sets the quorum according to the number of confirmed replicas
            self._quorum_catchup_pending = global_config.is_quorum_commit_mode and bool(self._ssn_data.members)\
                and (not sync_confirmed or bool(cluster.sync.voters))
        elif self._quorum_catchup_pending:
            self._quorum_catchup_pending = not self._sync_key_reflects_value(cluster)

        # We need to handle old case of synchronous_standby_names='*' and when Patroni is restarted while PostgreSQL
        # is running and replace it with __patroni_strict_sync_replica_placeholder__. It requires having non-empty
        # value of _SyncState.sync which doesn't match any exiting cluster members.
        sync = CaseInsensitiveSet([SYNC_STRICT_PLACEHOLDER]) if self._ssn_data.has_star else self._ssn_data.members
        return _SyncState(self._ssn_data.sync_type, self._ssn_data.num, sync, sync_confirmed, active)

    def set_synchronous_standby_names(self, sync: Collection[str], num: Optional[int] = None) -> None:
        """Constructs and sets ``synchronous_standby_names`` GUC value.

        .. note::
            standbys in ``synchronous_standby_names`` will be sorted by name.

        :param sync: set of nodes to sync to
        :param num: specifies number of nodes to sync to. The *num* is set only in case if quorum commit is enabled
        """
        # Update synchronized_standby_slots in _server_parameters first (no reload yet) so
        # that the subsequent set_synchronous_standby_names() reload picks up both changes.
        slots_changed = self._postgresql.slots_handler.update_synchronized_standby_slots(sync, num)

        # Special case. If sync nodes set is empty but requested num of sync nodes >= 1
        # we want to set synchronous_standby_names to '__patroni_strict_sync_replica_placeholder__'
        sync_strict = '*' in sync or num and num >= 1 and not sync
        if sync_strict:
            sync = [SYNC_STRICT_PLACEHOLDER]
        else:
            # PostgreSQL applies the requested value even if monitoring never sees it
            self._first_admission = self._first_admission or not sync
            if self._first_admission:  # replicas that the value doesn't list lose their evidence
                listed = CaseInsensitiveSet(sync)
                for name in [name for name in self._ready_replicas if name not in listed]:
                    del self._ready_replicas[name]
                self._replica_targets.update({name: (None, 0) for name in self._replica_targets if name not in listed})
            sync = [quote_standby_name(x) for x in sorted(sync)]

        if self._postgresql.supports_multiple_sync and len(sync) > 1:
            if num is None:
                num = len(sync)
            sync_param = ','.join(sync)
        else:
            sync_param = next(iter(sync), None)

        if self._postgresql.supports_multiple_sync and (global_config.is_quorum_commit_mode and sync or len(sync) > 1):
            prefix = 'ANY ' if global_config.is_quorum_commit_mode and self._postgresql.supports_quorum_commit else ''
            sync_param = f'{prefix}{num} ({sync_param})'

        if sync_param is not None:
            logger.info("Assigning synchronous_standby_names to %s", sync_param)

        # Update synchronous_standby_names - this will reload if SSN changed,
        # which also applies any pending synchronized_standby_slots change.
        ssn_changed = self._postgresql.config.set_synchronous_standby_names(sync_param)
        if ssn_changed and not sync_param and self._checkpointer_check:  # unchanged requests keep the retry pacing
            self._checkpointer_check = self._checkpointer_check._replace(stale=True)

        # If only synchronized_standby_slots changed (SSN didn't), trigger a reload to apply it.
        if slots_changed and not ssn_changed and self._postgresql.state == PostgresqlState.RUNNING:
            self._postgresql.config.write_postgresql_conf()
            self._postgresql.reload()

        if not (ssn_changed
                and self._postgresql.state == PostgresqlState.RUNNING
                and self._postgresql.is_primary()) or sync_strict:
            return

        time.sleep(0.1)  # Usually it takes 1ms to reload postgresql.conf, but we will give it 100ms

        # Reset internal cache to query fresh values
        self._postgresql.reset_cluster_info_state(None)

        # timeline == 0 -- indicates that this is the replica
        if self._postgresql.get_primary_timeline() > 0:
            self._handle_synchronous_standby_names_change()
