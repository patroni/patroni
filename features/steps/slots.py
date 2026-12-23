import json
import os
import shutil
import signal
import subprocess
import time

from behave import step, then

import patroni.psycopg as pg


@step('I create a logical {slot_type} slot {slot_name} on {pg_name:name} with the {plugin:w} plugin')
def create_logical_replication_slot(context, slot_type, slot_name, pg_name, plugin):
    failover = ', failover=>true' if slot_type == 'failover' else ''
    try:
        context.pctl.query(pg_name, f"SELECT pg_create_logical_replication_slot('{slot_name}', '{plugin}'{failover})")
    except pg.Error as e:
        assert False, "Error creating slot {0} on {1} with plugin {2}: {3}".format(slot_name, pg_name, plugin, e)


@step('{pg_name:name} has a {slot_type:w} replication slot named {slot_name}'
      ' with the {plugin:w} plugin after {time_limit:d} seconds')
@then('{pg_name:name} has a {slot_type:w} replication slot named {slot_name}'
      ' with the {plugin:w} plugin after {time_limit:d} seconds')
def has_logical_replication_slot(context, slot_type, pg_name, slot_name, plugin, time_limit):
    synced = ', synced' if slot_type == 'synced' and context.pctl.server_version >= 170000 else ''
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    while time.monotonic() < max_time:
        try:
            if synced:
                try:
                    context.pctl.query(pg_name, "SELECT pg_sync_replication_slots()")
                except Exception:
                    pass
            row = context.pctl.query(pg_name, (f"SELECT slot_type, plugin{synced} FROM pg_replication_slots"
                                               f" WHERE slot_name = '{slot_name}'")).fetchone()
            if row:
                assert row[0] == "logical", f"Replication slot {slot_name} isn't a logical but {row[0]}"
                assert row[1] == plugin, f"Replication slot {slot_name} using plugin {row[1]} rather than {plugin}"
                if not synced or row[2]:
                    return
        except Exception:
            pass
        time.sleep(1)
    assert False, f"Error looking for slot {slot_name} on {pg_name} with plugin {plugin}"


@step('{pg_name:name} does not have a replication slot named {slot_name:w}')
@then('{pg_name:name} does not have a replication slot named {slot_name:w}')
def does_not_have_replication_slot(context, pg_name, slot_name):
    try:
        row = context.pctl.query(pg_name, ("SELECT 1 FROM pg_replication_slots"
                                           " WHERE slot_name = '{0}'").format(slot_name)).fetchone()
        assert not row, "Found unexpected replication slot named {0}".format(slot_name)
    except pg.Error:
        assert False, "Error looking for slot {0} on {1}".format(slot_name, pg_name)


@step('{slot_type:w} slot {slot_name:w} is in sync between '
      '{pg_name1:name} and {pg_name2:name} after {time_limit:d} seconds')
def slots_in_sync(context, slot_type, slot_name, pg_name1, pg_name2, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    column = 'confirmed_flush_lsn' if slot_type.lower() == 'logical' else 'restart_lsn'
    query = f"SELECT {column} FROM pg_replication_slots WHERE slot_name = '{slot_name}'"
    server_version = context.pctl.server_version
    while time.monotonic() < max_time:
        if server_version >= 170000 and slot_type.lower() == 'logical':
            try:
                context.pctl.query(pg_name2, "SELECT pg_sync_replication_slots()")
            except Exception:
                pass
        try:
            slot1 = context.pctl.query(pg_name1, query).fetchone()
            slot2 = context.pctl.query(pg_name2, query).fetchone()
            if slot1[0] == slot2[0]:
                return
        except Exception:
            pass
        time.sleep(1)
    assert False, \
        f"{slot_type} slot {slot_name} is not in sync between {pg_name1} and {pg_name2} after {time_limit} seconds"


@step('I get all changes from logical slot {slot_name:w} on {pg_name:name}')
def logical_slot_get_changes(context, slot_name, pg_name):
    context.pctl.query(pg_name, "SELECT * FROM pg_logical_slot_get_changes('{0}', NULL, NULL)".format(slot_name))


def _start_logical_consumer(context, slot_name, pg_name):
    """Start pg_recvlogical on the slot and return it with the PID of its logical walsender."""
    kwargs = context.pctl.connection_kwargs(pg_name)
    env = os.environ.copy()
    for key in ('host', 'port', 'user', 'password', 'sslmode', 'sslrootcert', 'sslcert', 'sslkey'):
        if kwargs.get(key) is not None:
            env['PG' + key.upper()] = str(kwargs[key])
    receiver = subprocess.Popen(['pg_recvlogical', '--start', '--no-loop', '--status-interval=1',
                                 '--slot', slot_name, '--dbname', kwargs['dbname'], '--file', os.devnull],
                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env)
    try:
        deadline = time.monotonic() + 10 * context.timeout_multiplier
        while time.monotonic() < deadline and receiver.poll() is None:
            row = context.pctl.query(pg_name, "SELECT active_pid FROM pg_replication_slots"
                                     " WHERE slot_name = '{0}'".format(slot_name)).fetchone()
            if row and row[0]:
                return receiver, row[0]
            time.sleep(0.1)
        error = receiver.communicate(timeout=1)[1].decode('utf-8', 'replace') if receiver.poll() is not None else ''
        raise AssertionError('Logical walsender did not start: ' + error)
    except BaseException:
        _stop_logical_consumer(receiver)
        raise


def _stop_logical_consumer(receiver):
    if receiver.poll() is None:
        receiver.send_signal(signal.SIGCONT)  # a stopped process would not handle SIGTERM
        receiver.terminate()
    try:
        receiver.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        receiver.kill()
        receiver.communicate()


@step('pg_recvlogical is available')
def pg_recvlogical_is_available(context):
    if os.name != 'posix' or not shutil.which('pg_recvlogical'):
        context.scenario.skip('logical walsender termination requires POSIX and pg_recvlogical')


@step('I start a stalled logical consumer on slot {slot_name:w} of {pg_name:name}')
def start_stalled_logical_consumer(context, slot_name, pg_name):
    # With the receiver stopped and a large backlog to decode the walsender blocks on the socket write
    # and can't finish on its own when the primary shuts down.
    receiver, _ = _start_logical_consumer(context, slot_name, pg_name)
    context.logical_consumer = receiver
    context.add_cleanup(_stop_logical_consumer, receiver)
    receiver.send_signal(signal.SIGSTOP)
    context.pctl.query(pg_name, "CREATE TABLE IF NOT EXISTS public.logical_backlog(payload text)")
    context.pctl.query(pg_name, "INSERT INTO public.logical_backlog"
                       " SELECT repeat('x', 1000) FROM generate_series(1, 20000)")


@step('the stalled logical consumer is disconnected after {time_limit:d} seconds')
def stalled_logical_consumer_disconnected(context, time_limit):
    receiver = context.logical_consumer
    receiver.send_signal(signal.SIGCONT)
    try:
        receiver.wait(timeout=time_limit * context.timeout_multiplier)
    except subprocess.TimeoutExpired:
        assert False, f'The logical consumer is still connected after {time_limit} seconds'


@step('I drop the stalled logical consumer backlog on {pg_name:name}')
def drop_logical_backlog(context, pg_name):
    context.pctl.query(pg_name, "DROP TABLE IF EXISTS public.logical_backlog")


@step('I get all changes from physical slot {slot_name:w} on {pg_name:name}')
def physical_slot_get_changes(context, slot_name, pg_name):
    context.pctl.query(pg_name, f"SELECT * FROM pg_replication_slot_advance('{slot_name}', pg_current_wal_lsn())")


@step('{pg_name:name} has a physical replication slot named {slot_name} after {time_limit:d} seconds')
def has_physical_replication_slot(context, pg_name, slot_name, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    query = f"SELECT * FROM pg_catalog.pg_replication_slots WHERE slot_type = 'physical' AND slot_name = '{slot_name}'"
    while time.monotonic() < max_time:
        try:
            row = context.pctl.query(pg_name, query).fetchone()
            if row:
                return
        except Exception:
            pass
        time.sleep(1)
    assert False, f"Physical slot {slot_name} doesn't exist after {time_limit} seconds"


@step('physical replication slot named {slot_name} on {pg_name:name} has no xmin value after {time_limit:d} seconds')
def physical_slot_no_xmin(context, pg_name, slot_name, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    query = "SELECT xmin FROM pg_catalog.pg_replication_slots WHERE slot_type = 'physical'" +\
        f" AND slot_name = '{slot_name}'"
    exists = False
    while time.monotonic() < max_time:
        try:
            row = context.pctl.query(pg_name, query).fetchone()
            exists = bool(row)
            if exists and row[0] is None:
                return
        except Exception:
            pass
        time.sleep(1)
    assert False, f"Physical slot {slot_name} doesn't exist after {time_limit} seconds" if not exists \
        else f"Physical slot {slot_name} has xmin value after {time_limit} seconds"


@step('"{name}" key in DCS has {subkey} in {key:w}')
def dcs_key_contains(context, name, subkey, key):
    response = json.loads(context.dcs_ctl.query(name))
    assert key in response and subkey in response[key], f"{name} key in DCS doesn't have {subkey} in {key}"


@step('"{name}" key in DCS has {subkey} in {key:w} after {time_limit:d} seconds')
def dcs_key_contains_after(context, name, subkey, key, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    while time.monotonic() < max_time:
        try:
            dcs_key_contains(context, name, subkey, key)
            return
        except AssertionError:
            time.sleep(1)
    dcs_key_contains(context, name, subkey, key)


@step('"{name}" key in DCS does not have {subkey} in {key:w}')
def dcs_key_does_not_contain(context, name, subkey, key):
    response = json.loads(context.dcs_ctl.query(name))
    assert key not in response or subkey not in response[key], f"{name} key in DCS has {subkey} in {key}"


@then("synchronized_standby_slots on {name:2} is set to '{value}' after {time_limit:d} seconds")
def check_synchronized_standby_slots(context, name, value, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    expected = set(value.split(',')) if value else set()
    actual = None
    while time.monotonic() < max_time:
        try:
            actual = context.pctl.query(name, "SHOW synchronized_standby_slots").fetchone()[0]
            if set(actual.split(',')) - {''} == expected:
                return
        except Exception:
            pass
        time.sleep(1)
    assert False, (f"synchronized_standby_slots on {name} is not set to '{value}' "
                   f"(found '{actual}') after {time_limit} seconds")


@then('synchronized_standby_slots on {name:2} is empty after {time_limit:d} seconds')
def check_synchronized_standby_slots_empty(context, name, time_limit):
    time_limit *= context.timeout_multiplier
    max_time = time.monotonic() + int(time_limit)
    actual = None
    while time.monotonic() < max_time:
        try:
            actual = context.pctl.query(name, "SHOW synchronized_standby_slots").fetchone()[0]
            if not actual:
                return
        except Exception:
            pass
        time.sleep(1)
    assert False, (f"synchronized_standby_slots on {name} is not empty "
                   f"(found '{actual}') after {time_limit} seconds")


@then('synchronized_standby_slots on {name:2} matches existing physical slots')
def check_synchronized_standby_slots_match_physical(context, name):
    """Assert every name in synchronized_standby_slots corresponds to a real physical slot.

    This is the killer assertion for the slot-naming regression where
    quoted member names (e.g. ``"postgres-1"``) were fed through
    ``slot_name_from_member_name`` producing garbage like ``u0034postgres_1u0034``."""
    declared_raw = context.pctl.query(name, "SHOW synchronized_standby_slots").fetchone()[0]
    declared = set(s for s in declared_raw.split(',') if s)
    if not declared:
        return
    actual_slots = {row[0] for row in context.pctl.query(
        name, "SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'physical'"
    ).fetchall()}
    assert declared.issubset(actual_slots), (f"synchronized_standby_slots on {name} (={declared}) "
                                             f"does not match existing physical slots (={actual_slots})")
