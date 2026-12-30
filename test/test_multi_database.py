"""pg_net.database_name lists several databases, each one gets its own worker"""

import contextlib
import os
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from cluster import server_log_text
from common import wait_until
from test_http_retry import request_count
from test_http_retry import serve as serve_flaky

BAD_VALUE = 'invalid value for parameter "pg_net.database_name"'
SYNTAX = "List syntax is invalid."
EMPTY_NAME = "A database name is empty."
TOO_MANY = "At most 32 databases can be listed."

LONG_NAME = "x" * 64

OK_URL = "http://localhost:8080/pathological?status=200"

# only needs to not clash with the other servers of the tests
RETRY_PORT = 8093


def names(count):
    return ", ".join(f"db{i}" for i in range(count))


def query(sql, params=None, dbname="postgres"):
    """
    Runs one statement on a new connection, which also wakes a postmaster that
    is late to start a worker
    """
    with psycopg.connect(dbname=dbname, autocommit=True) as conn:
        cursor = conn.execute(sql, params)
        return cursor.fetchall() if cursor.description else None


def value(sql, params=None, dbname="postgres"):
    return query(sql, params, dbname)[0][0]


def set_list(database_names):
    literal = database_names.replace("'", "''")
    query(f"alter system set pg_net.database_name to '{literal}'")


def data_directory():
    return Path(value("show data_directory"))


def write_list_unchecked(database_names):
    """ALTER SYSTEM rejects an invalid value, a hand-edited file does not"""
    with open(data_directory() / "postgresql.auto.conf", "a") as conf:
        conf.write(f"pg_net.database_name = '{database_names}'\n")


def worker_pids():
    """The worker processes, also the ones that are not connected and so not in pg_stat_activity"""
    postmaster = (data_directory() / "postmaster.pid").read_text().split()[0]
    children = Path(f"/proc/{postmaster}/task/{postmaster}/children").read_text()
    pids = set()
    for pid in children.split():
        try:
            title = Path(f"/proc/{pid}/cmdline").read_bytes()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if b"pg_net" in title:
            pids.add(int(pid))
    return pids


def workers():
    """The (database, pid) of every connected worker"""
    return query("""
        select datname, pid from pg_stat_activity
        where backend_type ilike '%pg_net%' and datname is not null
        order by datname
    """)


def failed_worker_exits():
    return sum(
        "pg_net" in line and "exited with exit code 1" in line
        for line in server_log_text().splitlines()
    )


def worker_databases():
    return [database for database, _ in workers()]


def wait_for_workers(*databases, processes=None, gone=frozenset()):
    """
    Waits for one worker in each of `databases`, `processes` worker processes in
    total and none of the pids in `gone`
    """
    expected = sorted(databases)
    processes = len(databases) if processes is None else processes

    wait_until(
        lambda: (worker_databases(), worker_pids()),
        lambda state: (
            sorted(state[0]) == expected
            and len(state[1]) == processes
            and not state[1] & gone
        ),
        timeout=90,
        description=f"{processes} workers, connected to {expected}",
    )


def restart_workers(*databases, processes=None):
    old = frozenset(worker_pids())
    query("select net.worker_restart()")
    wait_for_workers(*databases, processes=processes, gone=old)


def serve(*databases, processes=None):
    set_list(", ".join(databases))
    restart_workers(*databases, processes=processes)


def serve_idle(*databases):
    """
    Also gives the workers time to finish the scan that every start makes, so
    that only a wake can deliver what is requested afterwards
    """
    serve(*databases)
    time.sleep(2)


def request(database, url=OK_URL, max_retries=0):
    return value(
        "select net.http_get(%s, max_retries := %s)",
        (url, max_retries),
        dbname=database,
    )


def wait_for_response(database, request_id, timeout=30):
    wait_until(
        lambda: query(
            "select status_code from net._http_response where id = %s",
            (request_id,),
            dbname=database,
        ),
        lambda rows: rows == [(200,)],
        timeout=timeout,
        description=f"a response to request {request_id} in {database}",
    )


def queue_length(database):
    return value("select count(*) from net.http_request_queue", dbname=database)


def unique(label):
    return f"{label}_{uuid.uuid4().hex[:8]}"


@pytest.fixture
def new_database():
    """
    Creates databases with the extension. Afterwards the default list is served
    again by one worker and the databases are gone.
    """
    query("create extension if not exists pg_net")
    created = []

    def create(label="multi"):
        name = unique(label)
        query(f'create database "{name}"')
        created.append(name)
        query("create extension pg_net", dbname=name)
        return name

    yield create

    query("alter system reset pg_net.database_name")
    restart_workers("postgres")
    for name in created:
        query(f'drop database if exists "{name}" with (force)')
    query("drop extension pg_net cascade")


@pytest.fixture
def restored_list():
    yield

    query("alter system reset pg_net.database_name")
    query("select pg_reload_conf()")


@pytest.mark.parametrize(
    "bad, detail",
    [
        ("a b", SYNTAX),
        ("a,", SYNTAX),
        ('"a', SYNTAX),
        ('""', EMPTY_NAME),
        ('a, ""', EMPTY_NAME),
        (LONG_NAME, f'Database name "{LONG_NAME}" is too long.'),
        ("a, b, a", 'Database "a" is listed more than once.'),
        ('a, "a"', 'Database "a" is listed more than once.'),
        (names(33), TOO_MANY),
    ],
)
def test_invalid_lists_are_rejected(restored_list, bad, detail):
    with pytest.raises(psycopg.errors.InvalidParameterValue) as excinfo:
        set_list(bad)

    diag = excinfo.value.diag
    assert diag.message_primary == f'{BAD_VALUE}: "{bad}"'
    assert diag.message_detail == detail


@pytest.mark.parametrize(
    "good",
    [
        "",
        "postgres, Postgres",
        ' "my db" , "a,b", c ',
        "x" * 63,
        names(32),
    ],
)
def test_valid_lists_are_accepted(restored_list, good):
    set_list(good)


def test_invalid_list_on_reload_keeps_the_old_list(restored_list):
    before = server_log_text().count(BAD_VALUE)

    write_list_unchecked("one two")
    query("select pg_reload_conf()")

    wait_until(
        lambda: server_log_text().count(BAD_VALUE),
        lambda count: count > before,
        description="the postmaster to reject the list",
    )
    assert value("show pg_net.database_name") == "postgres"


def test_invalid_list_at_startup_falls_back_to_postgres(restored_list, tmp_path):
    directory = data_directory()
    # the log collector is not up yet when the library is loaded
    start_log = tmp_path / "start.log"

    write_list_unchecked("one two")
    subprocess.run(
        ["pg_ctl", "restart", "-w", "-D", directory, "-l", start_log], check=True
    )

    output = start_log.read_text()
    assert f'WARNING:  {BAD_VALUE}: "one two"' in output
    assert f"DETAIL:  {SYNTAX}" in output
    assert value("show pg_net.database_name") == "postgres"


def test_single_name_runs_exactly_one_worker_process(new_database):
    restart_workers("postgres")

    time.sleep(2)
    assert len(worker_pids()) == 1


def test_each_listed_database_gets_its_own_worker(new_database):
    first, second = new_database(), new_database()

    serve("postgres", first, second)


def test_request_committed_while_the_worker_is_down_is_processed(new_database):
    other = new_database()
    serve("postgres", other)

    for _ in range(10):
        pid = dict(workers())[other]
        query("select pg_terminate_backend(%s, 10000)", (pid,))

        wait_for_response(other, request(other), timeout=10)
        wait_for_workers("postgres", other, gone={pid})


def test_list_grows_without_postmaster_restart(new_database):
    other = new_database()
    started = value("select pg_postmaster_start_time()")
    queued = request(other)

    serve("postgres", other)

    wait_for_response(other, queued)
    assert value("select pg_postmaster_start_time()") == started


def test_quoted_and_spaced_names_parse(new_database):
    spaced, comma = new_database("My Db"), new_database("a,b")

    set_list(f' "{spaced}" , "{comma}",postgres ')

    restart_workers(spaced, comma, "postgres")


def test_requests_complete_in_their_own_database(new_database):
    other = new_database()
    serve_idle("postgres", other)

    sent = {database: [] for database in [other, "postgres"]}
    for database in [other, "postgres", other, other]:
        sent[database].append(request(database))

    for database, request_ids in sent.items():
        for request_id in request_ids:
            wait_for_response(database, request_id, timeout=10)
        rows = query("select id from net._http_response order by id", dbname=database)
        assert rows == [(request_id,) for request_id in request_ids]


@pytest.fixture
def flaky_url():
    server = serve_flaky(RETRY_PORT)
    yield f"http://127.0.0.1:{RETRY_PORT}/flaky"
    server.shutdown()
    server.server_close()


def test_retries_work_in_both_databases(new_database, flaky_url):
    other = new_database()
    serve_idle("postgres", other)

    sent = {}
    for database in ["postgres", other]:
        key = unique("retry")
        url = f"{flaky_url}?key={key}&fail=2"
        sent[database] = key, request(database, url, max_retries=2)

    for database, (key, request_id) in sent.items():
        wait_for_response(database, request_id)
        attempts = value(
            "select attempts from net._http_response where id = %s",
            (request_id,),
            dbname=database,
        )
        assert attempts == 3
        assert request_count(key) == 3


def wait_for_log(message):
    wait_until(
        server_log_text,
        lambda log: message in log,
        description=f"the server log to contain {message!r}",
    )


def test_retry_is_logged_with_its_database(new_database, flaky_url):
    other = new_database()
    serve("postgres", other)

    request_id = request(
        other, f"{flaky_url}?key={unique('logged')}&fail=1", max_retries=1
    )

    wait_for_log(f'pg_net retrying request {request_id} of database "{other}" in ')


def test_outdated_extension_is_logged_with_its_database(new_database):
    old = new_database()
    query("drop extension pg_net cascade", dbname=old)
    query("create extension pg_net version '0.20.6'", dbname=old)

    serve("postgres", old)

    wait_for_log(
        f'the pg_net extension in database "{old}" is older than its loaded library'
    )


def test_missing_tables_are_logged_with_their_database(new_database):
    other = new_database()
    query("drop extension pg_net cascade", dbname=other)
    query("create schema net", dbname=other)

    serve("postgres", other)

    wait_for_log(
        f'schema "net" exists in database "{other}" but the pg_net extension tables are missing'
    )


def test_stalled_database_does_not_delay_the_other(new_database):
    other = new_database()
    serve_idle("postgres", other)

    with psycopg.connect(dbname="postgres") as holder:
        holder.execute("lock table net._http_response in access exclusive mode")
        stalled = request("postgres")

        wait_for_response(other, request(other), timeout=10)
        assert queue_length("postgres") == 1

        holder.rollback()

    wait_for_response("postgres", stalled, timeout=10)


def test_killed_worker_does_not_affect_the_other(new_database):
    other = new_database()
    serve("postgres", other)

    for victim, survivor in [(other, "postgres"), ("postgres", other)]:
        pids = dict(workers())

        query("select pg_terminate_backend(%s)", (pids[victim],))

        wait_for_workers("postgres", other, gone={pids[victim]})
        assert dict(workers())[survivor] == pids[survivor]


def test_list_shrinks_and_regrows(new_database):
    other = new_database()
    serve("postgres", other)

    serve("postgres")
    # the worker of the removed database restarts once more before it leaves
    time.sleep(2)
    failures = failed_worker_exits()
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        assert len(worker_pids()) == 1
        time.sleep(0.1)
    # a worker that keeps restarting lives too short to be seen as a process
    assert failed_worker_exits() == failures

    serve("postgres", other)


def test_reordered_list_keeps_one_worker_per_database(new_database):
    other = new_database()
    serve("postgres", other)

    # the worker of the first database is still busy when the new ones start
    request("postgres", "http://localhost:8080/pathological?status=200&delay=4")
    wait_until(
        lambda: queue_length("postgres"),
        lambda length: length == 0,
        description="the slow request to start",
    )

    set_list(f"{other}, postgres")
    old = worker_pids()
    query("select net.worker_restart()")

    deadline = time.monotonic() + 90
    while True:
        databases = worker_databases()
        assert len(databases) == len(set(databases))
        if sorted(databases) == sorted([other, "postgres"]) and not (
            worker_pids() & old
        ):
            break
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_terminated_worker_converges_to_a_changed_list(new_database):
    other = new_database()
    serve("postgres", other)
    pids = dict(workers())

    set_list(f"{other}, postgres")
    query("select pg_reload_conf()")
    query("select pg_terminate_backend(%s)", (pids[other],))

    wait_for_workers("postgres", other, gone=set(pids.values()))


def test_requests_in_both_databases_are_processed_while_the_workers_keep_restarting(
    new_database,
):
    other = new_database()
    serve("postgres", other)
    query("select net.worker_restart()")
    queued = {database: request(database) for database in ["postgres", other]}

    def restart_and_count():
        query("select net.worker_restart()")
        return [
            value(
                "select count(*) from net._http_response where id = %s",
                (request_id,),
                dbname=database,
            )
            for database, request_id in queued.items()
        ]

    wait_until(
        restart_and_count,
        lambda counts: counts == [1, 1],
        timeout=20,
        sleep_interval=0.3,
        description="a response in each database in spite of the restarts",
    )


def test_missing_first_database_does_not_stop_the_others(new_database):
    missing = unique("missing")

    set_list(f"{missing}, postgres")

    restart_workers("postgres", processes=2)


def test_database_created_later_is_served_after_restart(new_database):
    later = unique("later")
    set_list(f"postgres, {later}")
    restart_workers("postgres", processes=2)
    wait_until(
        lambda: server_log_text(),
        lambda log: f'database "{later}" does not exist' in log,
        description="a failed connect",
    )

    query(f"create database {later}")
    try:
        query("create extension pg_net", dbname=later)
        restart_workers("postgres", later)
    finally:
        query("alter system reset pg_net.database_name")
        restart_workers("postgres")
        query(f"drop database {later} with (force)")


def test_dropped_database_with_force_leaves_the_other_running(new_database):
    other = new_database()
    serve("postgres", other)
    pid = dict(workers())["postgres"]

    query(f'drop database "{other}" with (force)')

    # the dropped database's worker stays, it tries to connect again
    wait_for_workers("postgres", processes=2)
    wait_for_response("postgres", request("postgres"))
    assert dict(workers())["postgres"] == pid


def test_crash_restart_leaves_one_worker_per_database(new_database):
    other = new_database()
    serve("postgres", other)
    old = frozenset(worker_pids())

    os.kill(dict(workers())[other], signal.SIGKILL)

    def wait_for_recovery():
        try:
            return worker_databases(), worker_pids()
        except psycopg.OperationalError:
            return [], set()

    wait_until(
        wait_for_recovery,
        lambda state: (
            sorted(state[0]) == sorted([other, "postgres"]) and not state[1] & old
        ),
        timeout=90,
        description="the workers after the crash restart",
    )

    # duplicate registrations are gone once they have started
    time.sleep(3)
    wait_for_workers("postgres", other, gone=old)


def test_registration_failure_warns_and_the_others_work(new_database):
    other = new_database()
    # more names than the default max_worker_processes has room for
    missing = [unique("missing") for _ in range(10)]
    refused = f'could not start a pg_net worker for database "{missing[-1]}"'
    queued = request(other)

    set_list(", ".join(["postgres", other, *missing]))
    query("select net.worker_restart()")

    wait_for_response(other, queued)
    wait_until(
        lambda: server_log_text(),
        lambda log: refused in log,
        description="a warning about the last database",
    )
    assert "max_worker_processes" in server_log_text().split(refused)[1][:300]
    query("set statement_timeout = '30s'; select net.wait_until_running()")
    assert sorted(worker_databases()) == sorted([other, "postgres"])


def test_empty_list_serves_nothing(new_database):
    set_list("")
    restart_workers(processes=1)

    query("set statement_timeout = '30s'; select net.wait_until_running()")
    queued = request("postgres")
    time.sleep(2)

    assert queue_length("postgres") == 1
    assert worker_databases() == []
    assert "pg_net.database_name is empty" in server_log_text()

    serve("postgres")
    wait_for_response("postgres", queued)


def test_check_worker_is_up_is_per_database(new_database):
    listed, unlisted = new_database(), new_database()
    set_list(f"postgres, {listed}")
    restart_workers("postgres", listed)

    for database in ("postgres", listed):
        query("select net.check_worker_is_up()", dbname=database)

    with pytest.raises(psycopg.errors.RaiseException) as error:
        query("select net.check_worker_is_up()", dbname=unlisted)

    assert error.value.diag.message_primary == "the pg_net background worker is not up"
    assert (
        error.value.diag.message_detail
        == "no pg_net background worker is connected to this database"
    )
    assert error.value.diag.message_hint == (
        "check that the database is listed in pg_net.database_name and see the server log"
    )


def clean_worker_exits():
    return server_log_text().count("exited with exit code 0")


def test_duplicate_worker_of_a_slot_exits(new_database, tmp_path):
    source = Path(__file__).parent / "fixtures" / "duplicate_worker.c"
    library = tmp_path / "duplicate_worker.so"
    include = value("select setting from pg_config where name = 'INCLUDEDIR-SERVER'")
    subprocess.run(
        ["cc", "-shared", "-fPIC", "-I", include, "-o", library, source], check=True
    )
    other = new_database()
    serve("postgres", other)
    before = worker_pids()
    exits = clean_worker_exits()

    query(
        f"create function start_pg_net_worker(int) returns bool language c as '{library}'"
    )
    try:
        assert value("select start_pg_net_worker(1)")
        wait_until(
            clean_worker_exits,
            lambda count: count > exits,
            description="the duplicate worker to exit",
        )
        assert worker_pids() == before
        assert sorted(worker_databases()) == sorted(["postgres", other])
    finally:
        query("drop function start_pg_net_worker(int)")


NO_WORKER_HINT = (
    "The database must be listed in pg_net.database_name. "
    "net.worker_restart() applies a changed list."
)


def no_worker_warning(database):
    message = (
        f'database "{database}" has no pg_net worker, queued requests are not sent'
    )
    return ("WARNING", message, NO_WORKER_HINT)


@contextlib.contextmanager
def session(database, user=None):
    """A connection that stays open and records the notices it receives"""
    notices = []
    with psycopg.connect(dbname=database, user=user, autocommit=True) as conn:
        # the driver frees a diagnostic when its handler returns
        conn.add_notice_handler(
            lambda diag: notices.append(
                (
                    diag.severity_nonlocalized,
                    diag.message_primary,
                    diag.message_hint,
                )
            )
        )
        yield conn, notices


def wake_notices(database):
    with session(database) as (conn, notices):
        conn.execute("select net.wake()")
        return notices


def queue_request(conn):
    return conn.execute("select net.http_get(%s)", (OK_URL,)).fetchone()[0]


def test_request_in_an_unlisted_database_warns_once(new_database):
    unlisted = new_database()
    serve("postgres")

    with session(unlisted) as (conn, notices):
        with conn.transaction():
            queue_request(conn)
            queue_request(conn)
        queue_request(conn)
        conn.execute("select net.wake()")

        assert notices == [no_worker_warning(unlisted)]

    assert queue_length(unlisted) == 3
    assert wake_notices(unlisted) == [no_worker_warning(unlisted)]


def test_ordinary_role_is_warned_about_its_own_database_only(new_database):
    unlisted = new_database()
    serve("postgres")
    role = unique("ordinary")
    query(f'create role "{role}" login')

    try:
        with session(unlisted, user=role) as (conn, notices):
            queue_request(conn)
            assert notices == [no_worker_warning(unlisted)]
    finally:
        query(f'drop role "{role}"')


def test_requests_in_served_databases_do_not_warn(new_database):
    other = new_database()
    serve("postgres", other)

    for database in ("postgres", other):
        with session(database) as (conn, notices):
            queue_request(conn)
            assert notices == []


def test_session_is_warned_once_when_its_database_leaves_the_list(new_database):
    other = new_database()
    serve("postgres", other)

    with session(other) as (conn, notices):
        queue_request(conn)
        assert notices == []

        serve("postgres")
        queue_request(conn)
        assert notices == [no_worker_warning(other)]

        serve("postgres", other)
        queue_request(conn)
        serve("postgres")
        queue_request(conn)
        assert notices == [no_worker_warning(other)]


def test_every_database_is_warned_when_the_list_is_empty(new_database):
    set_list("")
    restart_workers(processes=1)

    wait_until(
        lambda: wake_notices("postgres"),
        lambda notices: notices == [no_worker_warning("postgres")],
        description="a warning with an empty list",
    )


def test_warning_follows_the_list_the_workers_read(new_database):
    kept, added = new_database(), new_database()
    serve("postgres", kept)

    set_list(f"postgres, {added}")
    query("select pg_reload_conf()")

    assert wake_notices(kept) == []
    assert wake_notices(added) == [no_worker_warning(added)]


def test_no_warning_while_a_removed_database_keeps_its_worker(new_database):
    removed = new_database()
    serve("postgres", removed)
    old = dict(workers())["postgres"]

    # only the worker of the first database restarts and reads the shorter list
    set_list("postgres")
    query("select pg_reload_conf()")
    query("select pg_terminate_backend(%s)", (old,), dbname=removed)
    wait_until(
        lambda: dict(workers()),
        lambda state: state.get("postgres") not in (None, old) and removed in state,
        timeout=90,
        description="a new worker for the first database",
    )

    assert wake_notices(removed) == []


def test_no_warning_while_the_workers_cannot_connect(new_database):
    unlisted = new_database()
    serve("postgres")
    before = failed_worker_exits()

    def listed_and_unlisted_notices():
        assert wake_notices("postgres") == []
        return wake_notices(unlisted)

    query(f"alter system set pg_net.username to '{unique('no_such_role')}'")
    try:
        query("select net.worker_restart()")
        # the waits before the attempts grow, so this covers the longer ones too
        wait_until(
            lambda: (listed_and_unlisted_notices(), failed_worker_exits()),
            lambda state: state[1] >= before + 4,
            timeout=90,
            description="four failed connects",
        )
        assert listed_and_unlisted_notices() == [no_worker_warning(unlisted)]
    finally:
        query("alter system reset pg_net.username")
        restart_workers("postgres")


def test_no_warning_before_a_restart_has_applied_a_new_list(new_database):
    added = new_database()
    serve_idle("postgres")
    slow = request("postgres", url=f"{OK_URL}&delay=4")
    time.sleep(1)

    set_list(f"postgres, {added}")
    query("select net.worker_restart()")

    # busy, then restarting: the new list is not read until the next worker starts
    def added_database_workers():
        assert wake_notices(added) == []
        return worker_databases()

    wait_until(
        added_database_workers,
        lambda databases: sorted(databases) == sorted(["postgres", added]),
        timeout=90,
        description="a worker for the added database",
    )
    wait_for_response("postgres", slow)


def test_no_warning_while_the_workers_restart_and_wait_for_each_other(new_database):
    other = new_database()
    serve_idle("postgres", other)
    old = frozenset(worker_pids())
    slow = request("postgres", url=f"{OK_URL}&delay=4")
    time.sleep(1)

    set_list(f"{other}, postgres")
    query("select net.worker_restart()")

    def reordered_workers():
        assert wake_notices("postgres") == []
        assert wake_notices(other) == []
        return worker_databases(), worker_pids()

    wait_until(
        reordered_workers,
        lambda state: (
            sorted(state[0]) == sorted([other, "postgres"]) and not state[1] & old
        ),
        timeout=90,
        description="the workers of the reordered list",
    )
    wait_for_response("postgres", slow)


def test_no_warning_when_a_restart_is_asked_for_before_the_list_is_published(
    new_database,
):
    added = new_database()
    serve_idle("postgres")
    set_list(f"postgres, {added}")  # written, the postmaster has not read it yet
    old = dict(workers())["postgres"]

    # an open connection: nothing else may start while the new worker is looked for
    with psycopg.connect(dbname="postgres", autocommit=True) as conn:
        postmaster = (data_directory() / "postmaster.pid").read_text().split()[0]
        children = Path(f"/proc/{postmaster}/task/{postmaster}/children")
        before = set(children.read_text().split())
        conn.execute("select pg_terminate_backend(%s)", (old,))

        deadline = time.monotonic() + 30
        forked = set()
        while not forked and time.monotonic() < deadline:
            forked = set(children.read_text().split()) - before
        assert forked, "no new worker"

        # hold the worker with the old list until the restart has been asked for
        pid = int(forked.pop())
        os.kill(pid, signal.SIGSTOP)
        resume = threading.Timer(10, os.kill, (pid, signal.SIGCONT))
        resume.start()
        try:
            conn.execute("select net.worker_restart()")
        finally:
            resume.cancel()
            os.kill(pid, signal.SIGCONT)

    def added_database_workers():
        assert wake_notices(added) == []
        return worker_databases()

    wait_until(
        added_database_workers,
        lambda databases: sorted(databases) == sorted(["postgres", added]),
        timeout=90,
        description="a worker for the added database",
    )


def test_no_warning_while_a_terminated_worker_finishes_its_batch(new_database):
    added = new_database()
    serve_idle("postgres")
    slow = request("postgres", url=f"{OK_URL}&delay=4")
    time.sleep(1)

    set_list(f"postgres, {added}")
    query("select pg_reload_conf()")
    old = dict(workers())["postgres"]
    query("select pg_terminate_backend(%s)", (old,))

    # the worker is on its way out, its successor will read the new list
    assert wake_notices(added) == []
    assert dict(workers())["postgres"] == old
    wait_for_response("postgres", slow)


def test_no_warning_while_a_new_database_waits_for_its_worker(new_database):
    left, added = new_database(), new_database()
    serve("postgres", left)

    # only the second worker restarts, so the first one keeps its list
    set_list(f"postgres, {added}")
    query("select pg_reload_conf()")
    query("select pg_terminate_backend(%s)", (dict(workers())[left],))
    wait_until(
        worker_databases,
        lambda databases: added in databases,
        timeout=90,
        description="a worker for the added database",
    )

    old = dict(workers())[added]
    query("select pg_terminate_backend(%s, 5000)", (old,))

    def added_database_worker():
        assert wake_notices(added) == []
        return dict(workers()).get(added)

    wait_until(
        added_database_worker,
        lambda pid: pid not in (None, old),
        timeout=90,
        description="a new worker for the added database",
    )


def test_no_warning_on_a_standby(new_database):
    unlisted = new_database()
    serve("postgres")

    def pg_ctl(*args):
        subprocess.run(
            ["pg_ctl", *args, "-w", "-D", standby],
            check=True,
            stdout=subprocess.DEVNULL,
        )

    # not in tmp_path, which can be inside the data directory that is copied
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        standby = Path(directory) / "standby"
        subprocess.run(
            ["pg_basebackup", "-D", standby, "-R", "-c", "fast", "--no-sync"],
            check=True,
        )
        options = f"-p 5499 -k {directory} -c listen_addresses= -c fsync=off"
        options += " -c logging_collector=off"
        pg_ctl("start", "-l", Path(directory) / "standby.log", "-o", options)
        try:
            notices = []
            with psycopg.connect(
                host=directory, port=5499, dbname=unlisted, autocommit=True
            ) as conn:
                conn.add_notice_handler(
                    lambda diag: notices.append(diag.message_primary)
                )
                assert conn.execute("select pg_is_in_recovery()").fetchone()[0]
                conn.execute("select net.wake()")

            # no worker runs there, so no list is known
            assert notices == []
        finally:
            pg_ctl("stop", "-m", "immediate")
