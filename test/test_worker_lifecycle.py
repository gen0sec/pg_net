import contextlib
import os
import signal
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
import pytest
from cluster import server_log_text
from common import wait_until
from sqlalchemy import text


def worker_count(autocommit_sess, database):
    """Counts the workers connected to `database`"""
    return autocommit_sess.execute(
        text("""
        select count(*) from pg_stat_activity
        where backend_type ilike '%pg_net%' and datname = :database
        """),
        {"database": database},
    ).scalar_one()


def wait_for_worker_in(autocommit_sess, database, timeout):
    wait_until(
        lambda: worker_count(autocommit_sess, database),
        lambda count: count == 1,
        timeout=timeout,
        description=f"a worker connected to {database}",
    )


def failed_connects(database):
    return server_log_text().count(f'database "{database}" does not exist')


def worker_pids(autocommit_sess):
    """The worker processes, also the ones that are not connected and so not in pg_stat_activity"""
    postmaster = autocommit_sess.execute(
        text("select split_part(pg_read_file('postmaster.pid'), chr(10), 1)")
    ).scalar_one()
    children = Path(f"/proc/{postmaster}/task/{postmaster}/children").read_text()
    pids = []
    for pid in children.split():
        try:
            title = Path(f"/proc/{pid}/cmdline").read_bytes()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if b"pg_net" in title:
            pids.append(int(pid))
    return pids


def restart(autocommit_sess):
    autocommit_sess.execute(text("select net.worker_restart()"))


def sleep_until(deadline):
    time.sleep(max(0.0, deadline - time.monotonic()))


def request(sess):
    request_id = sess.execute(
        text("select net.http_get('http://localhost:8080/pathological?status=200')")
    ).scalar_one()
    sess.commit()
    return request_id


def response_count(autocommit_sess, request_ids):
    return autocommit_sess.execute(
        text("select count(*) from net._http_response where id = any(:ids)"),
        {"ids": request_ids},
    ).scalar_one()


def wait_for_responses(autocommit_sess, request_ids, expected):
    wait_until(
        lambda: response_count(autocommit_sess, request_ids),
        lambda count: count >= expected,
        description=f"{expected} responses without another wake",
    )


@pytest.fixture
def missing_database(sess, autocommit_sess):
    """
    Points the worker at a database that does not exist. Yields its name,
    the test restarts the worker and may create the database.
    """
    name = f"missing_{uuid.uuid4().hex[:12]}"
    autocommit_sess.execute(text("select net.wait_until_running()"))
    autocommit_sess.execute(text(f"alter system set pg_net.database_name to '{name}'"))

    yield name

    autocommit_sess.execute(text("reset statement_timeout"))
    autocommit_sess.execute(text("alter system reset pg_net.database_name"))
    restart(autocommit_sess)
    wait_for_worker_in(autocommit_sess, "postgres", timeout=90)
    autocommit_sess.execute(text("select net.wait_until_running()"))
    autocommit_sess.execute(text(f"drop database if exists {name} with (force)"))


@pytest.fixture
def batch_size_of_one(sess, autocommit_sess):
    autocommit_sess.execute(text("alter system set pg_net.batch_size to 1"))
    autocommit_sess.execute(text("select pg_reload_conf()"))

    yield

    autocommit_sess.execute(text("alter system reset pg_net.batch_size"))
    autocommit_sess.execute(text("select pg_reload_conf()"))


def connected_pid(conn, database="postgres"):
    # a worker has no backend_type until the postmaster has recorded its pid
    row = conn.execute(
        "select pid from pg_stat_activity "
        "where coalesce(backend_type, 'pg_net') ilike '%%pg_net%%' and datname = %s",
        (database,),
    ).fetchone()
    return row and row[0]


def restart_and_wait(conn):
    """Returns the worker pid from before the restart and the one after the wait"""
    before = connected_pid(conn)
    conn.execute("select net.worker_restart()")
    conn.execute("select net.wait_until_running()")
    # the statistics snapshot would still show the previous worker
    conn.execute("select pg_stat_clear_snapshot()")
    return before, connected_pid(conn)


@contextlib.contextmanager
def restarting_over_and_over():
    """Another session calls net.worker_restart() more often than a worker can come back"""
    stop = threading.Event()
    sent = threading.Event()

    def restart_until_stopped():
        with psycopg.connect("dbname=postgres", autocommit=True) as conn:
            while not stop.is_set():
                conn.execute("select net.worker_restart()")
                sent.set()
                stop.wait(0.2)

    with ThreadPoolExecutor(max_workers=1) as pool:
        restarts = pool.submit(restart_until_stopped)
        try:
            # the storm has to run before the body does
            assert sent.wait(10), restarts.exception(timeout=0)
            yield
        finally:
            stop.set()
        # raises what the thread raised
        restarts.result()


def test_wait_until_running_waits_for_the_restart(sess):
    with psycopg.connect("dbname=postgres", autocommit=True) as conn:
        # a postmaster that misses the exit on PostgreSQL <= 15 restarts it after 60s
        conn.execute("set statement_timeout = '90s'")
        conn.execute("select net.wait_until_running()")
        for _ in range(20):
            before, after = restart_and_wait(conn)
            assert after not in (None, before)


def test_wait_until_running_waits_in_the_restarting_transaction(sess):
    with psycopg.connect("dbname=postgres") as conn:
        conn.execute("set statement_timeout = '90s'")
        conn.execute("select net.wait_until_running()")
        for _ in range(20):
            before, after = restart_and_wait(conn)
            assert after not in (None, before)


def failure_exits():
    return sum(
        "pg_net" in line and "exited with exit code 1" in line
        for line in server_log_text().splitlines()
    )


def test_wait_until_running_waits_for_a_restart_requested_during_another(sess):
    """The first successor must leave too, although it settles with a restart pending"""
    with psycopg.connect("dbname=postgres", autocommit=True) as conn:
        conn.execute("set statement_timeout = '90s'")
        conn.execute("select net.wait_until_running()")
        exits = failure_exits()

        first = connected_pid(conn)
        conn.execute("select net.worker_restart()")
        wait_until(
            lambda: conn.execute(
                "select count(*) from pg_stat_activity where pid = %s", (first,)
            ).fetchone()[0],
            lambda count: count == 0,
            sleep_interval=0.01,
            description="the first worker to leave",
        )
        conn.execute("select net.worker_restart()")
        conn.execute("select net.wait_until_running()")

        # the postmaster logs an exit before it starts the successor
        assert failure_exits() - exits == 2


def test_wait_until_running_returns_while_restarts_keep_coming(sess):
    with psycopg.connect("dbname=postgres", autocommit=True) as conn:
        conn.execute("set statement_timeout = '30s'")
        conn.execute("select net.wait_until_running()")
        with restarting_over_and_over():
            for _ in range(5):
                conn.execute("select net.worker_restart()")
                conn.execute("select net.wait_until_running()")


@pytest.mark.parametrize("database_names", [None, ""], ids=["missing", "empty"])
def test_wait_until_running_returns_while_restarts_keep_coming_without_a_database(
    autocommit_sess, missing_database, database_names
):
    if database_names is not None:
        autocommit_sess.execute(
            text(f"alter system set pg_net.database_name to '{database_names}'")
        )
    restart(autocommit_sess)

    autocommit_sess.execute(text("set statement_timeout = '30s'"))
    with restarting_over_and_over():
        for _ in range(3):
            restart(autocommit_sess)
            autocommit_sess.execute(text("select net.wait_until_running()"))


def test_wait_until_running_returns_while_restarts_keep_coming_after_the_list_shrinks(
    autocommit_sess, missing_database
):
    """The worker of a removed database retires only once no restart is pending"""
    autocommit_sess.execute(
        text(f"alter system set pg_net.database_name to 'postgres,{missing_database}'")
    )
    restart(autocommit_sess)
    wait_until(
        lambda: failed_connects(missing_database),
        lambda count: count > 0,
        description="a worker for the second database",
    )

    autocommit_sess.execute(text("set statement_timeout = '30s'"))
    with restarting_over_and_over():
        autocommit_sess.execute(
            text("alter system set pg_net.database_name to 'postgres'")
        )
        for _ in range(3):
            restart(autocommit_sess)
            autocommit_sess.execute(text("select net.wait_until_running()"))


@pytest.fixture
def renamed_database(missing_database, autocommit_sess):
    name = f"{missing_database}_renamed"

    yield name

    autocommit_sess.execute(text(f"drop database if exists {name} with (force)"))


def test_wait_until_running_waits_for_a_restart_requested_while_connecting(
    autocommit_sess, missing_database, renamed_database
):
    """A rename holds up the connect, which then fails without having applied the restart"""
    autocommit_sess.execute(text(f"create database {missing_database}"))

    with psycopg.connect("dbname=postgres") as renaming:
        renaming.execute(
            f"alter database {missing_database} rename to {renamed_database}"
        )
        restart(autocommit_sess)
        wait_until(
            lambda: autocommit_sess.execute(
                text(
                    "select count(*) from pg_locks where not granted "
                    "and classid = 'pg_database'::regclass"
                )
            ).scalar_one(),
            lambda count: count > 0,
            description="a worker that waits to connect",
        )
        autocommit_sess.execute(
            text(f"alter system set pg_net.database_name to '{renamed_database}'")
        )
        restart(autocommit_sess)

    autocommit_sess.execute(text("set statement_timeout = '90s'"))
    autocommit_sess.execute(text("select net.wait_until_running()"))

    with psycopg.connect("dbname=postgres") as conn:
        assert connected_pid(conn, renamed_database) is not None


def test_wait_until_running_returns_when_a_terminated_connect_fails(
    autocommit_sess, missing_database, renamed_database
):
    """Termination does not reset the backoff, the next worker waits before it connects"""
    autocommit_sess.execute(
        text(f"create database {missing_database} allow_connections false")
    )
    restart(autocommit_sess)
    wait_until(
        lambda: server_log_text().count(
            f'database "{missing_database}" is not currently accepting connections'
        ),
        lambda count: count >= 5,
        timeout=90,
        description="a long backoff",
    )

    with psycopg.connect("dbname=postgres") as renaming:
        renaming.execute(
            f"alter database {missing_database} rename to {renamed_database}"
        )
        pid = wait_until(
            lambda: autocommit_sess.execute(
                text(
                    "select pid from pg_locks where not granted "
                    "and classid = 'pg_database'::regclass"
                )
            ).scalar(),
            lambda pid: pid is not None,
            timeout=90,
            description="a worker that waits to connect",
        )
        autocommit_sess.execute(text(f"select pg_terminate_backend({pid})"))

    wait_until(
        lambda: Path(f"/proc/{pid}").exists(),
        lambda exists: not exists,
        description="the exit of the terminated worker",
    )
    autocommit_sess.execute(text("set statement_timeout = '15s'"))
    autocommit_sess.execute(text("select net.wait_until_running()"))


def test_wait_until_running_waits_for_the_retry_of_a_restart(
    autocommit_sess, missing_database
):
    restart(autocommit_sess)
    wait_until(
        lambda: failed_connects(missing_database),
        lambda count: count > 0,
        description="a failed connect",
    )
    autocommit_sess.execute(text(f"create database {missing_database}"))

    restart(autocommit_sess)
    autocommit_sess.execute(text("set statement_timeout = '90s'"))
    autocommit_sess.execute(text("select net.wait_until_running()"))

    with psycopg.connect("dbname=postgres") as conn:
        assert connected_pid(conn, missing_database) is not None


def test_wait_until_running_can_be_cancelled(sess, autocommit_sess):
    """The worker finishes its batch before it restarts, so the wait lasts that long"""
    with psycopg.connect("dbname=postgres", autocommit=True) as conn:
        conn.execute("select net.wait_until_running()")
        conn.execute(
            "select net.http_get('http://localhost:8080/pathological?status=200&delay=12', "
            "timeout_milliseconds := 30000)"
        )
        wait_until(
            lambda: conn.execute(
                "select count(*) from pg_locks where pid = %s "
                "and relation = 'net.http_request_queue'::regclass",
                (connected_pid(conn),),
            ).fetchone()[0],
            lambda count: count > 0,
            description="the request to start",
        )
        before = connected_pid(conn)
        conn.execute("select net.worker_restart()")

        conn.execute("set statement_timeout = '1s'")
        with pytest.raises(psycopg.errors.QueryCanceled, match="statement timeout"):
            conn.execute("select net.wait_until_running()")
        conn.execute("reset statement_timeout")

        def cancel():
            autocommit_sess.execute(
                text("select pg_cancel_backend(:pid)"), {"pid": conn.info.backend_pid}
            )

        canceller = threading.Timer(1, cancel)
        canceller.start()
        try:
            with pytest.raises(psycopg.errors.QueryCanceled, match="user request"):
                conn.execute("select net.wait_until_running()")
        finally:
            canceller.join()

        conn.execute("select net.wait_until_running()")
        conn.execute("select pg_stat_clear_snapshot()")
        assert connected_pid(conn) not in (None, before)


def test_wait_until_running_returns_for_a_missing_database(
    autocommit_sess, missing_database
):
    restart(autocommit_sess)

    # the previous worker is gone once the next one failed to connect
    wait_until(
        lambda: failed_connects(missing_database),
        lambda count: count > 0,
        description="a failed connect",
    )

    autocommit_sess.execute(text("set statement_timeout = '15s'"))
    autocommit_sess.execute(text("select net.wait_until_running()"))

    assert worker_count(autocommit_sess, missing_database) == 0


def test_missing_database_backs_off(autocommit_sess, missing_database):
    # attempts are expected about 1, 2, 4, 8 and 16 seconds after the restart
    restart(autocommit_sess)
    start = time.monotonic()

    sleep_until(start + 9)
    assert 3 <= failed_connects(missing_database) <= 5

    sleep_until(start + 9.5)
    autocommit_sess.execute(text(f"create database {missing_database}"))

    while time.monotonic() < start + 13:
        assert worker_count(autocommit_sess, missing_database) == 0
        time.sleep(0.2)

    wait_for_worker_in(
        autocommit_sess, missing_database, timeout=start + 25 - time.monotonic()
    )


def test_missing_database_backs_off_after_repeated_restarts(
    autocommit_sess, missing_database
):
    restart(autocommit_sess)
    wait_until(
        lambda: worker_pids(autocommit_sess),
        lambda pids: not pids,
        sleep_interval=0.02,
        description="the worker to exit",
    )
    # nobody is there to see this one until the next worker starts
    restart(autocommit_sess)

    time.sleep(9)
    assert 3 <= failed_connects(missing_database) <= 5


def test_worker_terminated_while_it_waits_stays_unavailable(
    autocommit_sess, missing_database
):
    restart(autocommit_sess)
    start = time.monotonic()

    # the worker waits until about 16 seconds after the restart
    sleep_until(start + 9.5)
    (pid,) = worker_pids(autocommit_sess)
    os.kill(pid, signal.SIGTERM)
    wait_until(
        lambda: worker_pids(autocommit_sess),
        lambda pids: pid not in pids,
        description="the terminated worker to exit",
    )

    autocommit_sess.execute(text("set statement_timeout = '3s'"))
    autocommit_sess.execute(text("select net.wait_until_running()"))


def test_worker_restart_retries_a_missing_database_at_once(
    autocommit_sess, missing_database
):
    restart(autocommit_sess)
    start = time.monotonic()

    # the next attempt is due about 16 seconds after the first restart
    sleep_until(start + 9.5)
    autocommit_sess.execute(text(f"create database {missing_database}"))
    restart(autocommit_sess)

    wait_for_worker_in(
        autocommit_sess, missing_database, timeout=start + 14 - time.monotonic()
    )


def test_requests_are_processed_while_the_worker_keeps_restarting(
    sess, autocommit_sess
):
    restart(autocommit_sess)
    request_id = request(sess)

    def restart_and_count():
        restart(autocommit_sess)
        return response_count(autocommit_sess, [request_id])

    wait_until(
        restart_and_count,
        lambda count: count == 1,
        timeout=15,
        sleep_interval=0.3,
        description="a response in spite of the restarts",
    )


def test_requests_left_on_the_queue_by_a_restart_are_processed(
    sess, autocommit_sess, batch_size_of_one
):
    request_ids = (
        sess.execute(
            text("""
            select net.http_get('http://localhost:8080/pathological?status=200')
            from generate_series(1, 4)
            """)
        )
        .scalars()
        .all()
    )
    sess.commit()

    # the worker pauses for a second between batches, so requests are still queued
    wait_for_responses(autocommit_sess, request_ids, 1)
    restart(autocommit_sess)

    wait_for_responses(autocommit_sess, request_ids, len(request_ids))


@pytest.fixture
def stale_postmaster(tmp_path):
    """A server whose postmaster never wakes up for the restart of a worker on its own"""

    def execute(query):
        with psycopg.connect("dbname=postgres", autocommit=True) as conn:
            cursor = conn.execute(query)
            return cursor.fetchone()[0] if cursor.description else None

    if int(execute("show server_version_num")) >= 160000:
        pytest.skip("PostgreSQL 16 and newer do not miss the exit of a worker")
    if not Path("/proc/self/maps").exists():
        pytest.skip("needs LD_PRELOAD")

    source = Path(__file__).parent / "fixtures" / "stale_select.c"
    library = tmp_path / "stale_select.so"
    subprocess.run(
        ["cc", "-shared", "-fPIC", "-o", library, source, "-ldl"], check=True
    )
    data_directory = Path(execute("show data_directory"))
    bindir = execute("select setting from pg_config where name = 'BINDIR'")

    def restart_server(**environment):
        subprocess.run(
            [f"{bindir}/pg_ctl", "restart", "-w", "-m", "fast"]
            + ["-D", data_directory, "-l", tmp_path / "pg_ctl.log"],
            check=True,
            env={**os.environ, **environment},
            stdout=subprocess.DEVNULL,
        )
        pid = (data_directory / "postmaster.pid").read_text().split()[0]
        return str(library) in Path(f"/proc/{pid}/maps").read_text()

    # a server built with ASan does not start with another library loaded before the runtime
    asan_options = [os.environ.get("ASAN_OPTIONS"), "verify_asan_link_order=0"]
    preload = {
        "LD_PRELOAD": str(library),
        "ASAN_OPTIONS": ":".join(filter(None, asan_options)),
    }

    # its launcher would wake the postmaster
    execute("alter system set autovacuum = off")
    try:
        assert restart_server(**preload)
        yield
    finally:
        # first, the server may be down
        preloaded = restart_server()
        execute("alter system reset autovacuum")
        execute("select pg_reload_conf()")
        assert not preloaded
        execute("drop extension if exists pg_net cascade")


def test_a_missed_worker_exit_does_not_delay_the_restart(stale_postmaster):
    # no new connections from here on, they would wake the postmaster
    with psycopg.connect("dbname=postgres", autocommit=True) as conn:
        conn.execute("create extension if not exists pg_net")
        # far less than the minute the postmaster sleeps
        conn.execute("set statement_timeout = '20s'")
        conn.execute("select net.wait_until_running()")

        for _ in range(2):
            before, after = restart_and_wait(conn)
            assert after not in (None, before)

        for _ in range(2):
            conn.execute("select net.worker_restart()")
            # let the old worker exit and its restart delay pass, only one wake up follows
            time.sleep(3)
            request = conn.execute(
                "select net.http_get('http://localhost:8080/pathological?status=200')"
            ).fetchone()[0]
            wait_until(
                lambda request=request: conn.execute(
                    "select count(*) from net._http_response where id = %s", (request,)
                ).fetchone()[0],
                lambda count: count == 1,
                timeout=20,
                description="the restarted worker to send the request",
            )
