import os
import signal
import time
import uuid
from pathlib import Path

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
