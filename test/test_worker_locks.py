import time

import pytest
from common import http_request, wait_for_worker_state, wait_until
from sqlalchemy import text

# tables are locked for longer than the second the worker waits between two passes
hold_seconds = 2.5


def lock(holder, table):
    holder.execute(text(f"lock table {table} in access exclusive mode"))


def assert_can_lock(holder, table):
    """The worker must not keep one table locked while it waits for the other"""
    holder.execute(text("set local lock_timeout = '500ms'"))
    lock(holder, table)


def response_attempts(autocommit_sess, request_id):
    """Waits for the response of `request_id` without waking the worker"""

    def fetch():
        return autocommit_sess.execute(
            text("select attempts from net._http_response where id = :request_id"),
            {"request_id": request_id},
        ).scalar()

    return wait_until(
        fetch,
        lambda attempts: attempts is not None,
        timeout=5,
        description="a response without another wake",
    )


def requeued(autocommit_sess, request_id):
    def fetch():
        return autocommit_sess.execute(
            text("""
            select count(*) from net.http_request_queue
            where id = :request_id and attempts = 1
            """),
            {"request_id": request_id},
        ).scalar_one()

    wait_until(
        fetch, lambda count: count == 1, description="the request to be requeued"
    )


@pytest.fixture
def retry_delay(autocommit_sess):
    """Sets pg_net.retry_base_delay_milliseconds for the duration of a test"""

    def set_delay(milliseconds):
        autocommit_sess.execute(
            text(
                "alter system set pg_net.retry_base_delay_milliseconds = "
                f"{milliseconds}"
            )
        )
        autocommit_sess.execute(text("select pg_reload_conf()"))

    yield set_delay

    autocommit_sess.execute(
        text("alter system reset pg_net.retry_base_delay_milliseconds")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))


def test_a_request_made_while_a_table_is_locked_is_sent_after(
    sess, autocommit_sess, engine
):
    """a lock conflict delays the queue, it does not put the worker to sleep"""
    with engine.connect() as holder:
        lock(holder, "net._http_response")

        request_id = http_request(
            sess,
            text(
                "select net.http_get('http://localhost:8080/pathological?status=200')"
            ),
        )
        time.sleep(hold_seconds)
        assert_can_lock(holder, "net.http_request_queue")
        holder.commit()

    assert response_attempts(autocommit_sess, request_id) == 1


@pytest.mark.parametrize(
    "table, other",
    [
        ("net._http_response", "net.http_request_queue"),
        ("net.http_request_queue", "net._http_response"),
    ],
)
def test_a_retry_falling_due_while_a_table_is_locked_is_sent_after(
    sess, autocommit_sess, engine, retry_delay, table, other
):
    """a pending retry survives a lock conflict"""
    retry_delay(2000)

    request_id = http_request(
        sess,
        text("""
        select net.http_get(
            'http://localhost:8080/pathological?status=503', max_retries := 1
        )
        """),
    )
    requeued(autocommit_sess, request_id)

    with engine.connect() as holder:
        lock(holder, table)
        time.sleep(hold_seconds + 1)
        assert_can_lock(holder, other)
        holder.commit()

    assert response_attempts(autocommit_sess, request_id) == 2


def test_requests_are_sent_after_a_long_extension_update(sess, autocommit_sess, engine):
    """the update holds its locks until commit, the queue is processed after that"""
    autocommit_sess.execute(text("drop extension pg_net cascade"))
    autocommit_sess.execute(text("create extension pg_net version '0.20.6'"))

    request_id = http_request(
        sess,
        text("select net.http_get('http://localhost:8080/pathological?status=200')"),
    )
    time.sleep(1.5)

    with engine.connect() as holder:
        holder.execute(text("alter extension pg_net update"))
        time.sleep(hold_seconds)
        holder.commit()

    assert response_attempts(autocommit_sess, request_id) == 1


def test_drop_extension_while_the_worker_polls(
    sess, autocommit_sess, engine, retry_delay
):
    """the drop is not blocked and the worker goes idle once the tables are gone"""
    retry_delay(300000)

    request_id = http_request(
        sess,
        text("""
        select net.http_get(
            'http://localhost:8080/pathological?status=503', max_retries := 1
        )
        """),
    )
    requeued(autocommit_sess, request_id)

    with engine.connect() as holder:
        holder.execute(text("set local lock_timeout = '2s'"))
        holder.execute(text("drop extension pg_net cascade"))
        time.sleep(hold_seconds)
        holder.commit()

    wait_for_worker_state(autocommit_sess, "idle")
