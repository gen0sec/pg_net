import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest
from common import (
    collect_response_sync,
    http_request,
    restart_worker,
    wait_until,
)
from sqlalchemy import text

# ports of the servers this module starts, they only need to not clash with the nginx one
flaky_port = 8091
late_port = 8092

# how many requests each `key` has received so far
seen = {}
# the `Idempotency-Key` header each `key` arrived with, one entry per attempt
idempotency_keys = {}
# every `Idempotency-Key` header of the latest attempt of each `key`
idempotency_headers = {}
# the `User-Agent` header each `key` arrived with, one entry per attempt
user_agents = {}
seen_lock = threading.Lock()


class FlakyHandler(BaseHTTPRequestHandler):
    """Fails a configurable number of times before answering with a 200"""

    def do_GET(self):
        query = parse_qs(urlsplit(self.path).query)

        def param(name, default):
            return query.get(name, [default])[0]

        length = int(self.headers.get("content-length", 0) or 0)
        body = self.rfile.read(length).decode() if length else ""

        key = param("key", "")
        fails = int(param("fail", "0"))
        status = int(param("status", "503"))
        delay = float(param("delay", "0"))

        if urlsplit(self.path).path == "/redirect":
            # a Retry-After on the first hop, which must not be the one obeyed
            location = "/flaky?" + urlsplit(self.path).query
            return self.reply(
                302, "", headers=[("Location", location), ("Retry-After", "300")]
            )

        with seen_lock:
            seen[key] = seen.get(key, 0) + 1
            attempt = seen[key]
            idempotency_keys.setdefault(key, []).append(
                self.headers.get("Idempotency-Key")
            )
            idempotency_headers[key] = self.headers.get_all("Idempotency-Key")
            user_agents.setdefault(key, []).append(self.headers.get("User-Agent"))

        # a negative `fail` never succeeds
        failing = fails < 0 or attempt <= fails

        if failing and delay > 0:
            time.sleep(delay)

        if not failing:
            # echoing back what was sent shows a retried request keeps its headers and body
            return self.reply(200, "ok " + self.headers.get("x-echo", "") + " " + body)

        if status == 429:
            return self.reply(
                429, "slow down", headers=[("Retry-After", param("retry_after", "1"))]
            )

        self.reply(status, "failed")

    do_POST = do_GET
    do_DELETE = do_GET

    def reply(self, status, body, headers=()):
        payload = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(payload)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args):
        pass


def serve(port):
    server = ThreadingHTTPServer(("127.0.0.1", port), FlakyHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.fixture(scope="module", autouse=True)
def flaky_server():
    server = serve(flaky_port)
    yield server
    server.shutdown()


def request_count(key):
    """How many attempts the server received for `key`"""
    with seen_lock:
        return seen.get(key, 0)


def idempotency_keys_of(key):
    """The Idempotency-Key header of every attempt the server received for `key`"""
    with seen_lock:
        return list(idempotency_keys.get(key, []))


def idempotency_headers_of(key):
    """All the Idempotency-Key headers of the latest attempt for `key`"""
    with seen_lock:
        return idempotency_headers.get(key)


def retry_row(sess, request_id):
    """
    The retry related columns of a response, plus how many responses the request got.

    A request gets a single response no matter how many times it was retried, so the
    count is there to catch a retry leaving an extra row behind.
    """
    return (
        sess.execute(
            text("""
        select timed_out, attempts, count(*) over () as responses
        from net._http_response where id = :request_id
        """),
            {"request_id": request_id},
        )
        .mappings()
        .fetchone()
    )


def queue_length(sess, request_id):
    return sess.execute(
        text("select count(*) from net.http_request_queue where id = :request_id"),
        {"request_id": request_id},
    ).scalar_one()


def test_no_retries_by_default(sess):
    """a failed request is not retried unless max_retries is given"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/always?key=default&fail=-1');
    """
        ),
    )

    response = collect_response_sync(sess, request_id)

    assert response["status"] == "SUCCESS"
    assert response["status_code"] == 503
    assert retry_row(sess, request_id)["attempts"] == 1
    assert request_count("default") == 1


def test_retries_until_max_retries_is_reached(sess):
    """a request that keeps failing is attempted max_retries + 1 times and gets a single response"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/always?key=exhaust&fail=-1', max_retries := 2);
    """
        ),
    )

    response = collect_response_sync(sess, request_id)
    row = retry_row(sess, request_id)

    assert response["status_code"] == 503
    assert row["attempts"] == 3
    assert row["responses"] == 1
    assert request_count("exhaust") == 3
    # the request is not left behind on the queue
    assert queue_length(sess, request_id) == 0


def test_stops_retrying_once_the_request_succeeds(sess):
    """retries stop at the first successful attempt"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/flaky?key=recovers&fail=2', max_retries := 5);
    """
        ),
    )

    response = collect_response_sync(sess, request_id)

    assert response["status_code"] == 200
    assert retry_row(sess, request_id)["attempts"] == 3
    assert request_count("recovers") == 3


def test_retries_a_post_with_its_headers_and_body(sess):
    """a retried request is sent again with the same headers and body"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_post(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=post&fail=1',
            body := '{{"hello": "world"}}'::jsonb,
            headers := '{{"Content-Type": "application/json", "x-echo": "echoed"}}'::jsonb,
            max_retries := 1
        );
    """
        ),
    )

    response = collect_response_sync(sess, request_id)

    assert response["status_code"] == 200
    assert retry_row(sess, request_id)["attempts"] == 2
    assert "echoed" in response["body"]
    assert "hello" in response["body"]


def test_sends_the_same_idempotency_key_on_every_attempt(sess):
    """the idempotency_key lets the server tell a retry apart from a new request"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_post(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=idempotent&fail=2',
            body := '{{"hello": "world"}}'::jsonb,
            max_retries := 2,
            idempotency_key := 'a-stable-key'
        );
    """
        ),
    )

    response = collect_response_sync(sess, request_id)

    assert response["status_code"] == 200
    assert retry_row(sess, request_id)["attempts"] == 3
    assert idempotency_keys_of("idempotent") == ["a-stable-key"] * 3


def test_idempotency_key_replaces_a_header_of_any_case(sess):
    """the argument wins over an Idempotency-Key already present on the headers"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=idempotent-header',
            headers := '{{"idempotency-key": "from-the-headers"}}'::jsonb,
            idempotency_key := 'from-the-argument'
        );
    """
        ),
    )

    assert collect_response_sync(sess, request_id)["status"] == "SUCCESS"
    assert idempotency_headers_of("idempotent-header") == ["from-the-argument"]


def test_no_idempotency_key_is_sent_by_default(sess):
    """the header is only sent when the argument is given"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/flaky?key=no-idempotency');
    """
        ),
    )

    assert collect_response_sync(sess, request_id)["status"] == "SUCCESS"
    assert idempotency_keys_of("no-idempotency") == [None]


def test_does_not_retry_a_non_retryable_status(sess):
    """statuses that won't change on a retry, like 404, are returned right away"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/always?key=notfound&fail=-1&status=404', max_retries := 3);
    """
        ),
    )

    response = collect_response_sync(sess, request_id)

    assert response["status_code"] == 404
    assert retry_row(sess, request_id)["attempts"] == 1
    assert request_count("notfound") == 1


def test_retries_a_timed_out_request(sess):
    """a request that times out is attempted again"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=timeout&fail=1&delay=2',
            timeout_milliseconds := 500,
            max_retries := 1
        );
    """
        ),
    )

    response = collect_response_sync(sess, request_id)
    row = retry_row(sess, request_id)

    assert response["status_code"] == 200
    assert row["timed_out"] is False
    assert row["attempts"] == 2


def test_retries_a_connection_refused_until_the_server_is_up(sess):
    """transport errors are retried, so a request survives a server that is momentarily down"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{late_port}/flaky?key=late', max_retries := 5);
    """
        ),
    )

    server = None
    try:
        time.sleep(1.5)
        server = serve(late_port)

        response = collect_response_sync(sess, request_id)

        assert response["status_code"] == 200
        assert retry_row(sess, request_id)["attempts"] > 1
    finally:
        if server:
            server.shutdown()


def test_honors_the_retry_after_header(sess, autocommit_sess):
    """a Retry-After header takes precedence over the exponential backoff"""
    # a backoff this long makes it obvious that the Retry-After delay is the one being used
    autocommit_sess.execute(
        text("alter system set pg_net.retry_base_delay_milliseconds = 300000")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))

    try:
        request_id = http_request(
            sess,
            text(
                f"""
            select net.http_get(
                'http://127.0.0.1:{flaky_port}/always?key=retry-after&fail=1&status=429&retry_after=3',
                max_retries := 1
            );
        """
            ),
        )

        started = time.monotonic()

        response = collect_response_sync(sess, request_id)

        elapsed = time.monotonic() - started

        assert response["status_code"] == 200
        assert retry_row(sess, request_id)["attempts"] == 2
        assert 2.5 < elapsed < 30
    finally:
        autocommit_sess.execute(
            text("alter system reset pg_net.retry_base_delay_milliseconds")
        )
        autocommit_sess.execute(text("select pg_reload_conf()"))


def insert_queue_row(sess, key, attempts):
    """Queues a request that always fails, with `attempts` written by hand, and wakes"""
    # a constraint may reject values the worker must still survive
    sess.execute(
        text("""
        alter table net.http_request_queue
        drop constraint if exists http_request_queue_attempts_check
        """)
    )
    return http_request(
        sess,
        text(
            f"""
        with queued as (
            insert into net.http_request_queue(method, url, timeout_milliseconds, attempts)
            values ('GET', 'http://127.0.0.1:{flaky_port}/always?key={key}&fail=-1', 5000, {attempts})
            returning id
        )
        select id from queued, lateral (select net.wake()) as woken
    """
        ),
    )


def worker_pid(sess):
    sess.rollback()
    return sess.execute(
        text("select pid from pg_stat_activity where backend_type ilike '%pg_net%'")
    ).scalar()


def wait_for_response(sess, request_id):
    """Waits for the response row without waking the worker"""

    def fetch():
        sess.rollback()
        return retry_row(sess, request_id)

    return wait_until(fetch, lambda row: row is not None, description="a response")


def test_a_due_retry_left_on_the_queue_keeps_the_worker_awake(sess, autocommit_sess):
    """a retry can fall due after the pass took its batch, it must not wait for a wake"""
    # no request is taken, so the row is still there and due when the queue is checked
    autocommit_sess.execute(text("alter system set pg_net.batch_size = 0"))
    autocommit_sess.execute(text("select pg_reload_conf()"))

    try:
        time.sleep(0.5)
        request_id = insert_queue_row(sess, "left-due", 1)
        time.sleep(1.5)
        assert queue_length(sess, request_id) == 1
        sess.rollback()
    finally:
        autocommit_sess.execute(text("alter system reset pg_net.batch_size"))
        autocommit_sess.execute(text("select pg_reload_conf()"))

    assert wait_for_response(sess, request_id)["attempts"] == 2


def test_negative_attempts_do_not_crash_the_worker(sess):
    """a negative count written by hand gets the shortest backoff"""
    pid = worker_pid(sess)
    # this count used to shift the base delay into a hugely negative one
    request_id = insert_queue_row(sess, "negative", -4)

    assert wait_for_response(sess, request_id)["attempts"] == 1
    assert request_count("negative") == 5
    assert worker_pid(sess) == pid


def test_the_attempt_count_does_not_overflow(sess):
    """a count at the integer maximum has no retries left"""
    request_id = insert_queue_row(sess, "overflow", 2147483647)

    assert wait_for_response(sess, request_id)["attempts"] == 2147483647
    assert request_count("overflow") == 1


def test_a_huge_retry_after_is_capped(sess, autocommit_sess):
    """seconds that don't fit in milliseconds still mean the longest delay"""
    autocommit_sess.execute(
        text("alter system set pg_net.retry_max_delay_milliseconds = 4000")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))

    try:
        started = time.monotonic()
        request_id = http_request(
            sess,
            text(
                f"""
            select net.http_get(
                'http://127.0.0.1:{flaky_port}/always?key=huge&fail=1&status=429&retry_after=9223372036854776',
                max_retries := 1
            );
        """
            ),
        )

        assert wait_for_response(sess, request_id)["attempts"] == 2
        assert time.monotonic() - started > 3.5
    finally:
        autocommit_sess.execute(
            text("alter system reset pg_net.retry_max_delay_milliseconds")
        )
        autocommit_sess.execute(text("select pg_reload_conf()"))


def test_max_retries_cannot_be_negative(sess):
    """the queue rejects a negative max_retries"""
    with pytest.raises(Exception) as execinfo:
        sess.execute(
            text(
                f"""
            select net.http_get('http://127.0.0.1:{flaky_port}/', max_retries := -1);
        """
            )
        )

    assert "http_request_queue_max_retries_check" in str(execinfo.value)


@pytest.fixture
def long_backoff(autocommit_sess):
    """A backoff long enough that a retry only happens if something else asks for less"""
    autocommit_sess.execute(
        text("alter system set pg_net.retry_base_delay_milliseconds = 300000")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))
    yield
    autocommit_sess.execute(
        text("alter system reset pg_net.retry_base_delay_milliseconds")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))


def test_a_rejected_request_is_never_retried(sess):
    """a request with CR/LF in a header is not sent, so there is nothing to retry"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=rejected',
            headers := jsonb_build_object('x-bad', E'a\\r\\nb'),
            max_retries := 3
        );
    """
        ),
    )

    response = collect_response_sync(sess, request_id)
    row = retry_row(sess, request_id)

    assert response["status"] == "ERROR"
    assert row["attempts"] == 1
    assert row["responses"] == 1
    assert request_count("rejected") == 0
    assert queue_length(sess, request_id) == 0


def test_honors_the_retry_after_of_the_final_redirect_hop(sess, long_backoff):
    """after a redirect, Retry-After is read from the response that asked for the retry"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            'http://127.0.0.1:{flaky_port}/redirect?key=redirected&fail=1&status=429&retry_after=3',
            max_retries := 1
        );
    """
        ),
    )

    started = time.monotonic()

    response = collect_response_sync(sess, request_id)

    assert response["status_code"] == 200
    assert retry_row(sess, request_id)["attempts"] == 2
    # the first hop asks for 300 seconds, capped by retry_max_delay_milliseconds to 60
    assert 2.5 < time.monotonic() - started < 30


def test_every_attempt_keeps_the_user_agent_and_idempotency_key(sess):
    """headers that override a default survive the request being queued again"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            url := 'http://127.0.0.1:{flaky_port}/flaky?key=agent&fail=2',
            headers := '{{"User-Agent": "my-agent"}}'::jsonb,
            max_retries := 2,
            idempotency_key := 'agent-key'
        );
    """
        ),
    )

    assert collect_response_sync(sess, request_id)["status_code"] == 200
    assert user_agents["agent"] == ["my-agent"] * 3
    assert idempotency_keys_of("agent") == ["agent-key"] * 3


def test_a_requeued_request_keeps_its_timeout(sess, long_backoff):
    """the timeout the caller asked for is what goes back on the queue"""
    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get(
            url := 'http://127.0.0.1:{flaky_port}/always?key=requeued&fail=-1',
            timeout_milliseconds := 1234,
            max_retries := 1
        );
    """
        ),
    )

    def requeued():
        sess.rollback()
        return (
            sess.execute(
                text("""
            select timeout_milliseconds, next_attempt_at > clock_timestamp() + interval '50 seconds' as delayed
            from net.http_request_queue where id = :request_id and attempts = 1
            """),
                {"request_id": request_id},
            )
            .mappings()
            .fetchone()
        )

    wait_until(requeued, lambda row: row is not None)

    row = requeued()
    assert row["timeout_milliseconds"] == 1234
    assert row["delayed"]


def test_a_retry_over_the_lowered_max_timeout_is_rejected(sess, autocommit_sess):
    """every attempt is checked against pg_net.max_timeout_ms, and the rejection counts it"""
    autocommit_sess.execute(
        text("alter system set pg_net.retry_base_delay_milliseconds = 3000")
    )
    autocommit_sess.execute(text("select pg_reload_conf()"))

    try:
        request_id = http_request(
            sess,
            text(
                f"""
            select net.http_get(
                url := 'http://127.0.0.1:{flaky_port}/always?key=lowered&fail=-1',
                timeout_milliseconds := 1234,
                max_retries := 3
            );
        """
            ),
        )

        wait_until(lambda: request_count("lowered"), lambda count: count == 1)

        autocommit_sess.execute(text("alter system set pg_net.max_timeout_ms = 1000"))
        autocommit_sess.execute(text("select pg_reload_conf()"))

        response = collect_response_sync(sess, request_id)
        row = retry_row(sess, request_id)

        assert response["status"] == "ERROR"
        assert "pg_net.max_timeout_ms" in response["message"]
        assert row["attempts"] == 2
        assert request_count("lowered") == 1
    finally:
        autocommit_sess.execute(
            text("alter system reset pg_net.retry_base_delay_milliseconds")
        )
        autocommit_sess.execute(text("alter system reset pg_net.max_timeout_ms"))
        autocommit_sess.execute(text("select pg_reload_conf()"))


def test_requests_wait_for_the_extension_to_be_updated(sess, autocommit_sess):
    """a library newer than the extension leaves requests on the queue until the update"""

    def worker_process():
        return autocommit_sess.execute(
            text("""
            select pid, backend_start from pg_stat_activity
            where backend_type ilike '%pg_net%';
        """)
        ).fetchall()

    # a restart left over from an earlier test must not show up as a crash below
    restart_worker(autocommit_sess)

    autocommit_sess.execute(text("drop extension pg_net cascade"))
    autocommit_sess.execute(text("create extension pg_net version '0.20.6'"))

    worker_before = worker_process()

    request_id = http_request(
        sess,
        text(
            f"""
        select net.http_get('http://127.0.0.1:{flaky_port}/flaky?key=outdated');
    """
        ),
    )

    time.sleep(2.5)

    # a worker that fails on the old schema is restarted and leaves the queue intact too
    assert worker_process() == worker_before
    assert queue_length(sess, request_id) == 1
    assert request_count("outdated") == 0
    sess.rollback()

    autocommit_sess.execute(text("alter extension pg_net update"))

    wait_until(lambda: request_count("outdated"), lambda count: count == 1)
    assert collect_response_sync(sess, request_id)["status_code"] == 200
