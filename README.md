# PG_NET
*A PostgreSQL extension that enables asynchronous (non-blocking) HTTP/HTTPS requests with SQL*.

Requires libcurl >= 7.83. Compatible with PostgreSQL > = 14.

![PostgreSQL version](https://img.shields.io/badge/postgresql-14+-blue.svg)
[![License](https://img.shields.io/pypi/l/markdown-subtemplate.svg)](https://github.com/supabase/pg_net/blob/master/LICENSE)
[![Coverage Status](https://coveralls.io/repos/github/supabase/pg_net/badge.svg)](https://coveralls.io/github/supabase/pg_net)
[![Tests](https://github.com/supabase/pg_net/actions/workflows/main.yml/badge.svg)](https://github.com/supabase/pg_net/actions)

---

# Contents
- [Introduction](#introduction)
- [Technical Explanation](#technical-explanation)
- [Installation](#installation)
- [Configuration](#extension-configuration)
    - [Several databases](#using-pg_net-on-several-databases)
- [Requests API](#requests-api)
    - Monitoring requests
    - GET requests
    - POST requests
    - DELETE requests
    - [Retries](#retries)
- [Practical Examples](#practical-examples)
    - Syncing data with an external data source using triggers
    - Calling a serverless function every minute with PG_CRON
    - Retrying failed requests
- [Contributing](#contributing)

---

# Introduction

The PG_NET extension enables PostgreSQL to make asynchronous HTTP/HTTPS requests in SQL. It eliminates the need for servers to continuously poll for database changes and instead allows the database to proactively notify external resources about significant events. It seamlessly integrates with triggers, cron jobs (e.g., [PG_CRON](https://github.com/citusdata/pg_cron)), and procedures, unlocking numerous possibilities. Notably, PG_NET powers Supabase's Webhook functionality, highlighting its robustness and reliability.

Common use cases for the PG_NET extension include:

- Calling external APIs
- Syncing data with outside resources
- Calling a serverless function when an event, such as an insert, occurred

However, it is important to note that the extension has a few limitations. Currently, it only supports three types of asynchronous requests:

- async http GET requests
- async http POST requests with a *JSON* payload
- async http DELETE requests

Ultimately, though, PG_NET offers developers more flexibility in how they monitor and connect their database with external resources.

---

# Technical Explanation

The extension introduces a new `net` schema, which contains two unlogged tables, a type of table in PostgreSQL that offers performance improvements at the expense of durability. You can read more about unlogged tables [here](https://pgpedia.info/u/unlogged-table.html). The two tables are:

1. **`http_request_queue`**: This table serves as a queue for requests waiting to be executed. Upon successful execution of a request, the corresponding data is removed from the queue.

    The SQL statement to create this table is:

    ```sql
    CREATE UNLOGGED TABLE
        net.http_request_queue (
            id bigint NOT NULL DEFAULT nextval('net.http_request_queue_id_seq'::regclass),
            method text NOT NULL,
            url text NOT NULL,
            headers jsonb,
            body bytea,
            timeout_milliseconds integer NOT NULL,
            max_retries integer NOT NULL DEFAULT 0,
            attempts integer NOT NULL DEFAULT 0,
            next_attempt_at timestamptz NOT NULL DEFAULT now()
        )
    ```

    A request that failed and still has retries left goes back to this table with its `attempts` increased and `next_attempt_at` set to the time of its next attempt. See [Retries](#retries).

2. **`_http_response`**: This table holds the responses of each executed request.

    The SQL statement to create this table is:

    ```sql
    CREATE UNLOGGED TABLE
        net._http_response (
            id bigint NULL,
            status_code integer NULL,
            content_type text NULL,
            headers jsonb NULL,
            content text NULL,
            timed_out boolean NULL,
            error_msg text NULL,
            created timestamp with time zone NOT NULL DEFAULT now(),
            attempts integer NOT NULL DEFAULT 1
        )
    ```

    A request gets a single row here, no matter how many times it was retried. `attempts` tells how many attempts it took.

When any of the three request functions (`http_get`, `http_post`, `http_delete`) are invoked, they create an entry in the `net.http_request_queue` table.

Once a response is received, it gets stored in the `_http_response` table. By monitoring this table, you can keep track of response statuses and messages.

A request whose headers contain a carriage return or line feed is not sent. It gets an `ERROR` response naming the header, since libcurl terminates headers with CRLF and an embedded one would let the header smuggle extra headers or a body into the request.

> [!IMPORTANT]
> Inserting directly into `net.http_request_queue` won't wake the worker, you must use the request functions. Rows inserted directly are only processed the next time the worker wakes up.
> We do it this way to avoid polling the `net.http_request_queue` table, which would pollute `pg_stat_statements` and cause unnecessary activity from the worker.

The extension employs C's [libcurl](https://curl.se/libcurl/c/) library within a PostgreSQL [background worker](https://www.postgresql.org/docs/current/bgworker.html) to manage HTTP requests.
This background worker sleeps until it receives a signal from the request functions, which awakes it and prompts it to read the `net.http_request_queue` table and execute the requests on it.

---

# Installation

Clone this repo and run

```bash
make && make install
```

To make the extension available to the database add on `postgresql.conf`:

```
shared_preload_libraries = 'pg_net'
```

By default, pg_net is available on the `postgres` database. To use pg_net on other databases, list them on `postgresql.conf`:

```
pg_net.database_name = '<dbname>, <other_dbname>'
```

See [Using pg_net on several databases](#using-pg_net-on-several-databases).

To activate the extension in PostgreSQL, run the create extension command. The extension creates its own schema named `net` to avoid naming conflicts.

```psql
create extension pg_net;
```

When upgrading pg_net, the new library is loaded on postgres restart while the `net` schema is only updated by running this in every database that has the extension:

```psql
alter extension pg_net update;
```

On a version before 0.21.0, the worker of a listed database logs a warning that names the database, and leaves the requests on the queue until that runs. It starts processing them as soon as the extension is updated.

On 0.21.0, the worker keeps processing requests and logs no warning, but the update is still needed: until it runs, `net.http_collect_response` can fail.

On any version before 0.22.0, `net.check_worker_is_up()` only checks that some pg_net worker is running, not that the one of its own database is.

Updating from a version before 0.21.0 drops and recreates `net.http_get`, `net.http_post` and `net.http_delete`:

- Custom grants and revokes on them are lost, as are `ALTER FUNCTION` settings. They must be applied again. `PUBLIC` can execute the new functions, even where that was revoked before, unless `ALTER DEFAULT PRIVILEGES` says otherwise.
- Any object that depends on one of them makes the update fail, such as a view, a materialized view, a column default or a `BEGIN ATOMIC` function. Drop it first and create it again afterwards.

Updating to 0.22.0 also resets the `ALTER FUNCTION` settings of `net.http_get`, `net.http_post`, `net.http_delete`, `net.http_collect_response`, `net.check_worker_is_up` and of the internal functions `net._http_collect_response`, `net._await_response` and `net._with_idempotency_key`. An update from 0.21.0 keeps the grants on them.

The update locks both `net` tables. It can report a deadlock when another transaction reads `net._http_response` and then makes a request. Nothing is changed in that case, run it again.

Since 0.22.0, only the owner of `net.http_request_queue` and `net._http_response`, and roles with an explicit grant, can create triggers on these tables. A trigger on them runs with the rights of the background worker, or of whoever makes a request.

This applies to each database once `alter extension pg_net update;` has run in it.

The update therefore disables every trigger on these two tables, also those of an administrator, and prints a warning for each one. Review the function, the condition and the arguments of a trigger before you enable it again:

```sql
-- the disabled triggers
select tgrelid::regclass, pg_get_triggerdef(oid) from pg_trigger
where tgrelid in ('net.http_request_queue'::regclass, 'net._http_response'::regclass) and tgenabled = 'D';

alter table net._http_response enable trigger <trigger_name>;
```

From 0.22.0, `pg_net.database_name` is a list. A database name that contains a space or a comma, or that starts with a double quote, must be double-quoted. Without the quotes, a comma separates two names. A space inside an unquoted name, or an unmatched quote, makes the value invalid: at server start `postgres` is used instead, and the server log shows a warning.

An older pg_net library reads a list as one database name and cannot connect. Set a single name before you downgrade.

---

# Extension Configuration

The extension creates the following configurable variables:

1. **pg_net.batch_size** _(default: 200)_: An integer that limits the max number of rows that the extension will process from _`net.http_request_queue`_ during each read
2. **pg_net.ttl** _(default: 6 hours)_: An interval that defines the max time a row in the _`net.http_response`_ will live before being deleted. Any interval that PostgreSQL accepts can be used (e.g. `'1 minute 10 seconds'`); invalid or negative values are rejected when the setting is changed. Note that the deletion won't happen exactly after the TTL has passed. The worker will perform this deletion while its processing requests.
3. **pg_net.database_name** _(default: 'postgres')_: A comma-separated list of the databases that pg_net serves. See [Using pg_net on several databases](#using-pg_net-on-several-databases).
4. **pg_net.username** _(default: NULL)_: A string that defines which user will the background worker be connected with. If not set (`NULL`), it will assume the bootstrap user.
5. **pg_net.max_timeout_ms** _(default: 600000)_: An integer that bounds the `timeout_milliseconds` of a request. A request with a timeout outside `1..pg_net.max_timeout_ms` is not sent and gets an `ERROR` response saying so, so every request has a finite lifetime and a single request can't block the others. Only superusers can change it.
6. **pg_net.max_idle_conn_age** _(default: 118 seconds)_: Time after which pg_net will close an idle connection. It is useful to set this to a value below the origin server or any intermediary proxies or load balancers' idle connection timeout value to avoid a race condition in which pg_net tries to use this connection at the same time as the server closes it. Lowering it should drastically reduce the chances of this race. Requires a configuration reload to take effect.
7. **pg_net.retry_base_delay_milliseconds** _(default: 1000)_: An integer with the delay before the first retry of a failed request. The delay doubles on every attempt.
8. **pg_net.retry_max_delay_milliseconds** _(default: 60000)_: An integer that caps the delay between retries. It also caps the delay asked for by a `Retry-After` response header.

All these variables can be viewed with the following commands:
```sql
show pg_net.batch_size;
show pg_net.ttl;
show pg_net.database_name;
show pg_net.username;
show pg_net.max_timeout_ms;
show pg_net.max_idle_conn_age;
show pg_net.retry_base_delay_milliseconds;
show pg_net.retry_max_delay_milliseconds;
```

You can change these by editing the `postgresql.conf` file (find it with `SHOW config_file;`) or with `ALTER SYSTEM`:

```
alter system set pg_net.ttl to '1 hour';
alter system set pg_net.batch_size to 500;
```

Then, you can reload the settings with:

```
select pg_reload_conf();
```

If you change the `pg_net.database_name` and `pg_net.username` configs, you'll need to restart the worker for them to apply.
We provide a function that reloads the config with `pg_reload_conf` and restarts the worker in one go:

```
select net.worker_restart();
```

If the worker cannot connect, for example because the database in `pg_net.database_name` or the role in `pg_net.username` does not exist, it retries with growing delays of up to 60 seconds, and the server log shows the reason.
`net.worker_restart()` makes it retry after about a second.
`net.wait_until_running()` waits for the restarts requested before it was called, so it can take as long as the requests the worker is running. It also returns while a worker cannot connect, so a return does not mean that requests are being processed.

Note that doing `ALTER SYSTEM` requires SUPERUSER but on PostgreSQL >= 15, you can do:

```
grant alter system on parameter pg_net.ttl to <role>;
grant alter system on parameter pg_net.batch_size to <role>;
```

To allow regular users to update `pg_net` settings.

## Using pg_net on several databases

List the databases in `pg_net.database_name`:

```sql
alter system set pg_net.database_name to 'postgres, app, "My Db"';
select net.worker_restart();
```

- Names are separated by commas and are case sensitive. Double-quote a name that contains a space or a comma, or that starts with a double quote. Write a double quote inside a quoted name twice.
- Up to 32 databases can be listed, each one once. An empty list means no database is served.
- Run `create extension pg_net;` in every listed database.
- Each database has its own worker, which uses one slot of `max_worker_processes`. If there is no free slot, the server log shows a warning. Raise `max_worker_processes` and restart the server.
- All workers connect as `pg_net.username`. The other `pg_net` settings also apply to every database.
- In a database that is not listed, requests stay on `net.http_request_queue` and are not sent. The first such request of a session raises a warning, and `net.check_worker_is_up()` raises an error there. The warning is also written to the server log.
- To drop a listed database, use `drop database <dbname> with (force);`, or first remove it from the list and run `net.worker_restart()`. If a request is still running there, the command can fail with `is being accessed by other users`. Run it again when the request has finished.
- Do not list template databases. A worker stays connected to its database, so the database cannot be renamed or used as a template.

# Requests API

## GET requests

### net.http_get function signature

```sql
net.http_get(
    -- url for the request
    url text,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000,
    -- how many times a failed request will be retried, zero disables retries
    max_retries int default 0,
    -- value for the `Idempotency-Key` header, so a retry is not taken as a new request
    idempotency_key text default null
)
    -- request_id reference
    returns bigint
    language plpgsql
```

### Examples:
The following examples use the [Postman Echo API](https://learning.postman.com/docs/developer/echo-api/).

#### Calling an API

```sql
SELECT net.http_get (
    'https://postman-echo.com/get?foo1=bar1&foo2=bar2'
) AS request_id;
```

> NOTE: You can view the response with the following query:
>
> ```sql
> SELECT *
> FROM net._http_response;
> ```

#### Calling an API with URL encoded params

```sql
SELECT net.http_get(
  'https://postman-echo.com/get',
  -- Equivalent to calling https://postman-echo.com/get?foo1=bar1&foo2=bar2&encoded=%21
  -- The "!" is url-encoded as %21
  '{"foo1": "bar1", "foo2": "bar2", "encoded": "!"}'::JSONB
) AS request_id;
```

#### Calling an API with an API-KEY

```sql
SELECT net.http_get(
  'https://postman-echo.com/get?foo1=bar1&foo2=bar2',
   headers := '{"API-KEY-HEADER": "<API KEY>"}'::JSONB
) AS request_id;
```

## POST requests

The `Content-Type` header must be `application/json` or a Kafka REST Proxy JSON media type, `application/vnd.kafka.<variant>+json` (for example `application/vnd.kafka.json.v2+json`), so a request can go straight to a Kafka REST Proxy `/topics/<topic>` endpoint.

### net.http_post function signature

```sql
net.http_post(
    -- url for the request
    url text,
    -- body of the POST request
    body jsonb default '{}'::jsonb,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{"Content-Type": "application/json"}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000,
    -- how many times a failed request will be retried, zero disables retries
    max_retries int default 0,
    -- value for the `Idempotency-Key` header, so a retry is not taken as a new request
    idempotency_key text default null
)
    -- request_id reference
    returns bigint
    language plpgsql
```
### Examples:
The following examples post to the [Postman Echo API](https://learning.postman.com/docs/developer/echo-api/).

#### Sending data to an API

```sql
SELECT net.http_post(
    'https://postman-echo.com/post',
    '{"key": "value", "key": 5}'::JSONB,
    headers := '{"API-KEY-HEADER": "<API KEY>"}'::JSONB
) AS request_id;
```

#### Sending single table row as a payload

> NOTE: If multiple rows are sent using this method, each row will be sent as a separate request.

```sql
WITH selected_row AS (
    SELECT
        *
    FROM target_table
    LIMIT 1
)
SELECT
    net.http_post(
        'https://postman-echo.com/post',
        to_jsonb(selected_row.*),
        headers := '{"API-KEY-HEADER": "<API KEY>"}'::JSONB
    ) AS request_id
FROM selected_row;
```

#### Sending multiple table rows as a payload

> WARNING: when sending multiple rows, be careful to limit your payload size.

```sql
WITH selected_rows AS (
    SELECT
        -- Converts all the rows into a JSONB array
        jsonb_agg(to_jsonb(target_table)) AS JSON_payload
    FROM target_table
    -- Generally good practice to LIMIT the max amount of rows
)
SELECT
    net.http_post(
        'https://postman-echo.com/post'::TEXT,
        JSON_payload,
        headers := '{"API-KEY-HEADER": "<API KEY>"}'::JSONB
    ) AS request_id
FROM selected_rows;
```

## DELETE requests
### net.http_delete function signature

```sql
net.http_delete(
    -- url for the request
    url text,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000,
    -- body of the DELETE request
    body jsonb default null,
    -- how many times a failed request will be retried, zero disables retries
    max_retries int default 0,
    -- value for the `Idempotency-Key` header, so a retry is not taken as a new request
    idempotency_key text default null
)
    -- request_id reference
    returns bigint
    language plpgsql
```

### Examples:
The following examples use the [Dummy Rest API](https://dummy.restapiexample.com/employees).

#### Sending a delete request to an API

```sql
SELECT net.http_delete(
    'https://dummy.restapiexample.com/api/v1/delete/2'
) AS request_id;
```

#### Sending a delete request with a row id as a query param

```sql
WITH selected_id AS (
    SELECT
        id
    FROM target_table
    LIMIT 1 -- if not limited, it will make a delete request for each returned row
)
SELECT
    net.http_delete(
        'https://dummy.restapiexample.com/api/v1/delete/'::TEXT,
        format('{"id": "%s"}', id)::JSONB
    ) AS request_id
FROM selected_id;
```

#### Sending a delete request with a row id as a path param

```sql
WITH selected_id AS (
    SELECT
        id
    FROM target_table
    LIMIT 1 -- if not limited, it will make a delete request for each returned row
)
SELECT
    net.http_delete(
        'https://dummy.restapiexample.com/api/v1/delete/' || id
    ) AS request_id
FROM selected_row
```

## Retries

By default a request is attempted once and whatever comes back, a response or an error, is stored on `net._http_response`. Pass `max_retries` to have the worker attempt a failed request again:

```sql
select net.http_post(
    url := 'https://api.example.com/webhook',
    body := '{"hello": "world"}'::jsonb,
    max_retries := 3
) as request_id;
```

The request above is attempted up to 4 times, the first attempt plus 3 retries. Retries stop at the first attempt that doesn't fail, and only then is a row inserted on `net._http_response`, so a retried request still gets a single response row. Its `attempts` column tells how many attempts were made:

```sql
select id, status_code, error_msg, attempts from net._http_response;
```

While a request is waiting for its next attempt it sits on `net.http_request_queue`, where `next_attempt_at` shows when it will be picked up again:

```sql
select id, url, attempts, max_retries, next_attempt_at from net.http_request_queue;
```

### What gets retried

Only failures that can plausibly succeed on another attempt:

- Connection failures, DNS resolution failures, timeouts and other transport errors. Errors that won't change on a retry, like an unsupported URL scheme or a failed certificate verification, are not retried.
- The `408`, `425`, `429` status codes and any `5xx` status code. Every other status code, `404` included, is considered the final answer.

A request that pg_net refuses to send, because a header contains a line break or its timeout is out of range, gets its `ERROR` response right away and is not retried.

### Making a retry safe to repeat

A request that times out or fails mid-flight may well have reached the server, so retrying a `POST` or a `DELETE` can duplicate its effect. Pass an `idempotency_key` for the server to recognize the retry as the same request:

```sql
select net.http_post(
    url := 'https://api.example.com/charges',
    body := '{"amount": 100}'::jsonb,
    max_retries := 3,
    idempotency_key := gen_random_uuid()::text
) as request_id;
```

The key is sent as an `Idempotency-Key` header and every attempt of that request carries the same value. It replaces any header of that name already on `headers`. If the API expects the key under a different name, put it on `headers` directly, headers are also kept as they are across retries.

### Delay between attempts

The delay starts at `pg_net.retry_base_delay_milliseconds` and doubles on every attempt, up to `pg_net.retry_max_delay_milliseconds`. With the defaults, retries happen 1s, 2s, 4s, 8s ... up to 60s after the previous attempt.

A `Retry-After` response header, in either its delay-seconds or its HTTP-date form, takes precedence over this backoff. It's also capped by `pg_net.retry_max_delay_milliseconds`.

Note that `timeout_milliseconds` applies to each attempt, not to the request as a whole.

---

# Practical Examples

## Syncing data with an external data source using triggers

The following example comes from [Typesense's Supabase Sync guide](https://typesense.org/docs/guide/supabase-full-text-search.html#syncing-individual-deletes)

```sql
-- Create the function to delete the record from Typesense
CREATE OR REPLACE FUNCTION delete_record()
    RETURNS TRIGGER
    LANGUAGE plpgSQL
AS $$
BEGIN
    SELECT net.http_delete(
        url := format('<TYPESENSE URL>/collections/products/documents/%s', OLD.id),
        headers := '{"X-Typesense-API-KEY": "<Typesense_API_KEY>"}'
    )
    RETURN OLD;
END $$;

-- Create the trigger that calls the function when a record is deleted from the products table
CREATE TRIGGER delete_products_trigger
    AFTER DELETE ON public.products
    FOR EACH ROW
    EXECUTE FUNCTION delete_products();
```

## Calling a serverless function every minute with PG_CRON

The [PG_CRON](https://github.com/citusdata/pg_cron) extension enables PostgreSQL to become its own cron server. With it you can schedule regular calls to activate serverless functions.

> Useful links:
>
> * [Cron Syntax Helper](https://crontab.guru/)

### Example Cron job to call serverless function

```sql
SELECT cron.schedule(
	'cron-job-name',
	'* * * * *', -- Executes every minute (cron syntax)
	$$
	    -- SQL query
	    SELECT net.http_get(
		-- URL of Edge function
		url:='https://<reference id>.functions.supabase.co/example',
		headers:='{
		    "Content-Type": "application/json",
		    "Authorization": "Bearer <TOKEN>"
		}'::JSONB
	    ) as request_id;
	$$
);
```

## Retrying failed requests

pg_net retries a failed request on its own when the request is made with `max_retries`, see [Retries](#retries). What follows is how to retry requests that already exhausted their retries, or that were made without them.

Every request made is logged within the net._http_response table. To identify failed requests, you can execute a query on the table, filtering for requests where the status code is 500 or higher.

### Finding failed requests

```sql
SELECT
    *
FROM net._http_response
WHERE status_code >= 500;
```

While the net.\_http_response table logs each request, it doesn't store all the necessary information to retry failed requests. To facilitate this, we need to create a request tracking table and a wrapper function around the PG_NET request functions. This will help us store the required details for each request.

### Creating a Request Tracker Table

```sql
CREATE TABLE request_tracker(
    method TEXT,
    url TEXT,
    params JSONB,
    body JSONB,
    headers JSONB,
    request_id BIGINT
)
```

Below is a function called request_wrapper, which wraps around the PG_NET request functions. This function records every request's details in the request_tracker table, facilitating future retries if needed.

### Creating a Request Wrapper Function

```sql
CREATE OR REPLACE FUNCTION request_wrapper(
    method TEXT,
    url TEXT,
    params JSONB DEFAULT '{}'::JSONB,
    body JSONB DEFAULT '{}'::JSONB,
    headers JSONB DEFAULT '{}'::JSONB
)
RETURNS BIGINT
AS $$
DECLARE
    request_id BIGINT;
BEGIN

    IF method = 'DELETE' THEN
        SELECT net.http_delete(
            url:=url,
            params:=params,
            headers:=headers
        ) INTO request_id;
    ELSIF method = 'POST' THEN
        SELECT net.http_post(
            url:=url,
            body:=body,
            params:=params,
            headers:=headers
        ) INTO request_id;
    ELSIF method = 'GET' THEN
        SELECT net.http_get(
            url:=url,
            params:=params,
            headers:=headers
        ) INTO request_id;
    ELSE
        RAISE EXCEPTION 'Method must be DELETE, POST, or GET';
    END IF;

    INSERT INTO request_tracker (method, url, params, body, headers, request_id)
    VALUES (method, url, params, body, headers, request_id);

    RETURN request_id;
END;
$$
LANGUAGE plpgsql;
```

To retry a failed request recorded via the wrapper function, use the following query. This will select failed requests, retry them, and then remove the original request data from both the net.\_http_response and request_tracker tables.

### Retrying failed requests

```sql
WITH retry_request AS (
    SELECT
        request_tracker.method,
        request_tracker.url,
        request_tracker.params,
        request_tracker.body,
        request_tracker.headers,
        request_tracker.request_id
    FROM request_tracker
    INNER JOIN net._http_response ON net._http_response.id = request_tracker.request_id
    WHERE net._http_response.status_code >= 500
    LIMIT 3
),
retry AS (
    SELECT
        request_wrapper(retry_request.method, retry_request.url, retry_request.params, retry_request.body, retry_request.headers)
    FROM retry_request
),
delete_http_response AS (
    DELETE FROM net._http_response
    WHERE id IN (SELECT request_id FROM retry_request)
    RETURNING *
)
DELETE FROM request_tracker
WHERE request_id IN (SELECT request_id FROM retry_request)
RETURNING *;
```

The above function can be called using cron jobs or manually to retry failed requests. It may also be beneficial to clean the request_tracker table in the process.

# Contributing

Checkout the [Contributing](CONTRIBUTING.md) page to learn more about adding to the project.
