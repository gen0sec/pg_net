-- `public` can be on the search path here, and every role can own functions there.
set local search_path = pg_catalog, pg_temp;

-- Also keeps out triggers that are being created right now. The queue comes first, as in a transaction
-- that makes a request and then reads responses. The opposite order can deadlock with this.
lock table net.http_request_queue, net._http_response in access exclusive mode;

-- The fork's 0.21.0 skipped upstream's 0.20.4--0.20.6 update, on databases it upgraded as well as
-- in its install script. Its statements run again here, they change nothing where they already ran.

create or replace function net.http_collect_response(
    -- request_id reference
    request_id bigint,
    -- when `true`, return immediately. when `false` wait for the request to complete before returning
    async bool default true
)
    -- http response composite wrapped in a result type
    returns net.http_response_result
    volatile
    language plpgsql
as $$
begin
  raise notice 'The net.http_collect_response function is deprecated.';
  return net._http_collect_response(request_id, async);
end;
$$;

create or replace function net._http_collect_response(
    -- request_id reference
    request_id bigint,
    -- when `true`, return immediately. when `false` wait for the request to complete before returning
    async bool default true
)
    -- http response composite wrapped in a result type
    returns net.http_response_result
    language plpgsql
as $$
declare
    rec net._http_response;
begin

    if not async then
        perform net._await_response(request_id);
    end if;

    select *
    into rec
    from net._http_response
    where id = request_id;

    if rec is null or rec.error_msg is not null then
        -- The request is either still processing or the request_id provided does not exist

        -- TODO: request in progress is indistinguishable from request that doesn't exist

        -- No request matching request_id found
        return (
            'ERROR',
            coalesce(rec.error_msg, 'request matching request_id not found'),
            null
        )::net.http_response_result;

    end if;

    -- Return a valid, populated http_response_result
    return (
        'SUCCESS',
        'ok',
        (
            rec.status_code,
            rec.headers,
            rec.content
        )::net.http_response
    )::net.http_response_result;
end;
$$;

alter table net._http_response alter column id drop not null;

create or replace function net.check_worker_is_up() returns void as $$
begin
  if not exists (select pid from pg_stat_activity where backend_type ilike '%pg_net%' and datname = current_database()) then
    raise exception using
      message = 'the pg_net background worker is not up'
    , detail  = 'no pg_net background worker is connected to this database'
    , hint    = 'check that the database is listed in pg_net.database_name and see the server log';
  end if;
end
$$ language plpgsql;

-- These calls are schema-qualified: the caller's search path could offer a function of another role
-- with a closer match for the arguments, which would run with the caller's rights.
create or replace function net._await_response(
    request_id bigint
)
    returns bool
    language plpgsql
as $$
declare
    rec net._http_response;
begin
    while rec is null loop
        select *
        into rec
        from net._http_response
        where id = request_id;

        if rec is null then
            -- Wait 50 ms before checking again
            perform pg_catalog.pg_sleep(0.05);
        end if;
    end loop;

    return true;
end;
$$;

create or replace function net._with_idempotency_key(headers jsonb, idempotency_key text)
    returns jsonb
    language sql
    immutable
as $$
    select coalesce(
        (
            select pg_catalog.jsonb_object_agg(key, value)
            from jsonb_each(coalesce(headers, '{}'::jsonb))
            where lower(key) <> 'idempotency-key'
        ),
        '{}'::jsonb
    ) || pg_catalog.jsonb_build_object('Idempotency-Key', idempotency_key);
$$;

create or replace function net.http_get(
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
as $$
declare
    request_id bigint;
    params_array text[];
begin
    select coalesce(pg_catalog.array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into params_array
    from jsonb_each_text(params);

    if idempotency_key is not null then
        headers := net._with_idempotency_key(headers, idempotency_key);
    end if;

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, timeout_milliseconds, max_retries)
    values (
        'GET',
        net._encode_url_with_params_array(url, params_array),
        headers,
        timeout_milliseconds,
        max_retries
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

create or replace function net.http_post(
    -- url for the request
    url text,
    -- body of the POST request
    body jsonb default '{}'::jsonb,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{"Content-Type": "application/json"}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int DEFAULT 5000,
    -- how many times a failed request will be retried, zero disables retries
    max_retries int default 0,
    -- value for the `Idempotency-Key` header, so a retry is not taken as a new request
    idempotency_key text default null
)
    -- request_id reference
    returns bigint
    language plpgsql
as $$
declare
    request_id bigint;
    params_array text[];
    content_type text;
begin

    -- Exctract the content_type from headers
    select
        header_value into content_type
    from
        jsonb_each_text(coalesce(headers, '{}'::jsonb)) r(header_name, header_value)
    where
        lower(header_name) = 'content-type'
    limit
        1;

    -- If the user provided new headers and omitted the content type
    -- add it back in automatically
    if content_type is null then
        select headers || '{"Content-Type": "application/json"}'::jsonb into headers;
    end if;

    -- Confirm that the content-type is "application/json" or a Kafka REST
    -- Proxy JSON media type (application/vnd.kafka.<embedded>+json, e.g.
    -- application/vnd.kafka.json.v2+json). The body parameter is jsonb so
    -- the wire payload is always JSON-shaped; this guard exists only to
    -- catch obvious mismatches between the declared header and the body.
    if content_type <> 'application/json'
       and content_type not like 'application/vnd.kafka.%+json' then
        raise exception 'Content-Type header must be "application/json" or "application/vnd.kafka.<variant>+json"';
    end if;

    select
        coalesce(pg_catalog.array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into
        params_array
    from
        jsonb_each_text(params);

    if idempotency_key is not null then
        headers := net._with_idempotency_key(headers, idempotency_key);
    end if;

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, body, timeout_milliseconds, max_retries)
    values (
        'POST',
        net._encode_url_with_params_array(url, params_array),
        headers,
        pg_catalog.convert_to(body::text, 'UTF8'),
        timeout_milliseconds,
        max_retries
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

create or replace function net.http_delete(
    -- url for the request
    url text,
    -- key/value pairs to be url encoded and appended to the `url`
    params jsonb default '{}'::jsonb,
    -- key/values to be included in request headers
    headers jsonb default '{}'::jsonb,
    -- the maximum number of milliseconds the request may take before being cancelled
    timeout_milliseconds int default 5000,
    -- optional body of the request
    body jsonb default NULL,
    -- how many times a failed request will be retried, zero disables retries
    max_retries int default 0,
    -- value for the `Idempotency-Key` header, so a retry is not taken as a new request
    idempotency_key text default null
)
    -- request_id reference
    returns bigint
    language plpgsql
as $$
declare
    request_id bigint;
    params_array text[];
begin
    select coalesce(pg_catalog.array_agg(net._urlencode_string(key) || '=' || net._urlencode_string(value)), '{}')
    into params_array
    from jsonb_each_text(params);

    if idempotency_key is not null then
        headers := net._with_idempotency_key(headers, idempotency_key);
    end if;

    -- Add to the request queue
    insert into net.http_request_queue(method, url, headers, body, timeout_milliseconds, max_retries)
    values (
        'DELETE',
        net._encode_url_with_params_array(url, params_array),
        headers,
        pg_catalog.convert_to(body::text, 'UTF8'),
        timeout_milliseconds,
        max_retries
    )
    returning id
    into request_id;

    perform net.wake();

    return request_id;
end
$$;

-- A trigger on these tables runs as the role of the background worker, or as whoever makes a request.
revoke trigger on net.http_request_queue, net._http_response from public;

-- Who created a trigger is not recorded, so none of them can be trusted.
do $$
declare
  t record;
begin
  for t in
    select tg.tgrelid::regclass as tbl, tg.tgname, tg.tgfoid::regprocedure as func
    from pg_trigger tg
    where tg.tgrelid in ('net.http_request_queue'::regclass, 'net._http_response'::regclass)
      and not tg.tgisinternal
      and tg.tgenabled <> 'D'
    order by 1, 2
  loop
    raise warning 'disabled trigger % on %', t.tgname, t.tbl
      using detail = format('It calls %s. Before 0.22.0 every role could create triggers on this table.', t.func),
            hint = format('Review its function, condition and arguments. To keep it, run: alter table %s enable trigger %I;', t.tbl, t.tgname);
  end loop;

  for t in
    select c.oid::regclass as tbl, a.grantor::regrole as grantor
    from pg_class c, aclexplode(c.relacl) a
    where c.oid in ('net.http_request_queue'::regclass, 'net._http_response'::regclass)
      and a.grantee = 0
      and a.privilege_type = 'TRIGGER'
  loop
    raise warning 'every role can still create triggers on %', t.tbl
      using detail = format('Role %s granted this privilege to PUBLIC.', t.grantor),
            hint = format('Run as %s: revoke trigger on %s from public;', t.grantor, t.tbl);
  end loop;
end;
$$;

alter table net.http_request_queue disable trigger user;
alter table net._http_response disable trigger user;
