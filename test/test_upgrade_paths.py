"""Every existing install must reach the schema of a fresh one through `alter extension pg_net update`."""

import time
from contextlib import contextmanager
from pathlib import Path

import psycopg
import pytest

from common import wait_until

FIXTURES = Path(__file__).parent / "fixtures" / "upgrade"

# the fork's 0.20.3 and 0.21.0 install scripts and its old 0.20.4--0.21.0 update, each with the
# name it had in the extension directory
FORK_0_20_3 = ("fork_0.20.3.sql", "pg_net--0.20.3.sql")
FORK_0_21_0 = ("fork_0.21.0.sql", "pg_net--0.21.0.sql")
FORK_UPDATE = ("fork_update_0.20.4_to_0.21.0.sql", "pg_net--0.20.4--0.21.0.sql")

SCHEMA_QUERIES = {
    "schema": """
        select nspname, pg_get_userbyid(nspowner),
            (select array_agg(a::text order by a::text)
             from unnest(coalesce(nspacl, acldefault('n', nspowner))) a),
            obj_description(oid, 'pg_namespace')
        from pg_namespace where nspname = 'net'
    """,
    "function": """
        select oid::regprocedure::text, pg_get_functiondef(oid), pg_get_userbyid(proowner),
            (select array_agg(a::text order by a::text)
             from unnest(coalesce(proacl, acldefault('f', proowner))) a),
            obj_description(oid, 'pg_proc')
        from pg_proc where pronamespace = 'net'::regnamespace
    """,
    "relation": """
        select relname, relkind, relpersistence, pg_get_userbyid(relowner), reloptions,
            (select array_agg(a::text order by a::text)
             from unnest(coalesce(relacl, acldefault(
                 case relkind when 'S' then 's' else 'r' end::"char", relowner))) a),
            obj_description(oid, 'pg_class')
        from pg_class where relnamespace = 'net'::regnamespace
    """,
    "column": """
        select c.relname || '.' || a.attname,
            row_number() over (partition by c.oid order by a.attnum),
            format_type(a.atttypid, a.atttypmod), a.attnotnull,
            pg_get_expr(d.adbin, d.adrelid), a.attidentity, a.attacl::text
        from pg_class c
        join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
        left join pg_attrdef d on d.adrelid = c.oid and d.adnum = a.attnum
        where c.relnamespace = 'net'::regnamespace and c.relkind in ('r', 'c')
    """,
    "constraint": """
        select coalesce(nullif(conrelid, 0)::regclass::text, contypid::regtype::text) || '.' || conname,
            contype, pg_get_constraintdef(oid), convalidated
        from pg_constraint where connamespace = 'net'::regnamespace
    """,
    "index": """
        select indexrelid::regclass::text, pg_get_indexdef(indexrelid), indisvalid
        from pg_index join pg_class c on c.oid = indrelid
        where c.relnamespace = 'net'::regnamespace
    """,
    "type": """
        select t.oid::regtype::text, typtype, pg_get_userbyid(typowner),
            (select array_agg(a::text order by a::text)
             from unnest(coalesce(typacl, acldefault('T', typowner))) a),
            format_type(typbasetype, typtypmod), typnotnull, typdefault,
            (select array_agg(enumlabel::text order by enumsortorder)
             from pg_enum where enumtypid = t.oid)
        from pg_type t where typnamespace = 'net'::regnamespace
    """,
    "sequence": """
        select sequencename, data_type::text, start_value, min_value, max_value,
            increment_by, cycle, cache_size,
            pg_get_serial_sequence('net.http_request_queue', 'id')
        from pg_sequences where schemaname = 'net'
    """,
    "member": """
        select pg_describe_object(d.classid, d.objid, d.objsubid)
        from pg_depend d join pg_extension e on e.oid = d.refobjid
        where d.refclassid = 'pg_extension'::regclass and e.extname = 'pg_net' and d.deptype = 'e'
    """,
}


@pytest.fixture
def db():
    conn = psycopg.connect("dbname=postgres", autocommit=True)
    conn.execute("drop extension if exists pg_net cascade")
    yield conn
    conn.execute("drop extension if exists pg_net cascade")
    conn.close()


def extension_dir(db):
    """The directory of the pg_net.control in use, where postgres looks for the scripts"""
    sharedir = db.execute(
        "select setting from pg_config where name = 'SHAREDIR'"
    ).fetchone()[0]
    system = Path(sharedir) / "extension"
    # known to postgres 18, and to older versions patched to have it
    path = db.execute(
        "select current_setting('extension_control_path', true)"
    ).fetchone()[0]
    for entry in (path or "").split(":"):
        if entry == "$system":
            candidates = [system]
        elif entry:
            # a patched older version can take the entry as the directory itself
            candidates = [Path(entry) / "extension", Path(entry)]
        else:
            continue
        for directory in candidates:
            if (directory / "pg_net.control").exists():
                return directory
    return system


@contextmanager
def fixture_script(db, script):
    """Puts a fixture in the extension directory, removing it again whatever happens"""
    fixture, name = script
    target = extension_dir(db) / name
    with target.open("x") as f:
        try:
            f.write((FIXTURES / fixture).read_text())
            f.flush()
            yield
        finally:
            target.unlink()


def version(db):
    return db.execute(
        "select extversion from pg_extension where extname = 'pg_net'"
    ).fetchone()[0]


def update_path(db, source, target):
    return db.execute(
        "select path from pg_extension_update_paths('pg_net') where source = %s and target = %s",
        (source, target),
    ).fetchone()[0]


def schema(db):
    objects = {"version": version(db)}
    for kind, query in SCHEMA_QUERIES.items():
        for row in db.execute(query).fetchall():
            objects[f"{kind} {row[0]}"] = row[1:]
    return objects


def differences(fresh, upgraded):
    report = []
    for key in sorted(fresh.keys() | upgraded.keys()):
        if key not in upgraded:
            report.append(f"missing: {key}")
        elif key not in fresh:
            report.append(f"extra: {key}")
        elif fresh[key] != upgraded[key]:
            report.append(
                f"differs: {key}\n  fresh:    {fresh[key]!r}\n  upgraded: {upgraded[key]!r}"
            )
    return "\n".join(report)


def install_upstream_0_20_6(db):
    db.execute("create extension pg_net version '0.20.6'")


def install_fork_0_20_3(db):
    with fixture_script(db, FORK_0_20_3):
        db.execute("create extension pg_net version '0.20.3'")


def apply_fork_update(db):
    with fixture_script(db, FORK_UPDATE):
        assert update_path(db, "0.20.3", "0.21.0") == "0.20.3--0.20.4--0.21.0"
        db.execute("alter extension pg_net update to '0.21.0'")


def install_fork_0_20_3_then_0_21_0(db):
    install_fork_0_20_3(db)
    apply_fork_update(db)


def install_older_0_20_3_then_0_21_0(db):
    """An install that reached 0.20.3 by updates, then took the fork's old update"""
    db.execute("create extension pg_net version '0.20.3'")
    apply_fork_update(db)


def install_fork_0_21_0(db):
    with fixture_script(db, FORK_0_21_0):
        db.execute("create extension pg_net version '0.21.0'")


@pytest.mark.parametrize(
    "install",
    [
        install_upstream_0_20_6,
        install_fork_0_20_3,
        install_fork_0_20_3_then_0_21_0,
        install_older_0_20_3_then_0_21_0,
        install_fork_0_21_0,
    ],
)
def test_update_reaches_the_fresh_schema(db, install):
    db.execute("create extension pg_net")
    fresh = schema(db)
    db.execute("drop extension pg_net cascade")

    install(db)
    db.execute("alter extension pg_net update")

    report = differences(fresh, schema(db))
    assert not report, f"\n{report}"


@pytest.mark.parametrize(
    "install", [install_upstream_0_20_6, install_fork_0_20_3], ids=lambda f: f.__name__
)
def test_queued_request_survives_the_update(db, install):
    install(db)
    request_id = db.execute(
        "select net.http_get('http://127.0.0.1:8080/anything')"
    ).fetchone()[0]

    # the worker leaves the queue alone until the schema is current
    time.sleep(1.5)
    queued = "select count(*) from net.http_request_queue"
    assert db.execute(queued).fetchone()[0] == 1

    db.execute("alter extension pg_net update")
    db.execute("select net.wake()")

    status = wait_until(
        lambda: db.execute(
            "select status_code from net._http_response where id = %s", (request_id,)
        ).fetchone(),
        lambda row: row is not None,
        description="the queued request to be processed",
    )
    assert status == (200,)
