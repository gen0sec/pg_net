"""pg_net.database_name lists several databases, each one gets its own worker"""

import subprocess
from pathlib import Path

import psycopg
import pytest
from cluster import server_log_text
from common import wait_until

BAD_VALUE = 'invalid value for parameter "pg_net.database_name"'
SYNTAX = "List syntax is invalid."
EMPTY_NAME = "A database name is empty."
TOO_MANY = "At most 32 databases can be listed."

LONG_NAME = "x" * 64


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
