import contextlib

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from sqlalchemy import text
import psycopg

from cluster import server_log_pattern, server_log_text
from common import PSYCOPG_CONNSTR

# more than one full run writes
SERVER_LOG_TAIL_LINES = 20000


def pytest_sessionstart(session):
    # locate the log now: a failing run may leave the server down
    with contextlib.suppress(psycopg.OperationalError):
        server_log_pattern()


def pytest_sessionfinish(session, exitstatus):
    if exitstatus == 0:
        return

    with contextlib.suppress(psycopg.OperationalError):
        lines = server_log_text().splitlines()[-SERVER_LOG_TAIL_LINES:]
        print("\n--- end of the server log")
        print("\n".join(lines))


@pytest.fixture(scope="function")
def engine():
    engine = create_engine(PSYCOPG_CONNSTR)
    yield engine
    engine.dispose()


@pytest.fixture(scope="function")
def conn():
    """Direct connection via psycopg"""

    conn = psycopg.connect("dbname=postgres")

    conn.execute("create extension if not exists pg_net;")
    conn.commit()

    yield conn

    conn.rollback()

    conn.execute("drop extension if exists pg_net cascade;")
    conn.commit()


@pytest.fixture(scope="function")
def sess(engine):
    session = Session(engine)

    # Reset sequences and tables between tests
    session.execute(
        text(
            """
    create extension if not exists pg_net;
    """
        )
    )
    session.commit()

    yield session

    session.rollback()

    session.execute(
        text(
            """
    drop extension if exists pg_net cascade;
    """
        )
    )
    session.commit()


@pytest.fixture(scope="function")
def autocommit_sess(engine):
    ac_engine = engine.execution_options(isolation_level="AUTOCOMMIT")
    session = Session(ac_engine)

    yield session
