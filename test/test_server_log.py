from cluster import server_log_text
from common import wait_until


def test_server_log_is_readable():
    """The worker's startup line can be read from the server log"""

    wait_until(
        lambda: "pg_net worker started with a config of" in server_log_text(),
        bool,
        description="the worker's startup line in the server log",
    )
