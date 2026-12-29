"""Access to the server under test beyond SQL"""

import functools
import glob
import os
import re

import psycopg


@functools.cache
def server_log_pattern():
    """
    Glob for the server log files. Cached, so that the log stays readable after
    the server is gone.
    """
    with psycopg.connect("dbname=postgres") as conn:
        data_directory, log_directory, log_filename = conn.execute(
            """
            select
                current_setting('data_directory'),
                current_setting('log_directory'),
                current_setting('log_filename');
        """
        ).fetchone()

    return os.path.join(data_directory, log_directory, re.sub("%.", "*", log_filename))


def server_log_text():
    text = ""
    for path in sorted(glob.glob(server_log_pattern())):
        with open(path, errors="replace") as log:
            text += log.read()
    return text
