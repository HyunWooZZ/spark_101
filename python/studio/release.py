"""Closes Spark Connect sessions a program left open on the shared server.

quest runs this after a program that failed or was stopped, with the session
IDs studio.session() recorded: python release.py sc://host:port <id>...
A session the server no longer has is not an error.
"""

import sys

from pyspark.sql.connect.client import SparkConnectClient
from pyspark.sql.connect.client.retries import DefaultPolicy


def release(remote: str, session_id: str) -> None:
    client = SparkConnectClient(f"{remote}/;session_id={session_id}")
    client.set_retry_policies([DefaultPolicy(max_retries=2, max_backoff=1000)])
    try:
        client.release_session()
    finally:
        client.close()


if __name__ == "__main__":
    for sid in sys.argv[2:]:
        release(sys.argv[1], sid)
