"""Create Cassandra keyspace and recommendations table (idempotent).

Run after Cassandra is healthy:

    python scripts/init_cassandra_schema.py

Uses the same hosts/port as ``src.config``.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

# Allow importing project config when run from repo root
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src import config  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

CREATE_KEYSPACE_CQL: str = """
CREATE KEYSPACE IF NOT EXISTS %s
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
"""

CREATE_TABLE_CQL: str = """
CREATE TABLE IF NOT EXISTS %s.%s (
    user_id text PRIMARY KEY,
    recommended_items list<text>
);
"""


def main() -> None:
    """Connect to Cassandra and apply schema DDL."""
    try:
        cluster = config.cassandra_cluster_factory()
        session = cluster.connect()
    except Exception as exc:
        logger.exception("Could not connect to Cassandra at %s:%s", config.CASSANDRA_HOSTS, config.CASSANDRA_PORT)
        raise SystemExit(1) from exc

    try:
        session.execute(CREATE_KEYSPACE_CQL % config.CASSANDRA_KEYSPACE)
        session.set_keyspace(config.CASSANDRA_KEYSPACE)
        session.execute(
            CREATE_TABLE_CQL
            % (config.CASSANDRA_KEYSPACE, config.CASSANDRA_TABLE_RECOMMENDATIONS)
        )
        logger.info(
            "Schema ready: %s.%s",
            config.CASSANDRA_KEYSPACE,
            config.CASSANDRA_TABLE_RECOMMENDATIONS,
        )
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
