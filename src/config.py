"""Central configuration for Amazon Musical Instruments recommender system.

All paths and connection constants live here so scripts stay aligned across
batch training, Kafka, Spark Streaming, and Cassandra demo queries.
"""

from __future__ import annotations

import os
import sys
import urllib.request
from pathlib import Path

# -----------------------------------------------------------------------------
# Paths (project root = parent of ``src/``)
# -----------------------------------------------------------------------------
_PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent

DATA_DIR: Path = _PROJECT_ROOT / "data"
DEFAULT_CSV_NAME: str = "Musical_Instruments.csv"
DATA_CSV_PATH: Path = DATA_DIR / DEFAULT_CSV_NAME

MODEL_DIR: Path = _PROJECT_ROOT / "models" / "als_pipeline"

# Kafka (alias ``KAFKA_BROKER`` matches coursework wording)
KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)
KAFKA_BROKER: str = KAFKA_BOOTSTRAP_SERVERS
KAFKA_TOPIC_RATINGS: str = "amazon_ratings"

# Spark Structured Streaming checkpoint
CHECKPOINT_DIR: Path = _PROJECT_ROOT / "checkpoints" / "streaming"
# Hadoop tmp for Spark driver on local disk (checkpoint / ML I/O)
SPARK_HADOOP_TMP_DIR: Path = _PROJECT_ROOT / ".spark_tmp"

# Cassandra
CASSANDRA_HOSTS: tuple[str, ...] = tuple(
    h.strip()
    for h in os.environ.get("CASSANDRA_HOSTS", "127.0.0.1").split(",")
    if h.strip()
)
CASSANDRA_PORT: int = int(os.environ.get("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE: str = "amazon_rs"
CASSANDRA_TABLE_RECOMMENDATIONS: str = "recommendations"
# cassandra-driver: Cassandra 4.x native protocol; LBP for single-node Docker
CASSANDRA_PROTOCOL_VERSION: int = int(os.environ.get("CASSANDRA_PROTOCOL_VERSION", "5"))
CASSANDRA_LOCAL_DC: str = os.environ.get("CASSANDRA_LOCAL_DC", "datacenter1")

# Spark packages (Scala 2.12) — versions must match pyspark==3.5.1
SPARK_VERSION: str = "3.5.1"
SCALA_BINARY: str = "2.12"
SPARK_SQL_KAFKA_PACKAGE: str = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY}:{SPARK_VERSION}"
)
SPARK_CASSANDRA_CONNECTOR_PACKAGE: str = (
    f"com.datastax.spark:spark-cassandra-connector_{SCALA_BINARY}:3.5.1"
)
SPARK_PACKAGES: str = f"{SPARK_SQL_KAFKA_PACKAGE},{SPARK_CASSANDRA_CONNECTOR_PACKAGE}"

# ALS / training defaults
ALS_RANK: int = 10
ALS_MAX_ITER: int = 10
ALS_REG_PARAM: float = 0.1
TEST_FRACTION: float = 0.2
RANDOM_SEED: int = 42

# Streaming (Spark Structured Streaming only — see ``src/3_streaming_app.py``)
STREAM_TRIGGER_SECONDS: str = "5 seconds"
KAFKA_STARTING_OFFSETS: str = "earliest"

# winutils (Hadoop) for Windows — Spark ML model save needs a valid HADOOP_HOME
_WINUTILS_URL: str = (
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe"
)


def cassandra_cluster_factory():
    """Return a ``cassandra.cluster.Cluster`` tuned for local ``cassandra:4.x`` Docker."""
    from cassandra.cluster import Cluster
    from cassandra.policies import DCAwareRoundRobinPolicy

    return Cluster(
        contact_points=list(CASSANDRA_HOSTS),
        port=CASSANDRA_PORT,
        protocol_version=CASSANDRA_PROTOCOL_VERSION,
        load_balancing_policy=DCAwareRoundRobinPolicy(CASSANDRA_LOCAL_DC),
    )


def prepare_local_spark_environment(project_root: Path) -> None:
    """Set Python executables for Spark workers and, on Windows, HADOOP_HOME + winutils.

    Spark's Hadoop layer expects ``winutils.exe`` when writing ML pipelines to local disk
    on Windows. A minimal ``.hadoop_home/bin`` layout is created on first use.

    On Linux/WSL, ``streaming`` sets ``-Dhadoop.home.dir`` to ``.hadoop_home``; the directory
    must exist so the JVM does not point at a missing path (unlike Windows, no winutils).

    Args:
        project_root: Repository root (parent of ``src/``).
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    hadoop_home = project_root / ".hadoop_home"
    hadoop_home.mkdir(parents=True, exist_ok=True)

    if os.name != "nt":
        return

    bin_dir = hadoop_home / "bin"
    winutils = bin_dir / "winutils.exe"
    if not winutils.is_file():
        bin_dir.mkdir(parents=True, exist_ok=True)
        urllib.request.urlretrieve(_WINUTILS_URL, str(winutils))

    hadoop_home_str = str(hadoop_home.resolve())
    os.environ["HADOOP_HOME"] = hadoop_home_str

    # Child processes (e.g. Hadoop Shell → winutils) expect bin on PATH on Windows.
    bin_str = str(bin_dir.resolve())
    path = os.environ.get("PATH", "")
    if bin_str not in path:
        os.environ["PATH"] = bin_str + os.pathsep + path
