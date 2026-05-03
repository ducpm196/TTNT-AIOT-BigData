"""Simulated streaming: read CSV (first N rows) and publish JSON ratings to Kafka."""

from __future__ import annotations

import json
import logging
import sys
import time
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

from src import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_MAX_ROWS: int = 1000


def _bootstrap_servers_list(bootstrap: str) -> list[str]:
    """Split comma-separated bootstrap string into broker list.

    Args:
        bootstrap: Kafka bootstrap servers string.

    Returns:
        list[str]: Broker host:port entries.
    """
    return [h.strip() for h in bootstrap.split(",") if h.strip()]


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create a Kafka producer with JSON UTF-8 payloads.

    Args:
        bootstrap_servers: Comma-separated brokers (same as consumer apps).

    Returns:
        KafkaProducer: Configured producer.

    Raises:
        RuntimeError: If the producer cannot be constructed.
    """
    try:
        return KafkaProducer(
            bootstrap_servers=_bootstrap_servers_list(bootstrap_servers),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=3,
        )
    except Exception as exc:
        logger.exception("KafkaProducer creation failed")
        raise RuntimeError("Could not create Kafka producer") from exc


def row_to_payload(row: Any) -> dict[str, Any]:
    """Build canonical JSON payload from one CSV row.

    Args:
        row: A pandas Series row.

    Returns:
        dict[str, Any]: Payload with user_id, parent_asin, rating, timestamp.
    """
    ts = row["timestamp"] if "timestamp" in row.index and pd.notna(row["timestamp"]) else 0
    try:
        ts_int = int(ts)
    except (TypeError, ValueError):
        ts_int = 0
    return {
        "user_id": str(row["user_id"]),
        "parent_asin": str(row["parent_asin"]),
        "rating": float(row["rating"]),
        "timestamp": ts_int,
    }


def produce_ratings(
    csv_path: Path,
    topic: str,
    bootstrap_servers: str,
    max_rows: int = DEFAULT_MAX_ROWS,
    sleep_seconds: float = 1.0,
) -> None:
    """Read CSV with pandas and send each row as JSON to Kafka.

    Args:
        csv_path: Ratings CSV path.
        topic: Kafka topic name.
        bootstrap_servers: Kafka bootstrap servers.
        max_rows: Maximum rows to read (simulates sampling for tests).
        sleep_seconds: Delay between messages (simulated real-time).

    Raises:
        FileNotFoundError: If CSV is missing.
        RuntimeError: On Kafka publish failures after retries.
    """
    if not csv_path.is_file():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    try:
        df = pd.read_csv(csv_path, nrows=max_rows)
    except Exception as exc:
        logger.exception("Failed to read CSV")
        raise ValueError(f"Could not read CSV: {csv_path}") from exc

    required = {"user_id", "parent_asin", "rating"}
    if not required.issubset(set(df.columns)):
        raise ValueError(f"CSV must contain columns {required}, got {list(df.columns)}")

    producer = create_producer(bootstrap_servers)
    try:
        for _, row in df.iterrows():
            payload = row_to_payload(row)
            try:
                future = producer.send(topic, value=payload)
                future.get(timeout=30)
                logger.info("Sent user=%s item=%s", payload["user_id"], payload["parent_asin"])
            except KafkaError as exc:
                logger.exception("Send failed")
                raise RuntimeError("Kafka send failed") from exc
            time.sleep(sleep_seconds)
        producer.flush()
        logger.info("Finished sending %d messages to %s", len(df), topic)
    finally:
        producer.close()


def main() -> None:
    """CLI: push sampled ratings to Kafka topic ``amazon_ratings``."""
    import argparse

    parser = argparse.ArgumentParser(description="Publish CSV ratings to Kafka for streaming demo.")
    parser.add_argument(
        "--max-rows",
        type=int,
        default=DEFAULT_MAX_ROWS,
        help="Max CSV rows to publish (default 1000).",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=1.0,
        help="Seconds between messages (default 1.0).",
    )
    args = parser.parse_args()

    try:
        produce_ratings(
            config.DATA_CSV_PATH,
            config.KAFKA_TOPIC_RATINGS,
            config.KAFKA_BOOTSTRAP_SERVERS,
            max_rows=args.max_rows,
            sleep_seconds=args.sleep,
        )
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        sys.exit(2)
    except (RuntimeError, ValueError) as exc:
        logger.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
