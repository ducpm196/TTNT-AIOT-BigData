"""Spark Structured Streaming: Kafka → MLlib ALS (PipelineModel) → Cassandra.

Luồng bắt buộc cho đồ án Big Data:

1. ``readStream.format("kafka")`` đọc topic ratings (JSON).
2. ``foreachBatch``: ``PipelineModel`` (StringIndexer × 2 + ``ALSModel``) —
   ``ALSModel.recommendForUserSubset`` cho Top-5 ``parent_asin``.
3. Ghi Cassandra qua ``spark-cassandra-connector``.
4. ``checkpointLocation`` trỏ tới thư mục checkpoint (fault tolerance metadata).

**Điều kiện:** đã huấn luyện và lưu được ``PipelineModel`` tại ``models/als_pipeline``
(có thư mục ``metadata``). Trên Windows cần ``HADOOP_HOME`` + ``winutils.exe`` hợp lệ
để checkpoint và ML ``save`` hoạt động.

Chạy ngoài IDE (terminal riêng): ``python src/3_streaming_app.py``
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any, Callable

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def ensure_ratings_topic_exists() -> None:
    """Tạo topic Kafka nếu chưa có.

    Spark Structured Streaming đọc topic cần metadata partition ngay từ đầu. Broker có thể
    **chưa** auto-create ``amazon_ratings`` cho đến khi producer gửi message đầu tiên —
    khi đó consumer báo ``UnknownTopicOrPartitionException``.

    Gọi hàm này **trước** ``create_spark_session`` để tránh lỗi khi mở streaming trước producer.
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import KafkaError, TopicAlreadyExistsError

    brokers = [h.strip() for h in config.KAFKA_BOOTSTRAP_SERVERS.split(",") if h.strip()]
    if not brokers:
        raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS has no broker addresses")

    admin = None
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=brokers,
            client_id="amazon_als_ensure_topic",
        )
        topic = NewTopic(
            name=config.KAFKA_TOPIC_RATINGS,
            num_partitions=1,
            replication_factor=1,
        )
        try:
            admin.create_topics([topic], validate_only=False)
            logger.info("Created Kafka topic %r.", config.KAFKA_TOPIC_RATINGS)
        except TopicAlreadyExistsError:
            logger.info("Kafka topic %r already exists.", config.KAFKA_TOPIC_RATINGS)
    except KafkaError as exc:
        raise RuntimeError(
            f"Could not reach Kafka at {config.KAFKA_BOOTSTRAP_SERVERS!r} or create topic "
            f"{config.KAFKA_TOPIC_RATINGS!r}. Run `docker compose up -d` and wait until Kafka is healthy."
        ) from exc
    finally:
        if admin is not None:
            admin.close()


JSON_SCHEMA: StructType = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("parent_asin", StringType(), True),
        StructField("rating", DoubleType(), True),
        StructField("timestamp", LongType(), True),
    ]
)


def create_spark_session() -> SparkSession:
    """Tạo SparkSession: Kafka + Cassandra connector, JVM Hadoop dirs cho checkpoint/local FS.

    Returns:
        SparkSession: Session ``local[*]`` với packages Ivy.

    Raises:
        RuntimeError: Nếu khởi tạo thất bại.
    """
    config.prepare_local_spark_environment(_ROOT)

    config.SPARK_HADOOP_TMP_DIR.mkdir(parents=True, exist_ok=True)
    config.CHECKPOINT_DIR.parent.mkdir(parents=True, exist_ok=True)

    hadoop_home_jvm = str((_ROOT / ".hadoop_home").resolve()).replace("\\", "/")
    tmp_jvm = str(config.SPARK_HADOOP_TMP_DIR.resolve()).replace("\\", "/")
    driver_java_opts = (
        f"-Dhadoop.home.dir={hadoop_home_jvm} "
        f"-Dhadoop.tmp.dir={tmp_jvm} "
        "-Ddfs.permissions.enabled=false"
    )

    hosts = ",".join(config.CASSANDRA_HOSTS)
    try:
        spark = (
            SparkSession.builder.appName("AmazonALSStructuredStreaming")
            .master("local[*]")
            .config("spark.jars.packages", config.SPARK_PACKAGES)
            .config("spark.cassandra.connection.host", hosts)
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.driver.extraJavaOptions", driver_java_opts)
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        return spark
    except Exception as exc:
        logger.exception("SparkSession creation failed")
        raise RuntimeError("Could not create SparkSession") from exc


def load_pipeline_model(path: Path) -> PipelineModel:
    """Load ``PipelineModel`` đã train (StringIndexer + StringIndexer + ALS).

    Args:
        path: Thư mục ``models/als_pipeline`` (phải có ``metadata/``).

    Returns:
        PipelineModel: Mô hình đã fit.

    Raises:
        FileNotFoundError: Không tìm thấy artifact.
        RuntimeError: Load lỗi.
    """
    meta = path / "metadata"
    if not meta.is_dir():
        raise FileNotFoundError(
            f"Không có PipelineModel hợp lệ (thiếu {meta}). "
            "Chạy `python src/1_batch_train.py` sau khi cấu hình winutils/HADOOP để save thành công."
        )
    try:
        return PipelineModel.load(str(path))
    except Exception as exc:
        logger.exception("PipelineModel.load failed")
        raise RuntimeError("Failed to load PipelineModel") from exc


def _item_row_to_index(item_row: Any) -> int:
    """Lấy chỉ số item từ phần tử trong mảng ``recommendations`` của ALS."""
    if hasattr(item_row, "item_index"):
        return int(item_row.item_index)
    if isinstance(item_row, dict):
        return int(item_row["item_index"])
    return int(item_row["item_index"])


def _append_recommendations_to_cassandra(
    spark: SparkSession,
    rows: list[tuple[str, list[str]]],
) -> None:
    """Ghi batch ``(user_id, recommended_items)`` qua Cassandra Spark plugin."""
    out_schema = StructType(
        [
            StructField("user_id", StringType(), False),
            StructField("recommended_items", ArrayType(StringType()), False),
        ]
    )
    out_df = spark.createDataFrame(rows, schema=out_schema)
    (
        out_df.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .option("keyspace", config.CASSANDRA_KEYSPACE)
        .option("table", config.CASSANDRA_TABLE_RECOMMENDATIONS)
        .save()
    )


def build_foreach_batch_handler(
    pipeline_model: PipelineModel,
    item_labels: list[str],
) -> Callable[[DataFrame, int], None]:
    """Tạo hàm ``foreachBatch``: ALS MLlib ``recommendForUserSubset`` → Top-5 ASIN → Cassandra."""

    user_indexer = pipeline_model.stages[0]
    als_model = pipeline_model.stages[2]

    def foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        try:
            if batch_df.isEmpty():
                logger.debug("Batch %s empty", batch_id)
                return

            users = (
                batch_df.select("user_id")
                .distinct()
                .filter(col("user_id").isNotNull())
            )
            if users.isEmpty():
                return

            indexed = user_indexer.transform(users)
            user_vectors = indexed.select("user_index").dropDuplicates()
            if user_vectors.isEmpty():
                return

            recs = als_model.recommendForUserSubset(user_vectors, 5)
            recs_with_uid = recs.join(
                indexed.select("user_index", "user_id"),
                on="user_index",
                how="inner",
            )

            rows: list[tuple[str, list[str]]] = []
            for row in recs_with_uid.collect():
                uid = str(row["user_id"])
                raw_recs = row["recommendations"]
                asins: list[str] = []
                if raw_recs is None:
                    continue
                for item_row in raw_recs:
                    try:
                        idx = _item_row_to_index(item_row)
                    except (KeyError, TypeError, ValueError) as exc:
                        logger.warning("Skip malformed recommendation entry: %s", exc)
                        continue
                    if 0 <= idx < len(item_labels):
                        asins.append(item_labels[idx])
                if asins:
                    rows.append((uid, asins))

            if not rows:
                logger.warning("Batch %s: no recommendations to write", batch_id)
                return

            _append_recommendations_to_cassandra(spark, rows)
            logger.info(
                "Batch %s: wrote %d user recommendation rows to Cassandra",
                batch_id,
                len(rows),
            )
        except Exception:
            logger.exception("foreachBatch failed for batch_id=%s", batch_id)

    return foreach_batch


def build_streaming_query(
    spark: SparkSession,
    foreach_batch_fn: Callable[[DataFrame, int], None],
) -> Any:
    """Kafka structured stream → parse JSON → ``foreachBatch`` + ``checkpointLocation``."""
    checkpoint_abs = str(config.CHECKPOINT_DIR.resolve())

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.KAFKA_TOPIC_RATINGS)
        .option("startingOffsets", config.KAFKA_STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(
        from_json(col("value").cast("string"), JSON_SCHEMA).alias("evt")
    ).select("evt.*")

    config.CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    query = (
        parsed.writeStream.outputMode("append")
        .foreachBatch(foreach_batch_fn)
        .option("checkpointLocation", checkpoint_abs)
        .trigger(processingTime=config.STREAM_TRIGGER_SECONDS)
        .start()
    )
    return query


def run_until_terminated() -> None:
    """Khởi động streaming query và block tới khi dừng hoặc lỗi."""
    ensure_ratings_topic_exists()
    spark = create_spark_session()
    try:
        pipeline_model = load_pipeline_model(config.MODEL_DIR)
        item_indexer = pipeline_model.stages[1]
        labels = list(item_indexer.labels)

        handler = build_foreach_batch_handler(pipeline_model, labels)
        logger.info(
            "PipelineModel ALS từ %s | item label count=%d",
            config.MODEL_DIR,
            len(labels),
        )
        query = build_streaming_query(spark, handler)
        logger.info(
            "Structured Streaming đã start. kafka.bootstrap.servers=%s topic=%s checkpointLocation=%s",
            config.KAFKA_BOOTSTRAP_SERVERS,
            config.KAFKA_TOPIC_RATINGS,
            str(config.CHECKPOINT_DIR.resolve()),
        )
        query.awaitTermination()
    finally:
        spark.stop()


def main() -> None:
    """CLI: chỉ Spark Structured Streaming + MLlib ALS PipelineModel."""
    try:
        run_until_terminated()
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        sys.exit(2)
    except RuntimeError as exc:
        logger.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
