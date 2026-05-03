"""Offline training: CSV → StringIndexer + ALS Pipeline → RMSE + saved PipelineModel."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (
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

RATINGS_SCHEMA: StructType = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("parent_asin", StringType(), True),
        StructField("rating", DoubleType(), True),
        StructField("timestamp", LongType(), True),
    ]
)


def create_spark_session(app_name: str = "AmazonALSBatchTrain") -> SparkSession:
    """Build a local Spark session for batch ML.

    Returns:
        SparkSession: Configured Spark session (``local[*]``).

    Raises:
        RuntimeError: If SparkSession creation fails.
    """
    config.prepare_local_spark_environment(_ROOT)
    try:
        spark = (
            SparkSession.builder.appName(app_name)
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        return spark
    except Exception as exc:
        logger.exception("Failed to create SparkSession")
        raise RuntimeError("SparkSession initialization failed") from exc


def load_ratings_csv(spark: SparkSession, csv_path: Path) -> DataFrame:
    """Read ratings CSV with a fixed schema.

    Args:
        spark: Active Spark session.
        csv_path: Path to ``Musical_Instruments.csv``-style file.

    Returns:
        DataFrame: Columns ``user_id``, ``parent_asin``, ``rating``, ``timestamp``.

    Raises:
        FileNotFoundError: If the file does not exist.
        ValueError: If the dataset is empty after load.
    """
    if not csv_path.is_file():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    try:
        df = (
            spark.read.option("header", True)
            .schema(RATINGS_SCHEMA)
            .csv(str(csv_path))
        )
    except Exception as exc:
        logger.exception("Failed reading CSV: %s", csv_path)
        raise ValueError(f"Could not parse CSV: {csv_path}") from exc

    if df.isEmpty():
        raise ValueError(f"CSV is empty: {csv_path}")

    cleaned = df.dropna(subset=["user_id", "parent_asin", "rating"])
    return cleaned


def build_als_pipeline() -> Pipeline:
    """Create StringIndexer + ALS stages wrapped in a Pipeline.

    Returns:
        Pipeline: Unfitted pipeline with user/item indexers and ALS.
    """
    user_indexer = StringIndexer(
        inputCol="user_id",
        outputCol="user_index",
        handleInvalid="keep",
    )
    item_indexer = StringIndexer(
        inputCol="parent_asin",
        outputCol="item_index",
        handleInvalid="keep",
    )
    als = ALS(
        userCol="user_index",
        itemCol="item_index",
        ratingCol="rating",
        coldStartStrategy="drop",
        rank=config.ALS_RANK,
        maxIter=config.ALS_MAX_ITER,
        regParam=config.ALS_REG_PARAM,
        seed=config.RANDOM_SEED,
    )
    return Pipeline(stages=[user_indexer, item_indexer, als])


def compute_rmse(predictions: DataFrame) -> float:
    """Compute RMSE on hold-out predictions (drop null predictions).

    Args:
        predictions: Transformed test set with ``rating`` and ``prediction``.

    Returns:
        float: Root mean square error.
    """
    valid = predictions.filter(col("prediction").isNotNull())
    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction",
    )
    return float(evaluator.evaluate(valid))


def train_and_save() -> float:
    """Fit pipeline on train split, evaluate RMSE, save ``PipelineModel``.

    Returns:
        float: Test RMSE.

    Raises:
        FileNotFoundError: If CSV is missing.
        RuntimeError: On Spark or I/O failures.
    """
    spark = create_spark_session()
    try:
        df = load_ratings_csv(spark, config.DATA_CSV_PATH)
        train_df, test_df = df.randomSplit(
            [1.0 - config.TEST_FRACTION, config.TEST_FRACTION],
            seed=config.RANDOM_SEED,
        )

        pipeline = build_als_pipeline()
        try:
            pipeline_model = pipeline.fit(train_df)
        except Exception as exc:
            logger.exception("Pipeline training failed")
            raise RuntimeError("ALS training failed") from exc

        try:
            predictions = pipeline_model.transform(test_df)
            rmse = compute_rmse(predictions)
        except Exception as exc:
            logger.exception("Evaluation failed")
            raise RuntimeError("RMSE evaluation failed") from exc

        logger.info("Test RMSE: %.6f", rmse)

        out_dir = config.MODEL_DIR
        out_dir.parent.mkdir(parents=True, exist_ok=True)
        try:
            pipeline_model.write().overwrite().save(str(out_dir))
            logger.info("Saved PipelineModel to %s", out_dir)
        except Exception as exc:
            logger.exception("PipelineModel.save failed")
            raise RuntimeError(
                "Could not persist PipelineModel (check HADOOP_HOME / winutils on Windows)."
            ) from exc

        meta = {
            "model_path": str(out_dir),
            "rmse_test": rmse,
            "user_labels_count": len(pipeline_model.stages[0].labels),
            "item_labels_count": len(pipeline_model.stages[1].labels),
            "note": "StringIndexer labels live inside the saved PipelineModel stages.",
        }
        meta_path = out_dir.parent / "als_pipeline_meta.json"
        meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
        logger.info("Wrote metadata: %s", meta_path)
        return rmse
    finally:
        spark.stop()


def main() -> None:
    """CLI entry: train ALS pipeline and persist artifacts."""
    try:
        rmse = train_and_save()
        print(f"Training finished. Test RMSE = {rmse:.6f}")
        print(f"Model directory: {config.MODEL_DIR}")
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        sys.exit(2)
    except (RuntimeError, ValueError) as exc:
        logger.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
