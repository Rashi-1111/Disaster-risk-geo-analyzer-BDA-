"""
Spark Structured Streaming consumer for disaster risk prediction.

This module reads events from Kafka, parses JSON, engineers features, trains a
simple KMeans model on static seed data, predicts risk clusters on streaming
events, and writes results to both console and CSV.
"""

from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    expr,
    first,
    from_json,
    lit,
    when,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from config import (
    CHECKPOINT_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KMEANS_K,
    KMEANS_MAX_ITER,
    KMEANS_SEED,
    OUTPUT_DIR,
    SPARK_APP_NAME,
    SPARK_MASTER,
    TRIGGER_INTERVAL,
    WATERMARK_DURATION,
    WINDOW_DURATION,
)
from utils import get_logger


LOGGER = get_logger("consumer")


def create_spark_session() -> SparkSession:
    """Create a local Spark session with Kafka integration support."""
    return (
        SparkSession.builder.master(SPARK_MASTER)
        .appName(SPARK_APP_NAME)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def get_event_schema() -> StructType:
    """Define the schema for JSON events read from Kafka."""
    return StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("title", StringType(), True),
            StructField("category", StringType(), True),
            StructField("source", StringType(), True),
            StructField("status", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True),
            StructField("severity", DoubleType(), True),
            StructField("region", StringType(), True),
            StructField("ingested_at", StringType(), True),
        ]
    )


def train_kmeans_pipeline(spark: SparkSession) -> PipelineModel:
    """
    Train a tiny local KMeans model.

    We use seed data so the project works locally without a separate training
    pipeline while still demonstrating MLlib clustering.
    """
    training_rows = [
        ("low-1", 2.0, 5.0, 10.0),
        ("low-2", 3.0, 10.0, 15.0),
        ("low-3", 4.0, 12.0, 20.0),
        ("mid-1", 5.5, 20.0, 30.0),
        ("mid-2", 6.0, 25.0, 40.0),
        ("mid-3", 7.0, 35.0, 45.0),
        ("high-1", 8.0, 50.0, 60.0),
        ("high-2", 9.0, 70.0, 80.0),
        ("high-3", 9.5, 90.0, 95.0),
    ]

    training_df = spark.createDataFrame(
        training_rows,
        ["event_id", "severity", "window_event_count", "avg_severity"],
    )

    assembler = VectorAssembler(
        inputCols=["severity", "window_event_count", "avg_severity"],
        outputCol="raw_features",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True,
    )

    assembled_df = assembler.transform(training_df)
    scaled_df = scaler.fit(assembled_df).transform(assembled_df)

    kmeans = KMeans(
        k=KMEANS_K,
        seed=KMEANS_SEED,
        maxIter=KMEANS_MAX_ITER,
        featuresCol="features",
        predictionCol="cluster_id",
    )

    scaler_model = scaler.fit(assembled_df)
    scaled_training_df = scaler_model.transform(assembled_df)
    kmeans_model = kmeans.fit(scaled_training_df)

    LOGGER.info("KMeans model trained successfully with k=%s", KMEANS_K)
    return PipelineModel(stages=[assembler, scaler_model, kmeans_model])


def parse_stream(kafka_df: DataFrame) -> DataFrame:
    """Parse Kafka JSON payload into structured columns."""
    schema = get_event_schema()

    parsed_df = (
        kafka_df.selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), schema).alias("data"))
        .select("data.*")
        .withColumn("severity", when(col("severity").isNull(), lit(5.0)).otherwise(col("severity")))
        .withColumn("latitude", when(col("latitude").isNull(), lit(0.0)).otherwise(col("latitude")))
        .withColumn("longitude", when(col("longitude").isNull(), lit(0.0)).otherwise(col("longitude")))
        .withColumn("region", when(col("region").isNull(), lit("UNKNOWN_REGION")).otherwise(col("region")))
        .withColumn("event_timestamp", expr("to_timestamp(event_time)"))
        .withColumn(
            "event_timestamp",
            when(col("event_timestamp").isNull(), current_timestamp()).otherwise(col("event_timestamp")),
        )
    )

    return parsed_df


def add_window_features(events_df: DataFrame) -> DataFrame:
    """Compute hotspot and rolling window features for the last 10 minutes."""
    aggregated_df = (
        events_df.withWatermark("event_timestamp", WATERMARK_DURATION)
        .groupBy(
            expr(f"window(event_timestamp, '{WINDOW_DURATION}')"),
            col("region"),
        )
        .agg(
            first("event_id").alias("event_id"),
            first("title").alias("title"),
            first("category").alias("category"),
            count("*").alias("window_event_count"),
            avg("severity").alias("avg_severity"),
            avg("severity").alias("severity"),
        )
    )
    return aggregated_df


def map_cluster_to_risk(predictions_df: DataFrame) -> DataFrame:
    """
    Convert cluster IDs into human-friendly risk labels.

    For simplicity, we map based on severity after clustering. This keeps the
    project explainable in a viva.
    """
    return (
        predictions_df.withColumn(
            "risk_level",
            when(col("severity") >= 8.0, lit("RED"))
            .when(col("severity") >= 5.0, lit("YELLOW"))
            .otherwise(lit("GREEN")),
        )
        .withColumn(
            "hotspot_status",
            when(col("window_event_count") >= 3, lit("HOTSPOT")).otherwise(lit("NORMAL")),
        )
    )


def build_prediction_stream(spark: SparkSession) -> DataFrame:
    """Read from Kafka and prepare a streaming DataFrame with predictions."""
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = parse_stream(kafka_df)
    feature_df = add_window_features(parsed_df)
    model = train_kmeans_pipeline(spark)
    predictions_df = model.transform(feature_df)
    final_df = map_cluster_to_risk(predictions_df)

    return final_df.select(
        "event_id",
        "title",
        "category",
        "region",
        "severity",
        "window_event_count",
        "avg_severity",
        "cluster_id",
        "risk_level",
        "hotspot_status",
        col("window.start").alias("event_timestamp"),
    )


def start_streaming_queries(prediction_df: DataFrame) -> None:
    """Write streaming results to console and CSV output."""
    console_query = (
        prediction_df.writeStream.outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/console")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    csv_query = (
        prediction_df.writeStream.outputMode("append")
        .format("csv")
        .option("path", OUTPUT_DIR)
        .option("header", "true")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/csv")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    LOGGER.info("Streaming queries started")
    prediction_df.sparkSession.streams.awaitAnyTermination()


def main() -> None:
    """Entry point for the Spark streaming consumer."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        prediction_df = build_prediction_stream(spark)
        start_streaming_queries(prediction_df)
    except KeyboardInterrupt:
        LOGGER.info("Consumer stopped by user")
    except Exception as exc:  # pragma: no cover - runtime safety
        LOGGER.exception("Streaming application failed: %s", exc)
        raise
    finally:
        spark.stop()
        LOGGER.info("Spark session stopped")


if __name__ == "__main__":
    main()
