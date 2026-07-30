"""
Spark Structured Streaming consumer.

Reads clickstream events from Kafka, applies real-time transformations,
computes windowed aggregations, and writes results to:
  - Delta Lake on S3 (raw events + 1-min windowed metrics)
  - Optional console sink for local dev

Run:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,...
        consumer/streaming_job.py --config config/local.yaml
"""
from __future__ import annotations

import argparse
import sys
from typing import Optional

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, MapType,
    StringType, StructField, StructType, TimestampType,
)


# ── Avro / JSON schema for events ─────────────────────────────────────────────
EVENT_SCHEMA = StructType([
    StructField("event_id",   StringType(),                True),
    StructField("session_id", StringType(),                True),
    StructField("user_id",    StringType(),                True),
    StructField("event_type", StringType(),                True),
    StructField("page",       StringType(),                True),
    StructField("timestamp",  StringType(),                True),
    StructField("user_agent", StringType(),                True),
    StructField("ip_address", StringType(),                True),
    StructField("properties", MapType(StringType(), StringType()), True),
])


def build_spark(cfg: dict) -> SparkSession:
    spark_cfg = cfg.get("spark", {})
    return (
        SparkSession.builder
        .appName("clickstream-streaming")
        .config("spark.sql.extensions",         "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.executor.memory",         spark_cfg.get("executor_memory", "4g"))
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession, cfg: dict) -> DataFrame:
    kafka = cfg["kafka"]
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka["bootstrap_servers"])
        .option("subscribe",               kafka["topic"])
        .option("startingOffsets",         "latest")
        .option("maxOffsetsPerTrigger",    kafka.get("max_offsets_per_trigger", 50_000))
        .option("failOnDataLoss",          "false")
        .load()
    )


def parse_events(raw: DataFrame) -> DataFrame:
    """Deserialize Kafka value bytes → parsed event columns."""
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"), "offset", "partition", "timestamp")
        .select("e.*", "offset", "partition", F.col("timestamp").alias("kafka_timestamp"))
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("event_date",      F.to_date("event_timestamp"))
        # Extract nested properties into top-level columns
        .withColumn("product_id", F.col("properties")["product_id"])
        .withColumn("quantity",   F.col("properties")["quantity"].cast(IntegerType()))
        .withColumn("price",      F.col("properties")["price"].cast(DoubleType()))
        .withColumn("search_query", F.col("properties")["query"])
        .drop("properties")
    )


def compute_windowed_metrics(events: DataFrame) -> DataFrame:
    """
    1-minute tumbling window aggregations per event_type.
    Late data up to 5 minutes is accepted via watermark.
    """
    return (
        events
        .withWatermark("event_timestamp", "5 minutes")
        .groupBy(
            F.window("event_timestamp", "1 minute"),
            "event_type",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.approx_count_distinct("session_id").alias("unique_sessions"),
            F.approx_count_distinct("user_id").alias("unique_users"),
            F.sum("price").alias("revenue"),
            F.avg("price").alias("avg_price"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end",   F.col("window.end"))
        .drop("window")
    )


def write_raw_events(events: DataFrame, output_path: str, checkpoint: str):
    """Write raw parsed events to Delta Lake, partitioned by date."""
    return (
        events.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint}/raw_events")
        .option("mergeSchema", "true")
        .partitionBy("event_date", "event_type")
        .trigger(processingTime="30 seconds")
        .start(f"{output_path}/raw_events")
    )


def write_windowed_metrics(metrics: DataFrame, output_path: str, checkpoint: str):
    """Write windowed aggregations to Delta Lake."""
    return (
        metrics.writeStream
        .format("delta")
        .outputMode("update")   # update mode for aggregations
        .option("checkpointLocation", f"{checkpoint}/windowed_metrics")
        .trigger(processingTime="60 seconds")
        .start(f"{output_path}/windowed_metrics")
    )


def run(cfg: dict) -> None:
    spark   = build_spark(cfg)
    raw     = read_kafka_stream(spark, cfg)
    events  = parse_events(raw)
    metrics = compute_windowed_metrics(events)

    output     = cfg["output"]["delta_path"]
    checkpoint = cfg["output"]["checkpoint_path"]

    q1 = write_raw_events(events, output, checkpoint)
    q2 = write_windowed_metrics(metrics, output, checkpoint)

    print("Streaming queries started. Awaiting termination…")
    spark.streams.awaitAnyTermination()


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/local.yaml")
    args = parser.parse_args(argv or sys.argv[1:])

    with open(args.config) as f:
        cfg = yaml.safe_load(f)

    run(cfg)


if __name__ == "__main__":
    main()
