"""Unit tests for streaming_job parse/transform logic."""
from __future__ import annotations
import json, pytest
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from consumer.streaming_job import parse_events, EVENT_SCHEMA
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, LongType


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("test-streaming").getOrCreate()


def make_kafka_df(spark, events: list[dict]):
    """Simulate a Kafka DataFrame with value, offset, partition, timestamp columns."""
    schema = StructType([
        StructField("value",     StringType(), True),
        StructField("offset",    LongType(),   True),
        StructField("partition", LongType(),   True),
        StructField("timestamp", StringType(), True),
    ])
    rows = [(json.dumps(e), i, 0, datetime.now(timezone.utc).isoformat()) for i, e in enumerate(events)]
    return spark.createDataFrame(rows, schema=schema).withColumn("timestamp", F.to_timestamp("timestamp"))


def test_parse_events_extracts_fields(spark):
    events = [{"event_id":"e1","session_id":"s1","user_id":"u1","event_type":"page_view",
               "page":"/home","timestamp":"2024-01-01T10:00:00+00:00",
               "user_agent":"Mozilla","ip_address":"1.2.3.4","properties":{}}]
    df = make_kafka_df(spark, events)
    result = parse_events(df).collect()
    assert result[0]["event_id"] == "e1"
    assert result[0]["event_type"] == "page_view"


def test_parse_events_extracts_price(spark):
    events = [{"event_id":"e2","session_id":"s2","user_id":"u2","event_type":"purchase",
               "page":"/checkout","timestamp":"2024-01-01T10:00:00+00:00",
               "user_agent":None,"ip_address":None,
               "properties":{"product_id":"prod-001","quantity":"2","price":"49.99"}}]
    df = make_kafka_df(spark, events)
    result = parse_events(df).collect()
    assert result[0]["product_id"] == "prod-001"
    assert result[0]["price"] == pytest.approx(49.99)
