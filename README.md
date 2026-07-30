# Real-Time Clickstream Pipeline — Kafka · Spark Structured Streaming · Delta Lake

End-to-end real-time data pipeline that ingests user clickstream events at high throughput, processes them with Spark Structured Streaming, and materialises results to Delta Lake on S3.

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![Kafka](https://img.shields.io/badge/Kafka-3.7-black?logo=apache-kafka)
![Spark](https://img.shields.io/badge/Spark_Streaming-3.5-orange?logo=apache-spark)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.1-blue)

## Architecture

```
[User Traffic]
     │
     ▼
[Clickstream Producer]  ──Avro──▶  [Kafka Topic: clickstream-events]
                                         │
                         ┌───────────────┘
                         ▼
               [Spark Structured Streaming]
                  │ parse & enrich
                  │ watermark (5 min late data)
                  ├──▶ Delta Lake: raw_events       (30-sec micro-batch)
                  └──▶ Delta Lake: windowed_metrics (1-min tumbling window)
                                │
                         [Athena / Redshift Spectrum / BI tools]
```

## Components

- **Producer** (`producer/clickstream_producer.py`): Simulates 100–10k events/sec with weighted realistic distribution across event types. Serializes with Avro + Schema Registry.
- **Consumer** (`consumer/streaming_job.py`): Spark Structured Streaming job with watermarking for late-data handling, windowed aggregations, and Delta Lake output.
- **Schemas** (`schemas/clickstream_event.avsc`): Avro schema registered with Confluent Schema Registry.

## Quick Start (Local)

```bash
# 1. Start Kafka + Schema Registry + Kafka UI
cd docker && docker compose up -d

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run the producer (100 events/sec)
python -m producer.clickstream_producer --config config/local.yaml --rate 100

# 4. Run the Spark consumer (in another terminal)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 \
  consumer/streaming_job.py --config config/local.yaml

# 5. Browse Kafka UI at http://localhost:8080
```

## Key Features

- **High throughput**: Kafka with Snappy compression; Spark processes 50k events/trigger
- **Late data handling**: 5-minute watermark on event timestamp
- **Exactly-once semantics**: Delta Lake ACID transactions + Spark checkpointing
- **Schema evolution**: Avro schema registry enforces backward compatibility
- **Backpressure**: `maxOffsetsPerTrigger` prevents consumer lag runaway

## License
MIT
