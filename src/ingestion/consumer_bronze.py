import io
import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
import polars as pl
from confluent_kafka import Consumer

# Standard timestamped logging so you can trace every step in the terminal
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# Redpanda (Kafka) connection details
BROKER_URL = os.getenv("KAFKA_BROKER", "localhost:19092")
RAW_TOPIC = "raw_air_quality_telemetry"
GROUP_ID = "bronze-lakehouse-sink"

# Local MinIO S3 connection details
S3_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "hrishikesh_admin")
S3_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "PassRishi123")
BUCKET_NAME = "bronze"
LAKEHOUSE_BUCKETS = ["bronze", "silver", "gold", "quarantine"]

def build_s3_client():
    # Create an S3 client pointed at local MinIO instead of AWS cloud
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )

def ensure_buckets_exist(s3):
    # Check each Medallion bucket; if MinIO is fresh, create it automatically
    for bucket in LAKEHOUSE_BUCKETS:
        try:
            s3.head_bucket(Bucket=bucket)
        except ClientError:
            s3.create_bucket(Bucket=bucket)
            log.info("Created missing MinIO bucket: %s", bucket)

def flush_batch_to_s3(records: list[dict]) -> str:
    # Build a date-partitioned S3 path (e.g. air_quality/ingestion_date=2026-12-29/batch_....parquet)
    now = datetime.now(timezone.utc)
    partition_date = now.strftime("%Y-%m-%d")
    file_ts = now.strftime("%Y%m%dT%H%M%SZ")
    object_key = f"air_quality/ingestion_date={partition_date}/batch_{file_ts}.parquet"

    # Pack all JSON records into one compressed Parquet file in RAM (avoids slow small files)
    buf = io.BytesIO()
    pl.DataFrame(records).write_parquet(buf)
    buf.seek(0)

    s3 = build_s3_client()
    ensure_buckets_exist(s3)
    s3.put_object(Bucket=BUCKET_NAME, Key=object_key, Body=buf.getvalue())
    return object_key

def main(max_batch: int = 100, poll_timeout: float = 4.0):
    # Disable auto-commit so Kafka only marks messages as read AFTER S3 upload succeeds
    consumer = Consumer(
        {
            "bootstrap.servers": BROKER_URL,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([RAW_TOPIC])

    batch = []
    try:
        # Read available messages from Redpanda until batch limit is reached or queue is empty
        while len(batch) < max_batch:
            msg = consumer.poll(timeout=poll_timeout)
            if msg is None:
                break
            if msg.error():
                log.error("Kafka consumer error: %s", msg.error())
                continue

            batch.append(json.loads(msg.value().decode("utf-8")))

        if not batch:
            log.info("No unread telemetry messages in %s", RAW_TOPIC)
            return

        # Write Parquet file to MinIO, then confirm offsets back to Redpanda
        saved_key = flush_batch_to_s3(batch)
        consumer.commit()
        log.info("Archived %d records to s3://%s/%s", len(batch), BUCKET_NAME, saved_key)
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
