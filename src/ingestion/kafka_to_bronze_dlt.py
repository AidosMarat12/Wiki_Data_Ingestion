#!/usr/bin/env python3


from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import dlt
from dlt.common.configuration.specs.aws_credentials import AwsCredentials
from dlt.destinations.impl.filesystem.factory import filesystem
from kafka import KafkaConsumer, TopicPartition


DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
DEFAULT_KAFKA_TOPIC = "wikimedia.recentchange.raw"
DEFAULT_KAFKA_GROUP_ID = "wiki-dlt-bronze"
DEFAULT_KAFKA_AUTO_OFFSET_RESET = "earliest"
DEFAULT_KAFKA_POLL_TIMEOUT_MS = 1000
DEFAULT_KAFKA_MAX_RECORDS_PER_POLL = 250
DEFAULT_MAX_MESSAGES_PER_RUN = 1000
DEFAULT_IDLE_TIMEOUT_SECONDS = 5

DEFAULT_PIPELINE_NAME = "wiki_kafka_bronze"
DEFAULT_DATASET_NAME = "bronze"
DEFAULT_TABLE_NAME = "wiki_recentchange_raw"

DEFAULT_WAREHOUSE_BUCKET_URL = "s3://warehouse"
DEFAULT_ICEBERG_REST_URI = "http://localhost:8182"
DEFAULT_ICEBERG_WAREHOUSE = "s3://warehouse"

DEFAULT_AWS_REGION = "us-east-1"
DEFAULT_S3_ENDPOINT_URL = "http://localhost:9000"
DEFAULT_AWS_ACCESS_KEY_ID = "minioadmin"
DEFAULT_AWS_SECRET_ACCESS_KEY = "minioadmin123"


@dataclass
class Settings:
    kafka_bootstrap_servers: str = DEFAULT_KAFKA_BOOTSTRAP_SERVERS
    kafka_topic: str = DEFAULT_KAFKA_TOPIC
    kafka_group_id: str = DEFAULT_KAFKA_GROUP_ID
    kafka_auto_offset_reset: str = DEFAULT_KAFKA_AUTO_OFFSET_RESET
    kafka_poll_timeout_ms: int = DEFAULT_KAFKA_POLL_TIMEOUT_MS
    kafka_max_records_per_poll: int = DEFAULT_KAFKA_MAX_RECORDS_PER_POLL
    max_messages_per_run: int = DEFAULT_MAX_MESSAGES_PER_RUN
    idle_timeout_seconds: int = DEFAULT_IDLE_TIMEOUT_SECONDS

    pipeline_name: str = DEFAULT_PIPELINE_NAME
    dataset_name: str = DEFAULT_DATASET_NAME
    table_name: str = DEFAULT_TABLE_NAME

    warehouse_bucket_url: str = DEFAULT_WAREHOUSE_BUCKET_URL
    iceberg_rest_uri: str = DEFAULT_ICEBERG_REST_URI
    iceberg_warehouse: str = DEFAULT_ICEBERG_WAREHOUSE

    aws_region: str = DEFAULT_AWS_REGION
    s3_endpoint_url: str = DEFAULT_S3_ENDPOINT_URL
    aws_access_key_id: str = DEFAULT_AWS_ACCESS_KEY_ID
    aws_secret_access_key: str = DEFAULT_AWS_SECRET_ACCESS_KEY

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_KAFKA_BOOTSTRAP_SERVERS
            ),
            kafka_topic=os.getenv("KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC),
            kafka_group_id=os.getenv("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID),
            kafka_auto_offset_reset=os.getenv(
                "KAFKA_AUTO_OFFSET_RESET", DEFAULT_KAFKA_AUTO_OFFSET_RESET
            ),
            kafka_poll_timeout_ms=int(
                os.getenv("KAFKA_POLL_TIMEOUT_MS", DEFAULT_KAFKA_POLL_TIMEOUT_MS)
            ),
            kafka_max_records_per_poll=int(
                os.getenv(
                    "KAFKA_MAX_RECORDS_PER_POLL",
                    DEFAULT_KAFKA_MAX_RECORDS_PER_POLL,
                )
            ),
            max_messages_per_run=int(
                os.getenv("MAX_MESSAGES_PER_RUN", DEFAULT_MAX_MESSAGES_PER_RUN)
            ),
            idle_timeout_seconds=int(
                os.getenv("IDLE_TIMEOUT_SECONDS", DEFAULT_IDLE_TIMEOUT_SECONDS)
            ),
            pipeline_name=os.getenv("DLT_PIPELINE_NAME", DEFAULT_PIPELINE_NAME),
            dataset_name=os.getenv("DLT_DATASET_NAME", DEFAULT_DATASET_NAME),
            table_name=os.getenv("DLT_TABLE_NAME", DEFAULT_TABLE_NAME),
            warehouse_bucket_url=os.getenv(
                "WAREHOUSE_BUCKET_URL", DEFAULT_WAREHOUSE_BUCKET_URL
            ),
            iceberg_rest_uri=os.getenv("ICEBERG_REST_URI", DEFAULT_ICEBERG_REST_URI),
            iceberg_warehouse=os.getenv(
                "ICEBERG_WAREHOUSE", DEFAULT_ICEBERG_WAREHOUSE
            ),
            aws_region=os.getenv("AWS_REGION", DEFAULT_AWS_REGION),
            s3_endpoint_url=os.getenv("S3_ENDPOINT_URL", DEFAULT_S3_ENDPOINT_URL),
            aws_access_key_id=os.getenv(
                "AWS_ACCESS_KEY_ID", DEFAULT_AWS_ACCESS_KEY_ID
            ),
            aws_secret_access_key=os.getenv(
                "AWS_SECRET_ACCESS_KEY", DEFAULT_AWS_SECRET_ACCESS_KEY
            ),
        )


def configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )


def build_destination(settings: Settings) -> Any:
    credentials = AwsCredentials(
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        region_name=settings.aws_region,
        endpoint_url=settings.s3_endpoint_url,
        s3_url_style="path",
    )

    return filesystem(
        bucket_url=settings.warehouse_bucket_url,
        credentials=credentials,
        iceberg_catalog_name="wiki_rest",
        iceberg_catalog_type="rest",
        iceberg_catalog_config={
            "type": "rest",
            "uri": settings.iceberg_rest_uri,
            "warehouse": settings.iceberg_warehouse,
            "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
            "s3.endpoint": settings.s3_endpoint_url,
            "s3.path-style-access": "true",
            "s3.access-key-id": settings.aws_access_key_id,
            "s3.secret-access-key": settings.aws_secret_access_key,
            "s3.region": settings.aws_region,
        },
    )


def build_consumer(settings: Settings) -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset=settings.kafka_auto_offset_reset,
        value_deserializer=lambda value: value.decode("utf-8"),
        consumer_timeout_ms=0,
    )


def wait_for_assignment(consumer: KafkaConsumer, settings: Settings) -> None:
    deadline = time.monotonic() + settings.idle_timeout_seconds
    while not consumer.assignment() and time.monotonic() < deadline:
        consumer.poll(timeout_ms=250)
    if not consumer.assignment():
        raise RuntimeError("Kafka consumer did not receive partition assignment in time.")


def seek_to_checkpoint(consumer: KafkaConsumer, partition_offsets: dict[str, int]) -> None:
    for tp in consumer.assignment():
        last_offset = partition_offsets.get(str(tp.partition))
        if last_offset is None:
            continue
        consumer.seek(TopicPartition(tp.topic, tp.partition), int(last_offset) + 1)
        logging.info(
            "Resuming topic %s partition %s from offset %s",
            tp.topic,
            tp.partition,
            int(last_offset) + 1,
        )


def _parse_json_timestamp(seconds: Any) -> datetime | None:
    if seconds is None:
        return None
    try:
        return datetime.fromtimestamp(int(seconds), tz=UTC)
    except (TypeError, ValueError, OSError):
        return None


def _parse_kafka_timestamp(timestamp_ms: Any) -> datetime | None:
    if timestamp_ms is None or int(timestamp_ms) < 0:
        return None
    return datetime.fromtimestamp(int(timestamp_ms) / 1000, tz=UTC)


def _row_from_message(
    message: Any, payload: dict[str, Any], load_id: str, ingested_at: datetime
) -> dict[str, Any]:
    source_event_timestamp = _parse_json_timestamp(payload.get("timestamp"))
    kafka_timestamp = _parse_kafka_timestamp(message.timestamp)

    return {
        "load_id": load_id,
        "ingested_at": ingested_at,
        "ingested_date": ingested_at.date(),
        "kafka_partition": message.partition,
        "kafka_offset": message.offset,
        "kafka_timestamp": kafka_timestamp,
        "stream_event_type": "message",
        "event_id": payload.get("id"),
        "change_type": payload.get("type"),
        "wiki": payload.get("wiki"),
        "page_title": payload.get("title"),
        "user_name": payload.get("user"),
        "comment_text": payload.get("comment"),
        "is_bot": payload.get("bot"),
        "server_name": payload.get("server_name"),
        "server_url": payload.get("server_url"),
        "source_event_timestamp": source_event_timestamp,
        "source_event_date": (
            source_event_timestamp.date() if source_event_timestamp else None
        ),
        "raw_payload_json": json.dumps(payload, separators=(",", ":"), ensure_ascii=False),
    }


@dlt.resource(
    name=DEFAULT_TABLE_NAME,
    table_name=DEFAULT_TABLE_NAME,
    write_disposition="append",
    table_format="iceberg",
    file_format="parquet",
)
def kafka_recentchange_raw(settings: Settings) -> Any:
    state = dlt.current.resource_state()
    partition_offsets = state.setdefault("partition_offsets", {})

    consumer = build_consumer(settings)
    load_id = f"{datetime.now(tz=UTC).strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    emitted = 0
    malformed = 0
    idle_started_at: float | None = None

    try:
        consumer.subscribe([settings.kafka_topic])
        wait_for_assignment(consumer, settings)
        seek_to_checkpoint(consumer, partition_offsets)

        while emitted < settings.max_messages_per_run:
            batch = consumer.poll(
                timeout_ms=settings.kafka_poll_timeout_ms,
                max_records=settings.kafka_max_records_per_poll,
            )

            if not batch:
                if idle_started_at is None:
                    idle_started_at = time.monotonic()
                elif time.monotonic() - idle_started_at >= settings.idle_timeout_seconds:
                    break
                continue

            idle_started_at = None

            for tp, messages in batch.items():
                for message in messages:
                    try:
                        payload = json.loads(message.value)
                    except json.JSONDecodeError:
                        malformed += 1
                        logging.warning(
                            "Skipping malformed Kafka payload at partition=%s offset=%s",
                            message.partition,
                            message.offset,
                        )
                        partition_offsets[str(tp.partition)] = message.offset
                        continue

                    row = _row_from_message(
                        message=message,
                        payload=payload,
                        load_id=load_id,
                        ingested_at=datetime.now(tz=UTC),
                    )
                    yield row

                    # Update checkpoint after yielding to preserve at-least-once behavior.
                    partition_offsets[str(tp.partition)] = message.offset
                    emitted += 1

                    if emitted >= settings.max_messages_per_run:
                        break
                if emitted >= settings.max_messages_per_run:
                    break
    finally:
        consumer.close()

    state["last_load_id"] = load_id
    state["last_run_emitted"] = emitted
    state["last_run_malformed"] = malformed
    state["last_run_completed_at"] = datetime.now(tz=UTC).isoformat()


def run_pipeline(settings: Settings) -> Any:
    pipeline = dlt.pipeline(
        pipeline_name=settings.pipeline_name,
        destination=build_destination(settings),
        dataset_name=settings.dataset_name,
        progress="log",
    )
    return pipeline.run(kafka_recentchange_raw(settings))


def main() -> int:
    configure_logging()
    settings = Settings.from_env()
    logging.info(
        "Starting dlt bronze loader for topic %s into dataset %s.%s",
        settings.kafka_topic,
        settings.dataset_name,
        settings.table_name,
    )
    load_info = run_pipeline(settings)
    logging.info("dlt load completed: %s", load_info)
    return 0


if __name__ == "__main__":
    sys.exit(main())
