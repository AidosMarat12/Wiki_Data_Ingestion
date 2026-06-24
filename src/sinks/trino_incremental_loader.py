#!/usr/bin/env python3
"""Run the incremental Kafka -> Iceberg load on a schedule."""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from dataclasses import dataclass

import trino


INCREMENTAL_LOAD_SQL = """
INSERT INTO iceberg.wikimedia.recentchange_cleaned (
    event_id,
    change_type,
    wiki,
    page_title,
    user_name,
    comment_text,
    is_bot,
    server_name,
    server_url,
    event_time,
    event_date,
    kafka_message_time,
    kafka_partition_id,
    kafka_partition_offset
)
SELECT
    src.event_id,
    src.change_type,
    src.wiki,
    src.page_title,
    src.user_name,
    src.comment_text,
    src.is_bot,
    src.server_name,
    src.server_url,
    src.event_time,
    src.event_date,
    src.kafka_message_time,
    src.kafka_partition_id,
    src.kafka_partition_offset
FROM (
    SELECT
        CAST(id AS BIGINT) AS event_id,
        CAST(type AS VARCHAR) AS change_type,
        CAST(wiki AS VARCHAR) AS wiki,
        CAST(title AS VARCHAR) AS page_title,
        CAST(user_name AS VARCHAR) AS user_name,
        CAST(comment AS VARCHAR) AS comment_text,
        CAST(bot AS BOOLEAN) AS is_bot,
        CAST(server_name AS VARCHAR) AS server_name,
        CAST(server_url AS VARCHAR) AS server_url,
        CAST(from_unixtime(timestamp) AS TIMESTAMP(3)) AS event_time,
        CAST(CAST(from_unixtime(timestamp) AS TIMESTAMP(3)) AS DATE) AS event_date,
        CAST(_timestamp AS TIMESTAMP(3)) AS kafka_message_time,
        CAST(_partition_id AS BIGINT) AS kafka_partition_id,
        CAST(_partition_offset AS BIGINT) AS kafka_partition_offset
    FROM kafka.wikimedia.recentchange_raw
) src
LEFT JOIN iceberg.wikimedia.recentchange_cleaned tgt
    ON src.event_id = tgt.event_id
WHERE tgt.event_id IS NULL
"""

COUNT_SQL = "SELECT count(*) FROM iceberg.wikimedia.recentchange_cleaned"

shutdown_requested = False


@dataclass
class Settings:
    host: str = "localhost"
    port: int = 8080
    user: str = "loader"
    catalog: str = "iceberg"
    schema: str = "wikimedia"
    interval_seconds: int = 60

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            host=os.getenv("TRINO_HOST", "localhost"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "loader"),
            catalog=os.getenv("TRINO_CATALOG", "iceberg"),
            schema=os.getenv("TRINO_SCHEMA", "wikimedia"),
            interval_seconds=int(os.getenv("LOAD_INTERVAL_SECONDS", "60")),
        )


def configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )


def handle_shutdown(signum: int, _frame: object) -> None:
    del _frame
    global shutdown_requested
    shutdown_requested = True
    logging.info("Received signal %s, stopping incremental loader.", signum)


def connect(settings: Settings) -> trino.dbapi.Connection:
    return trino.dbapi.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        catalog=settings.catalog,
        schema=settings.schema,
    )


def fetch_count(cursor: trino.dbapi.Cursor) -> int:
    cursor.execute(COUNT_SQL)
    row = cursor.fetchone()
    return int(row[0]) if row else 0


def run_once(settings: Settings) -> None:
    conn = connect(settings)
    try:
        cursor = conn.cursor()
        before_count = fetch_count(cursor)
        logging.info("Row count before load: %s", before_count)

        cursor.execute(INCREMENTAL_LOAD_SQL)
        while cursor.poll() is not None:
            pass

        after_count = fetch_count(cursor)
        inserted = after_count - before_count
        logging.info(
            "Incremental load finished. Row count after load: %s. New rows: %s",
            after_count,
            inserted,
        )
    finally:
        conn.close()


def main() -> int:
    configure_logging()
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    settings = Settings.from_env()
    logging.info(
        "Starting incremental loader for Trino at %s:%s every %s seconds",
        settings.host,
        settings.port,
        settings.interval_seconds,
    )

    while not shutdown_requested:
        try:
            run_once(settings)
        except Exception as exc:  # pragma: no cover
            logging.exception("Incremental load failed: %s", exc)

        if shutdown_requested:
            break

        time.sleep(settings.interval_seconds)

    logging.info("Incremental loader stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
