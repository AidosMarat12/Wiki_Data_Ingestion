#!/usr/bin/env python3
"""Stream Wikimedia recent changes into Kafka."""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Generator, Iterable

import requests
from kafka import KafkaProducer
from requests import Response


DEFAULT_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
DEFAULT_TOPIC = "wikimedia.recentchange.raw"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9094"
DEFAULT_CLIENT_ID = "wikimedia-recentchange-producer"
DEFAULT_REQUEST_TIMEOUT = 30
DEFAULT_RETRY_DELAY = 5


class ShutdownRequested(Exception):
    """Raised when the process receives a shutdown signal."""


@dataclass
class Settings:
    stream_url: str = DEFAULT_STREAM_URL
    topic: str = DEFAULT_TOPIC
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS
    client_id: str = DEFAULT_CLIENT_ID
    request_timeout: int = DEFAULT_REQUEST_TIMEOUT
    retry_delay: int = DEFAULT_RETRY_DELAY

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            stream_url=os.getenv("WIKIMEDIA_STREAM_URL", DEFAULT_STREAM_URL),
            topic=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC),
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
            ),
            client_id=os.getenv("KAFKA_CLIENT_ID", DEFAULT_CLIENT_ID),
            request_timeout=int(
                os.getenv("STREAM_REQUEST_TIMEOUT_SECONDS", DEFAULT_REQUEST_TIMEOUT)
            ),
            retry_delay=int(os.getenv("STREAM_RETRY_DELAY_SECONDS", DEFAULT_RETRY_DELAY)),
        )


shutdown_requested = False


def configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )


def handle_shutdown(signum: int, _frame: object) -> None:
    del _frame
    global shutdown_requested
    shutdown_requested = True
    logging.info("Received signal %s, shutting down.", signum)


def build_producer(settings: Settings) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.bootstrap_servers.split(","),
        client_id=settings.client_id,
        acks="all",
        retries=5,
        linger_ms=100,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8") if value else None,
    )


def open_stream(settings: Settings) -> Response:
    headers = {
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
        "User-Agent": "Wiki_Data_Ingestion/0.1",
    }
    response = requests.get(
        settings.stream_url,
        headers=headers,
        stream=True,
        timeout=settings.request_timeout,
    )
    response.raise_for_status()
    return response


def iter_sse_events(response: Response) -> Generator[dict, None, None]:
    event_type = "message"
    data_lines: list[str] = []

    for raw_line in response.iter_lines(decode_unicode=True):
        if shutdown_requested:
            raise ShutdownRequested

        if raw_line is None:
            continue

        line = raw_line.strip()
        if not line:
            if data_lines:
                yield {"event": event_type, "data": "\n".join(data_lines)}
            event_type = "message"
            data_lines = []
            continue

        if line.startswith(":"):
            continue

        field, _, value = line.partition(":")
        value = value.lstrip()
        if field == "event":
            event_type = value or "message"
        elif field == "data":
            data_lines.append(value)

    if data_lines:
        yield {"event": event_type, "data": "\n".join(data_lines)}


def filter_recent_change_events(events: Iterable[dict]) -> Generator[dict, None, None]:
    for event in events:
        if event.get("event") != "message":
            continue

        raw_data = event.get("data")
        if not raw_data:
            continue

        try:
            payload = json.loads(raw_data)
        except json.JSONDecodeError:
            logging.warning("Skipping malformed JSON payload: %s", raw_data[:200])
            continue

        if payload.get("meta", {}).get("domain") == "canary":
            continue

        yield payload


def publish_stream(settings: Settings) -> None:
    producer = build_producer(settings)
    produced = 0

    try:
        while not shutdown_requested:
            try:
                logging.info("Connecting to Wikimedia stream: %s", settings.stream_url)
                with open_stream(settings) as response:
                    logging.info("Connected to Wikimedia stream.")
                    events = iter_sse_events(response)
                    for payload in filter_recent_change_events(events):
                        key = str(payload.get("id", ""))
                        producer.send(settings.topic, key=key, value=payload)
                        produced += 1

                        if produced % 100 == 0:
                            producer.flush()
                            logging.info(
                                "Published %s events to Kafka topic %s",
                                produced,
                                settings.topic,
                            )
            except ShutdownRequested:
                break
            except requests.RequestException as exc:
                logging.warning("Stream connection error: %s", exc)
            except Exception as exc:  # pragma: no cover
                logging.exception("Unexpected ingestion error: %s", exc)

            if not shutdown_requested:
                logging.info(
                    "Retrying stream connection in %s seconds...",
                    settings.retry_delay,
                )
                time.sleep(settings.retry_delay)
    finally:
        logging.info("Flushing Kafka producer before exit.")
        producer.flush()
        producer.close()


def main() -> int:
    configure_logging()
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    settings = Settings.from_env()
    logging.info(
        "Starting Wikimedia ingestion with Kafka bootstrap servers: %s",
        settings.bootstrap_servers,
    )
    publish_stream(settings)
    logging.info("Wikimedia ingestion stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
