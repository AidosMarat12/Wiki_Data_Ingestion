# Live Ingestion

This step captures live Wikimedia recent-change events and publishes them into Kafka.

## Source

- Stream endpoint: `https://stream.wikimedia.org/v2/stream/recentchange`
- Transport format: Server-Sent Events (SSE)
- Event payloads: JSON messages

## Current ingestion worker

File:

- [wikimedia_to_kafka.py](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/src/ingestion/wikimedia_to_kafka.py)

What it does:

- opens the Wikimedia SSE stream
- parses SSE messages
- filters control/canary messages
- publishes JSON payloads into Kafka topic `wikimedia.recentchange.raw`
- retries on disconnect

## Local run

Install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run the producer:

```bash
python3 src/ingestion/wikimedia_to_kafka.py
```

## Optional environment variables

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9094
export KAFKA_TOPIC=wikimedia.recentchange.raw
export WIKIMEDIA_STREAM_URL=https://stream.wikimedia.org/v2/stream/recentchange
export LOG_LEVEL=INFO
```
