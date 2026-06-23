# Wiki_Data_Ingestion

This repository contains a step-by-step data engineering project that ingests live Wikimedia changes into Kafka, stores history in Iceberg, and queries data with Trino.

## Current status

Phase 2 has started:

- project purpose defined
- roadmap written
- initial repository structure created
- local infrastructure scaffolded for Kafka, Trino, MinIO, and Iceberg REST

## Roadmap

See [PROJECT_ROADMAP.md](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/PROJECT_ROADMAP.md) for the full project brief, architecture, and phased plan.

## Next step

Bring up the local platform with:

- Kafka
- Trino
- MinIO
- Iceberg configuration

When Docker is available, the intended startup command is:

```bash
docker compose up -d
```
