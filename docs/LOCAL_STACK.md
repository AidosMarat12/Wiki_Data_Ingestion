# Local Stack

This repository uses a single-node local stack for early development:

- `Kafka` for streaming
- `MinIO` for S3-compatible object storage
- `Iceberg REST` as the catalog service
- `Trino` for interactive SQL

## Intended startup

```bash
docker compose up -d
```

## Exposed ports

- `8080` Trino
- `9000` MinIO API
- `9001` MinIO console
- `9094` Kafka external listener
- `8181` Iceberg REST

## Notes

- `kafka:9092` is used by containers inside Docker.
- `localhost:9094` is intended for local producers running on your machine.
- The Kafka topic mapping for Trino is already scaffolded for `wikimedia.recentchange.raw`.
- Historical writes into Iceberg will be added in the next implementation step.
