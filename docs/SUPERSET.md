# Apache Superset

This stack includes Apache Superset as a browser-based SQL and dashboard layer on top of Trino.

## Why we add it

- query Trino from a web UI
- save SQL queries
- build charts and dashboards
- demonstrate the project with a friendlier interface than the CLI

## What changed

- a custom Superset image installs the `trino` Python driver
- `superset-init` bootstraps the metadata database and admin user
- `superset` serves the web UI on port `8088`

## Start it

```bash
docker compose -f docker-compose.yml -f docker-compose.superset.yml up -d --build superset-init superset
```

Then open:

- [http://localhost:8088](http://localhost:8088)

Default local credentials:

- username: `admin`
- password: `admin`

## Connect Superset to Trino

Use one of these SQLAlchemy URLs:

- `trino://trino@trino:8080/kafka`
- `trino://trino@trino:8080/iceberg`

Suggested display names:

- `Trino Kafka`
- `Trino Iceberg`
