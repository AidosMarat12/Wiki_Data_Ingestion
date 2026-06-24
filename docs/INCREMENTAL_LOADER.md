# Incremental Loader

This loader automates the Kafka-to-Iceberg incremental insert so you do not need to run the SQL manually every time.

## File

- [trino_incremental_loader.py](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/src/sinks/trino_incremental_loader.py)

## What it does

- connects to Trino
- checks the current row count in `iceberg.wikimedia.recentchange_cleaned`
- runs the incremental load query
- checks the row count again
- logs how many new rows were added
- repeats on a configurable interval

## Install the client dependency

```bash
source .venv/bin/activate
pip install trino
```

## Run it

```bash
python3 src/sinks/trino_incremental_loader.py
```

## Optional environment variables

```bash
export TRINO_HOST=localhost
export TRINO_PORT=8080
export TRINO_USER=loader
export TRINO_CATALOG=iceberg
export TRINO_SCHEMA=wikimedia
export LOAD_INTERVAL_SECONDS=60
export LOG_LEVEL=INFO
```

## Suggested validation

1. Run the Wikimedia producer for a minute.
2. Start the incremental loader.
3. Watch the row count grow in the logs.
4. Refresh the Superset dashboard and confirm the charts change.
