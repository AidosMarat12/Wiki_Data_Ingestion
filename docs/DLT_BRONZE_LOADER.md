# dlt Bronze Loader

This loader introduces the long-term ingestion pattern:

- Kafka remains the raw event buffer
- `dlt` loads Kafka events into Iceberg bronze
- dbt will later transform bronze into silver and gold

## Script

- [kafka_to_bronze_dlt.py](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/src/ingestion/kafka_to_bronze_dlt.py)

## What it does

The loader:

- reads from Kafka topic `wikimedia.recentchange.raw`
- appends rows into `iceberg.bronze.wiki_recentchange_raw`
- stores Kafka offsets in `dlt.current.resource_state()`

That gives the pipeline append-only bronze loading with offset checkpointing.

## Important ownership rule

For this workflow, `dlt` should own the `bronze.wiki_recentchange_raw` table registration.

- Create the `bronze` schema manually if needed
- Do not precreate the `wiki_recentchange_raw` Iceberg table in Trino with a custom location

If the table was precreated manually, `dlt` may create a separate Iceberg lineage under:

- `s3://warehouse/bronze/wiki_recentchange_raw`

while Trino still points at the manually created table location. In that case, drop the empty manual table and register the `dlt`-owned location instead.

## Checkpoint semantics

The checkpoint key is:

- Kafka `partition`
- Kafka `offset`

The loader keeps a per-partition offset map in dlt resource state.

Current behavior is intentionally **at-least-once**:

- a row is yielded to dlt
- then the in-memory checkpoint is advanced
- the checkpoint is persisted when the dlt pipeline run completes successfully

If a run fails after yielding some rows but before the state is persisted, a small replay is possible on the next run. That is acceptable for bronze.

## Environment variables

### Kafka

- `KAFKA_BOOTSTRAP_SERVERS`
  Default: `localhost:9094`
- `KAFKA_TOPIC`
  Default: `wikimedia.recentchange.raw`
- `KAFKA_GROUP_ID`
  Default: `wiki-dlt-bronze`
- `KAFKA_AUTO_OFFSET_RESET`
  Default: `earliest`
- `KAFKA_POLL_TIMEOUT_MS`
  Default: `1000`
- `KAFKA_MAX_RECORDS_PER_POLL`
  Default: `250`
- `MAX_MESSAGES_PER_RUN`
  Default: `1000`
- `IDLE_TIMEOUT_SECONDS`
  Default: `5`

### dlt / Iceberg

- `DLT_PIPELINE_NAME`
  Default: `wiki_kafka_bronze`
- `DLT_DATASET_NAME`
  Default: `bronze`
- `DLT_TABLE_NAME`
  Default: `wiki_recentchange_raw`
- `WAREHOUSE_BUCKET_URL`
  Default: `s3://warehouse`
- `ICEBERG_REST_URI`
  Default: `http://localhost:8182`
- `ICEBERG_WAREHOUSE`
  Default: `s3://warehouse`

### MinIO / S3

- `AWS_ACCESS_KEY_ID`
  Default: `minioadmin`
- `AWS_SECRET_ACCESS_KEY`
  Default: `minioadmin123`
- `AWS_REGION`
  Default: `us-east-1`
- `S3_ENDPOINT_URL`
  Default: `http://localhost:9000`

## Run

```bash
source .venv/bin/activate
python src/ingestion/kafka_to_bronze_dlt.py
```

## Expected result

After a successful run, validate in Trino:

```sql
SELECT count(*) FROM iceberg.bronze.wiki_recentchange_raw;
```

You should also be able to inspect the loader state by running the pipeline again and observing that it resumes from later Kafka offsets instead of replaying from the beginning.

## If you already created the bronze table manually

If `dlt` loaded data but Trino still shows `0` rows, you likely have two table lineages:

- manual Trino table location
- `dlt`-owned Iceberg location

The safe fix for a new bronze table is:

```sql
DROP TABLE iceberg.bronze.wiki_recentchange_raw;
```

```sql
CALL iceberg.system.register_table(
  schema_name => 'bronze',
  table_name => 'wiki_recentchange_raw',
  table_location => 's3://warehouse/bronze/wiki_recentchange_raw',
  metadata_file_name => '00002-758cea81-fd1e-4a2d-b52c-3e7d4ddd0417.metadata.json'
);
```

Then validate again:

```sql
SELECT count(*) FROM iceberg.bronze.wiki_recentchange_raw;
```
