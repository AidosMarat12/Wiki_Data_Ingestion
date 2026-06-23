# Next Steps

The first end-to-end durable pipeline is now working:

- Wikimedia EventStreams
- Kafka raw topic
- Trino live queries
- Iceberg historical table

## New SQL assets

- [load_recentchange_incremental.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/load_recentchange_incremental.sql)
- [analytics_views.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/analytics_views.sql)

## Why these help

`load_recentchange_incremental.sql`

- loads new Kafka-visible events into Iceberg
- skips rows already present in `recentchange_cleaned`
- is safer than the first full insert for repeated runs

`analytics_views.sql`

- creates a reusable view for dashboards
- adds a first derived field to identify likely anonymous IPv4 editors

## Suggested order

1. Run the incremental load after producing more Kafka events.
2. Create the analytics view.
3. Connect Superset to the `iceberg` catalog.
4. Build the first charts from `iceberg.wikimedia.v_recentchange_enriched`.
