# Iceberg Load

Now that live events are flowing into Kafka and Trino can query them, the next step is to persist them in Iceberg for durable analytics.

## Why this step matters

Kafka is great for:

- live ingestion
- replay within retention
- decoupling producers and consumers

Iceberg is better for:

- durable historical analytics
- partitioned storage
- time travel and metadata tracking
- stable SQL tables for downstream analysis

## Files

- [iceberg_setup.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/iceberg_setup.sql)
- [load_recentchange_into_iceberg.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/load_recentchange_into_iceberg.sql)
- [verification_queries.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/verification_queries.sql)

## First run in Trino

Run these in order:

```sql
-- 1. Create schema and empty table
\i /Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/iceberg_setup.sql

-- 2. Load current Kafka-visible rows into Iceberg
\i /Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/load_recentchange_into_iceberg.sql

-- 3. Validate the result
\i /Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/verification_queries.sql
```

If your Trino client does not support `\i`, paste the SQL statements manually.

## Important limitation for now

The first load script is intentionally simple and can duplicate rows if you run it multiple times against the same Kafka-visible data.

That is acceptable for this phase because the goal is to prove:

- Kafka can be queried from Trino
- the result can be written into Iceberg
- Iceberg tables can be queried as durable history

In the next phase we can improve this with incremental loading and deduplication.
