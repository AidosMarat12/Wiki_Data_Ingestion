# First Dashboard

Now that Superset can connect to Trino, build the first dashboard from the Iceberg view:

- database: `Trino Iceberg`
- schema: `wikimedia`
- dataset: `v_recentchange_enriched`

## Step 1: create the view if needed

Run in Trino:

```sql
CREATE OR REPLACE VIEW iceberg.wikimedia.v_recentchange_enriched AS
SELECT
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
    kafka_partition_offset,
    CASE
        WHEN regexp_like(user_name, '^\\d+\\.\\d+\\.\\d+\\.\\d+$') THEN true
        ELSE false
    END AS is_ipv4_anonymous_user
FROM iceberg.wikimedia.recentchange_cleaned;
```

## Step 2: register the dataset in Superset

1. Open `Data` -> `Datasets`
2. Click `+ Dataset`
3. Database: `Trino Iceberg`
4. Schema: `wikimedia`
5. Table: `v_recentchange_enriched`

## Step 3: build these charts

### Chart 1: Top Wikis

- Chart type: `Bar Chart`
- Dimension: `wiki`
- Metric: `COUNT(*)`
- Sort by metric descending
- Row limit: `20`

### Chart 2: Bot vs Non-Bot

- Chart type: `Donut Chart`
- Dimension: `is_bot`
- Metric: `COUNT(*)`

### Chart 3: Edit Activity by Minute

- Chart type: `Time-series Bar Chart`
- Time column: `event_time`
- Time grain: `minute`
- Metric: `COUNT(*)`

### Chart 4: Anonymous IPv4 Editor Share

- Chart type: `Pie` or `Donut Chart`
- Dimension: `is_ipv4_anonymous_user`
- Metric: `COUNT(*)`

### Chart 5: Top Edited Pages

- Chart type: `Table`
- Group by: `wiki`, `page_title`
- Metric: `COUNT(*)`
- Row limit: `20`

## Step 4: create the dashboard

Suggested dashboard name:

`Wikimedia Live Change Overview`

Suggested layout:

- top row: `Top Wikis`, `Bot vs Non-Bot`, `Anonymous IPv4 Editor Share`
- second row: `Edit Activity by Minute`
- third row: `Top Edited Pages`

## SQL reference

Use [analytics_metrics.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/analytics_metrics.sql) in SQL Lab if you want to validate the metrics before turning them into charts.
