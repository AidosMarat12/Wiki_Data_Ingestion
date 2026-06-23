# Superset Dashboard Setup

This guide connects Superset to Trino and uses the Iceberg-backed Wikimedia view for the first charts.

## 1. Make sure the view exists

In Trino, run:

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
        WHEN user_name REGEXP '^\\d+\\.\\d+\\.\\d+\\.\\d+$' THEN true
        ELSE false
    END AS is_ipv4_anonymous_user
FROM iceberg.wikimedia.recentchange_cleaned;
```

## 2. Open Superset

Go to:

- [http://localhost:8088](http://localhost:8088)

Log in with:

- username: `admin`
- password: `admin`

## 3. Add the Trino database

In Superset:

1. Open `Settings` -> `Database Connections`
2. Click `+ Database`
3. Choose `Trino`
4. Use this SQLAlchemy URI:

```text
trino://trino@trino:8080/iceberg
```

Suggested display name:

```text
Trino Iceberg
```

Then click:

- `Test Connection`
- `Connect`

## 4. Register the dataset

In Superset:

1. Open `Data` -> `Datasets`
2. Click `+ Dataset`
3. Pick database `Trino Iceberg`
4. Schema: `wikimedia`
5. Table: `v_recentchange_enriched`
6. Click `Create Dataset and Create Chart`

## 5. First charts to build

### Top wikis

- Chart type: `Bar Chart`
- X-axis: `wiki`
- Metric: `COUNT(*)`
- Sort descending by metric
- Row limit: `20`

### Bot vs human edits

- Chart type: `Pie Chart` or `Donut Chart`
- Dimension: `is_bot`
- Metric: `COUNT(*)`

### Edit activity over time

- Chart type: `Time-series Bar Chart`
- Time column: `event_time`
- Time grain: `minute`
- Metric: `COUNT(*)`

### Anonymous IPv4 editor split

- Chart type: `Pie Chart`
- Dimension: `is_ipv4_anonymous_user`
- Metric: `COUNT(*)`

## 6. SQL Lab queries

If you want to test in SQL Lab first, use:

- [superset_queries.sql](/Users/aidosmarat/Documents/Wiki_Data_Ingestion/sql/superset_queries.sql)

## 7. Suggested first dashboard

Name:

`Wikimedia Live Change Overview`

Panels:

- Top 20 wikis by edit count
- Bot vs non-bot edit share
- Edit count by minute
- Top edited pages
- Anonymous IPv4 editor share
