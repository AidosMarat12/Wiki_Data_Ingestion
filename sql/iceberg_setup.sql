-- Create a schema for durable Wikimedia analytics tables in Iceberg.

CREATE SCHEMA IF NOT EXISTS iceberg.wikimedia
WITH (location = 's3://warehouse/wikimedia');

-- Create an empty cleaned table with the schema we want for analytics.
-- We keep event_date as a physical column for simple partitioning and filtering.

CREATE TABLE IF NOT EXISTS iceberg.wikimedia.recentchange_cleaned
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['event_date']
)
AS
SELECT
    CAST(id AS BIGINT) AS event_id,
    CAST(type AS VARCHAR) AS change_type,
    CAST(wiki AS VARCHAR) AS wiki,
    CAST(title AS VARCHAR) AS page_title,
    CAST(user_name AS VARCHAR) AS user_name,
    CAST(comment AS VARCHAR) AS comment_text,
    CAST(bot AS BOOLEAN) AS is_bot,
    CAST(server_name AS VARCHAR) AS server_name,
    CAST(server_url AS VARCHAR) AS server_url,
    CAST(from_unixtime(timestamp) AS TIMESTAMP(3)) AS event_time,
    CAST(CAST(from_unixtime(timestamp) AS TIMESTAMP(3)) AS DATE) AS event_date,
    CAST(_timestamp AS TIMESTAMP(3)) AS kafka_message_time,
    CAST(_partition_id AS BIGINT) AS kafka_partition_id,
    CAST(_partition_offset AS BIGINT) AS kafka_partition_offset
FROM kafka.wikimedia.recentchange_raw
WITH NO DATA;
