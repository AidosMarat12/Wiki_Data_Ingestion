-- Incremental load from Kafka into Iceberg.
-- This version avoids re-inserting rows that already exist in Iceberg
-- by matching on the Wikimedia event id.

INSERT INTO iceberg.wikimedia.recentchange_cleaned (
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
    kafka_partition_offset
)
SELECT
    src.event_id,
    src.change_type,
    src.wiki,
    src.page_title,
    src.user_name,
    src.comment_text,
    src.is_bot,
    src.server_name,
    src.server_url,
    src.event_time,
    src.event_date,
    src.kafka_message_time,
    src.kafka_partition_id,
    src.kafka_partition_offset
FROM (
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
) src
LEFT JOIN iceberg.wikimedia.recentchange_cleaned tgt
    ON src.event_id = tgt.event_id
WHERE tgt.event_id IS NULL;
