-- A lightweight analytics view for dashboards and ad hoc analysis.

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
