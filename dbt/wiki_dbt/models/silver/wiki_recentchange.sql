{{ config(materialized='table') }}

select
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
    regexp_like(user_name, '^\\d+\\.\\d+\\.\\d+\\.\\d+$') as is_ipv4_anonymous_user
from {{ source('wikimedia_iceberg', 'recentchange_cleaned_zstd') }}