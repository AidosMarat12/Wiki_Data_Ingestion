{{ config(materialized='table') }}

with ranked as (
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
        source_event_timestamp as event_time,
        source_event_date as event_date,
        kafka_timestamp as kafka_message_time,
        kafka_partition as kafka_partition_id,
        kafka_offset as kafka_partition_offset,
        ingested_at,
        row_number() over (
            partition by kafka_partition, kafka_offset
            order by ingested_at desc
        ) as rn
    from {{ source('bronze_iceberg', 'wiki_recentchange_raw') }}
)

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
from ranked
where rn = 1