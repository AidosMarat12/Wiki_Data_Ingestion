{{ config(materialized='table') }}

select
    date_trunc('minute', event_time) as minute_bucket,
    wiki,
    count(*) as edit_count,
    sum(case when is_bot then 1 else 0 end) as bot_edit_count,
    sum(case when is_ipv4_anonymous_user then 1 else 0 end) as anonymous_edit_count
from {{ ref('wiki_recentchange') }}
group by 1, 2