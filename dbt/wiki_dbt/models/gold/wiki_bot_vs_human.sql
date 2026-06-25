{{ config(materialized='table') }}
select
    date_trunc('hour', event_time) as hour_bucket,
    wiki,
    case
        when is_bot then 'bot'
        else 'human'
    end as editor_type,
    count(*) as edit_count
from {{ ref('wiki_recentchange') }}
group by 1, 2, 3