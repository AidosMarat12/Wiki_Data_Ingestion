-- Query 1: Top wikis by edit volume
SELECT
    wiki,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC
LIMIT 20;

-- Query 2: Bot vs non-bot activity
SELECT
    is_bot,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC;

-- Query 3: Likely anonymous IPv4 editors
SELECT
    is_ipv4_anonymous_user,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC;

-- Query 4: Edit activity by minute
SELECT
    date_trunc('minute', event_time) AS minute_bucket,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 1;

-- Query 5: Top edited pages
SELECT
    wiki,
    page_title,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1, 2
ORDER BY 3 DESC
LIMIT 20;
