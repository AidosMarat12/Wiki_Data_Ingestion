-- Metric 1: edits per wiki
SELECT
    wiki,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC
LIMIT 20;

-- Metric 2: bot share
SELECT
    is_bot,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC;

-- Metric 3: likely anonymous IPv4 editor share
SELECT
    is_ipv4_anonymous_user,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 2 DESC;

-- Metric 4: minute-by-minute activity
SELECT
    date_trunc('minute', event_time) AS minute_bucket,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1
ORDER BY 1;

-- Metric 5: most edited pages
SELECT
    wiki,
    page_title,
    count(*) AS edit_count
FROM iceberg.wikimedia.v_recentchange_enriched
GROUP BY 1, 2
ORDER BY 3 DESC
LIMIT 20;
