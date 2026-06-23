-- Verify the Iceberg table exists.
SHOW TABLES FROM iceberg.wikimedia;

-- Check row counts and date range after the first load.
SELECT
    count(*) AS row_count,
    min(event_time) AS min_event_time,
    max(event_time) AS max_event_time
FROM iceberg.wikimedia.recentchange_cleaned;

-- Compare top wikis in durable storage.
SELECT
    wiki,
    count(*) AS edit_count
FROM iceberg.wikimedia.recentchange_cleaned
GROUP BY 1
ORDER BY 2 DESC
LIMIT 20;

-- Quick bot vs human split.
SELECT
    is_bot,
    count(*) AS edit_count
FROM iceberg.wikimedia.recentchange_cleaned
GROUP BY 1
ORDER BY 2 DESC;
