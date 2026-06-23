-- Query the live Kafka-backed table once ingestion is running.

SHOW SCHEMAS FROM kafka;

SHOW TABLES FROM kafka.wikimedia;

SELECT *
FROM kafka.wikimedia.recentchange_raw
LIMIT 10;

SELECT wiki, count(*) AS edit_count
FROM kafka.wikimedia.recentchange_raw
GROUP BY 1
ORDER BY 2 DESC
LIMIT 20;

SELECT bot, count(*) AS edit_count
FROM kafka.wikimedia.recentchange_raw
GROUP BY 1
ORDER BY 2 DESC;
