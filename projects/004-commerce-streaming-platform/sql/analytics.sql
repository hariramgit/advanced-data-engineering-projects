SELECT status, COUNT(*) AS orders FROM delta.`lake/gold/order_state` GROUP BY status;
SELECT event_id, COUNT(*) FROM delta.`lake/silver/events` GROUP BY event_id HAVING COUNT(*)>1;
SELECT * FROM delta.`lake/gold/daily_kpis` ORDER BY order_date;
SELECT partition, COUNT(*) FROM delta.`lake/quarantine` GROUP BY partition;
