-- Databricks SQL: substitute actual storage paths
SELECT event_date, lab_id, SUM(test_count) AS tests, SUM(sla_breaches) AS breaches FROM delta.`/mnt/lake/gold` GROUP BY event_date, lab_id;
SELECT event_id, COUNT(*) AS copies FROM delta.`/mnt/lake/silver` GROUP BY event_id HAVING COUNT(*) > 1;
SELECT COUNT(*) AS quarantined FROM delta.`/mnt/lake/quarantine`;
