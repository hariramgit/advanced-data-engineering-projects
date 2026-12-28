-- Replace lake paths with your configured root
SELECT COUNT(*) FROM delta.`lake/silver/orders`;
SELECT order_id, COUNT(*) FROM delta.`lake/silver/orders` GROUP BY order_id HAVING COUNT(*) > 1;
SELECT SUM(revenue_cents) FROM delta.`lake/gold/fact_sales`;
SELECT SUM(revenue_cents) FROM delta.`lake/gold/daily_sales`;
SELECT batch_id, COUNT(*) FROM delta.`lake/quarantine` GROUP BY batch_id;
