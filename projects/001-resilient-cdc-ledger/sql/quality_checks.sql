SELECT partition_id, offset_id FROM checkpoint;
SELECT count(*) AS quarantined FROM quarantine;
SELECT count(*) AS invalid_balances FROM ledger WHERE balance_cents < 0;
SELECT sum(balance_cents) AS active_balance_cents FROM ledger WHERE deleted=0;
