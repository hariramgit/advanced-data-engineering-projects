# Runbook

On failure, preserve landing and retry the same immutable batch ID. Check Delta history, quarantine counts and Spark logs. Never delete transaction logs or reuse a batch ID with different contents. Compare fact and mart revenue totals before releasing analytics. Investigate duplicate business keys and unknown dimensions. Recover using a coordinated Delta snapshot and replay plan. For production, add a durable batch manifest and cross-table release pointer. Scale tests should record actual input rows, runtime, cluster configuration, shuffle bytes and cost; no benchmark is supplied.
