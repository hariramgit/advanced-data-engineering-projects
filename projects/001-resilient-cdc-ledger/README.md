# Resilient CDC Ledger Materialization

An AI-assisted advanced data engineering reference capstone demonstrating transactional checkpointing, idempotent replay, stale-event handling, tombstones, quarantine and failure recovery. The business scenario is maintaining a current account-balance projection from a change stream. All sample records are synthetic.

## Run locally

Requires Python 3.10+ with standard library only. From this directory:

```sh
python -m unittest -v
python pipeline.py
python pipeline.py
```

Expected first-run active ledger: `[('A', 12500)]`; second run reports replay for all five events. Amounts are integer cents. Use a new database for a clean replay. Docker: `docker build -t cdc-ledger . && docker run --rm cdc-ledger`.

## Files

- `pipeline.py`: transactional materializer
- `test_pipeline.py`: five automated tests including injected transaction failure
- `data/events.jsonl`: synthetic change stream
- `sql/quality_checks.sql`: operational checks
- `docs/architecture.md`: architecture, assumptions and production extension
- `Dockerfile`: container build and test

## Validation status

Tests are supplied but were not executed before publication. Run the commands above to verify. This is a local reference implementation, not a deployed Kafka or enterprise production system. Distributed integration, performance and container builds remain unverified.
