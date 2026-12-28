# Architecture and operational design

```mermaid
flowchart LR
 A[CDC JSONL source] --> B[Envelope and gap validation]
 B --> C[Single SQLite transaction]
 C --> D[Versioned ledger and tombstones]
 C --> E[Quarantine]
 C --> F[Partition checkpoints]
```

The reference implementation assumes contiguous offsets starting at zero and monotonically increasing source versions per account, with immutable payloads per version. A single transaction binds sink writes to checkpoint updates. Tombstones prevent stale events from resurrecting deleted accounts. Malformed envelopes halt processing; invalid payloads are quarantined and acknowledged. Monitor quarantine counts, source lag and offset gaps. Replay from retained input after recovery. Back up the database using SQLite's backup API. For production, replace JSONL with a durable CDC broker, partition by account, use a transactional distributed sink or partition ownership fencing, and add schema registry, authentication, observability, load tests and retention policies. No distributed exactly-once guarantee is claimed.
