# Architecture

```mermaid
flowchart LR
 P[Order lifecycle simulator] --> K[Kafka partitioned topic]
 K --> S[Spark Structured Streaming]
 S --> B[Bronze raw offsets]
 S --> Q[Quarantine]
 S --> E[Silver immutable events]
 E --> G[Gold order state MERGE]
 G --> D[Batch KPI ETL]
 D -.-> A[Synapse / BI]
```

Kafka keys preserve per-order partition affinity. The stream limits offsets per trigger and checkpoints source progress. Delta transaction identifiers suppress repeated Bronze and quarantine appends; Silver merges immutable event IDs. Gold recomputes affected order histories, so late lifecycle events can complete orders without a global rebuild. Cross-table writes are not atomic; retries converge under a single writer, immutable event IDs and one event per lifecycle stage. Cross-batch conflicting event IDs are not detected by this reference implementation. Production requires a conflict gate, versioned contracts, multi-broker Kafka, TLS, ACLs, disaster recovery, monitoring, load tests and bounded state/history strategies. No Amazon internal system or measured throughput is claimed.
