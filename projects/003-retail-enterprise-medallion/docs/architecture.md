# Enterprise architecture

```mermaid
flowchart LR
 A[ERP and POS extracts] --> B[Immutable landing]
 B --> C[Bronze Delta]
 C --> D[Quality gate]
 D --> E[Silver MERGE]
 D --> Q[Quarantine]
 E --> F[Gold star schema]
 F --> G[Daily KPI mart]
 G -.-> H[Synapse or Power BI]
```

Bronze preserves duplicates and invalid records. Silver validates and deduplicates by business key and source version. Gold contains fact sales, customer and product dimensions, and daily KPI aggregates. Integer cents avoid floating-point currency errors. Batch IDs are immutable and must never be reused for changed input. One writer at a time is required. Equal-version conflicts across batches are assumed absent; add a cross-batch conflict gate before production. Gold rebuilds are individually atomic but not a multi-table transaction; consumers need a published snapshot manifest in production. No performance results are claimed.
