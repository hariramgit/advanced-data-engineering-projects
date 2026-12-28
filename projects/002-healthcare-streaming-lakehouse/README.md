# Real-Time Healthcare Diagnostics Lakehouse

AI-assisted portfolio capstone using synthetic lab events. Demonstrates Spark Structured Streaming microbatches, Delta Lake medallion architecture, quality quarantine, replay-safe insert-only MERGE and SLA analytics. No employer data or real patient records are used.

```mermaid
flowchart LR
 A[Synthetic lab events] --> B[Bronze Delta]
 B --> C[Quality validation]
 C --> D[Silver Delta MERGE]
 C --> E[Quarantine]
 D --> F[Gold SLA metrics]
 F -. proposed .-> G[Azure Synapse]
```

## Local execution

Requires Python 3.10 or 3.11, Java 17 and Maven artifact access. Install `pip install -r requirements.txt`. In terminal 1 run `python src/generate.py --batches 20 --interval 2`; in terminal 2 run `python src/pipeline.py`. Start the generator first so incoming exists. Stop the stream with Ctrl+C after processing. For a bounded replay use `python src/pipeline.py --available-now`. Use a fresh root for independent experiments. Run tests with `python -m unittest discover -s tests -v`.

Each generated batch contains 50 distinct valid events, one duplicate and one invalid event. For 20 batches the expected final silver count is 1000 and quarantine count is 20; these are expected values, not measured results. Gold reports test counts, mean turnaround and breaches above 120 minutes by lab, test and UTC day. See docs/azure-deployment.md for Azure integration and scaling tradeoffs. SQL examples are in sql/reconciliation.sql.

## Validation and scope

Source and test files supplied; Spark integration tests and Azure deployment have not been executed. Local file streaming is implemented; Event Hubs, ADF, Synapse and ADLS integration are deployment designs, not verified live services. This is not a claim of production deployment or billion-row benchmarking.
