# Enterprise Retail Medallion Lakehouse

AI-assisted portfolio capstone for multi-source retail sales analytics. Implements a scalable synthetic POS extract, immutable landing, Bronze Delta, quality quarantine, Silver versioned MERGE, Gold star schema and daily sales mart. Azure deployment is documented separately.

## Run

Python 3.11, Java 17, Maven access. Install `pip install -r requirements.txt`. Run `python src/generate.py --rows 1000000 --batch 0`, then `python src/pipeline.py --batch 0`. Repeat with batch 1 for incremental ingestion. Retry the pipeline with the same batch to exercise replay. Keep rows per batch constant for nonoverlapping generated keys. Start with 10000 rows on a laptop. Run `python -m unittest discover -s tests -v`. Docker build: `docker build -t retail-medallion .`.

## Layers

Bronze retains raw records; Silver validates and deduplicates; Gold contains customer and product dimensions, partitioned fact sales and daily revenue, order and unit aggregates. SQL reconciliation checks and operational runbook are included. See docs/architecture.md and docs/azure.md for assumptions and deployment.

## Validation

The one-million-row generator is configurable, not a measured benchmark. Spark tests, Docker build and Azure deployment have not been executed before publication. This is a batch Medallion reference implementation, not a live enterprise deployment. Synthetic data only.
