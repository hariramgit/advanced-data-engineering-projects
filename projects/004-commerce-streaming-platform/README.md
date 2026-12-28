# Distributed E-Commerce Streaming Lakehouse

AI-assisted capstone inspired by large online marketplaces. Implements Kafka event production, Spark Structured Streaming, Delta Bronze/Silver/Gold, lifecycle reconciliation and batch KPI ETL. Synthetic data only.

## Run locally

Requires Docker Compose, Python 3.11, Java 17 and Maven access. From this directory:

```sh
docker compose up -d
pip install -r requirements.txt
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic commerce.events --partitions 6 --replication-factor 1
python -m src.stream
```

In another terminal: `python -m src.producer --orders 10000 --rate 100`. After the stream catches up, run `python -m src.batch_etl`. Run tests with `python -m unittest discover -s tests -v`. Stop the stream and run `docker compose down` to stop Kafka. The producer emits four lifecycle events per order plus intentional duplicates. Rate is a requested order generation rate, not a measured throughput guarantee.

## Engineering scope

Bronze retains Kafka offsets and payloads. Silver validates and deduplicates immutable events. Gold incrementally recomputes affected order states and batch ETL creates daily revenue metrics. See docs for recovery and Azure deployment design. SQL checks are included. Inventory events represent reservation acknowledgements, not an inventory allocation service. Payments are simulated, not actual transactions.

## Validation

Python source and tests supplied; Kafka/Spark integration, container startup, load tests and Azure deployment have not been executed. This is a reference project, not Amazon infrastructure or a verified production system.
