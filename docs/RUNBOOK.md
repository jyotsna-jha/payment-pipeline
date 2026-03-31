# Operations Runbook — Payments Data Platform

## Daily Startup Sequence

```bash
# 1. Start all Docker services
cd docker
docker compose up -d

# 2. Wait 30 seconds for services to be healthy
docker compose ps

# 3. Start the payment producer
cd ..
python producer/payment_producer.py --speed normal

# 4. Start Spark Streaming (keeps running)
python spark/streaming/kafka_to_bronze.py
```

## Running the Full Batch Pipeline

```bash
# Bronze → Silver (run hourly or on demand)
python spark/batch/bronze_to_silver.py

# Save deadletter records
python spark/batch/save_deadletter.py

# Silver → Gold (run daily)
python spark/batch/silver_to_gold.py

# Run dbt models and tests
cd dbt_project
dbt run
dbt test
cd ..

# Generate reports
python reports/generate_reports.py
```

## Backfill Procedure

If the pipeline was down and you need to reprocess:

```bash
# 1. Bronze is already there (Kafka kept messages)
# 2. Rerun Silver from Bronze
python spark/batch/bronze_to_silver.py

# 3. Reload Gold from Silver
python spark/batch/silver_to_gold.py

# 4. Rerun dbt
cd dbt_project && dbt run && dbt test
```

## Recovery Procedures

### Kafka topics missing

```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.raw --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic payments.deadletter --partitions 1 --replication-factor 1
```

### Spark checkpoint corrupted

```bash
Remove-Item -Recurse -Force data\checkpoints
python spark/streaming/kafka_to_bronze.py
```

### Silver layer corrupted

```bash
Remove-Item -Recurse -Force data\silver
python spark/batch/bronze_to_silver.py
```

### Gold tables corrupted

```bash
# Connect to Postgres and drop all tables
docker exec -it payments-postgres psql -U payments_user -d payments_dw -p 5432
DROP SCHEMA public CASCADE;
CREATE SCHEMA public;
\q
# Reload
python spark/batch/silver_to_gold.py
```

## Fraud Rules Reference

| Rule                 | Threshold            | Field       | Action                          |
| -------------------- | -------------------- | ----------- | ------------------------------- |
| High Amount          | > $10,000            | amount      | deadletter + fact_fraud_signals |
| Blacklisted Merchant | In blacklist CSV     | merchant_id | deadletter + fact_fraud_signals |
| Invalid Currency     | Not in ISO list      | currency    | deadletter + fact_fraud_signals |
| Schema Validation    | Null required fields | multiple    | deadletter only                 |

## Service URLs

- Kafka UI: http://localhost:8080
- Airflow: http://localhost:8090 (admin/admin)
- dbt docs: http://localhost:8085
- Postgres: 127.0.0.1:5434
