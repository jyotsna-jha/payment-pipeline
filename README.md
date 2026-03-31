# Real-Time Payments Data Platform

A production-like financial data pipeline built with Python, Kafka, Spark, dbt, Airflow, and Postgres.

## Architecture
```
Python Producer → Kafka → Spark Streaming → Bronze (Parquet)
                                    ↓
                             Spark Batch → Silver (Parquet)
                                    ↓
                             Spark Batch → Gold (Postgres)
                                    ↓
                                dbt models → Mart tables
                                    ↓
                              CSV Reports (Settlement + Fraud)
```

## Tech Stack

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.10 | Producer, batch jobs |
| Apache Kafka | 7.5.0 | Message streaming |
| Apache Spark | 3.4.1 | Streaming + batch processing |
| Postgres | 15 | Data warehouse |
| dbt | 1.7.0 | SQL transformations + testing |
| Airflow | 2.8.0 | Orchestration |
| Docker | latest | Containerization |

## Quick Start

### 1. Start all services
```bash
cd docker
docker compose up -d
```

### 2. Generate payment data
```bash
python producer/payment_producer.py --speed normal
```

### 3. Run Spark Streaming (Bronze)
```bash
python spark/streaming/kafka_to_bronze.py
```

### 4. Run batch pipeline
```bash
python spark/batch/bronze_to_silver.py
python spark/batch/silver_to_gold.py
```

### 5. Run dbt
```bash
cd dbt_project
dbt run
dbt test
dbt docs serve --port 8085
```

### 6. Generate reports
```bash
python reports/generate_reports.py
```

## Fraud Detection Rules

| Rule | Logic | Action |
|------|-------|--------|
| High Amount | amount > $10,000 | Route to deadletter |
| Blacklisted Merchant | merchant_id in blacklist | Route to deadletter |
| Invalid Currency | currency not in ISO list | Route to deadletter |
| Schema Validation | missing required fields | Route to deadletter |

## Data Volumes (Sample Run)

- Payment events generated: 2,507
- Bronze records: 2,507
- Silver records: 2,507 (0 duplicates removed)
- Gold tables: 6 tables loaded
- Fraud signals: 82 flagged transactions
- dbt models: 7 (4 views + 3 tables)
- dbt tests: 16 (all passing)

## Project Structure
```
payments-platform/
├── docker/           # Docker Compose services
├── producer/         # Kafka payment event producer
├── spark/
│   ├── streaming/    # Kafka → Bronze (Spark Streaming)
│   └── batch/        # Bronze→Silver, Silver→Gold
├── dbt_project/      # dbt models, tests, docs
├── airflow/dags/     # Airflow DAGs
├── data/             # Bronze, Silver, deadletter Parquet
└── reports/          # Generated CSV reports
```

## Ports

| Service | Port | URL |
|---------|------|-----|
| Kafka | 9092 | - |
| Kafka UI | 8080 | http://localhost:8080 |
| Postgres | 5434 | - |
| Airflow | 8090 | http://localhost:8090 |
| dbt docs | 8085 | http://localhost:8085 |
