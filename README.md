# 🛒 Real-Time E-Commerce Streaming Pipeline

> End-to-end data engineering pipeline: Kafka → PySpark Structured Streaming → BigQuery → dbt → Data Quality

---

## Architecture

```
[Event Producer] ──► [Kafka Topic] ──► [PySpark Streaming]
                                              │
                                    ┌─────────┴──────────┐
                                    │                    │
                              [Purchase Metrics]   [Funnel Metrics]
                                    │                    │
                                    └─────────┬──────────┘
                                              │
                                       [Parquet / BigQuery]
                                              │
                                          [dbt Models]
                                       ┌────────────────┐
                                       │  stg_events    │
                                       │  fct_purchases │
                                       │  dim_customers │
                                       └────────────────┘
                                              │
                                    [Great Expectations QC]
                                              │
                                       [Airflow DAG]
                                      (Orchestrates all)
```

---

## Tech Stack

| Layer | Tool |
|---|---|
| Event Streaming | Apache Kafka |
| Stream Processing | PySpark Structured Streaming |
| Orchestration | Apache Airflow |
| Transformation | dbt |
| Data Warehouse | BigQuery (or local Parquet for dev) |
| Data Quality | Great Expectations |
| Infrastructure | Docker Compose |

---

## Project Structure

```
project1_ecommerce/
├── docker-compose.yml          # Kafka, Zookeeper, Spark, Airflow, Postgres
├── scripts/
│   ├── ecommerce_producer.py   # Kafka event producer (simulates 5 event types)
│   └── spark_streaming_consumer.py  # PySpark streaming: windowed aggregations
├── dbt_models/
│   ├── stg_ecommerce_events.sql     # Staging: clean + standardize
│   ├── fct_purchases.sql            # Fact: purchase transactions (incremental)
│   └── dim_customer_metrics.sql     # Dim: customer LTV, segments, features
├── dags/
│   └── ecommerce_pipeline_dag.py    # Airflow DAG: full pipeline orchestration
└── README.md
```

---

## Quick Start

### 1. Start Infrastructure
```bash
docker-compose up -d
```

### 2. Install Python Dependencies
```bash
pip install kafka-python pyspark great_expectations apache-airflow dbt-bigquery pandas
```

### 3. Start Kafka Producer
```bash
python scripts/ecommerce_producer.py
```

### 4. Start Spark Streaming
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  scripts/spark_streaming_consumer.py
```

### 5. Run dbt Transformations
```bash
cd dbt_models
dbt run
dbt test
```

### 6. Open Airflow UI
```
http://localhost:8080
Username: admin | Password: admin
Enable DAG: ecommerce_pipeline
```

---

## Key Features

- **5 event types** simulated: page_view, product_click, add_to_cart, purchase, search
- **Tumbling 5-min windows** for revenue metrics by category + country
- **Sliding 10-min windows** for conversion funnel analysis
- **Incremental dbt models** — only processes new records on each run
- **Customer segmentation** — high/mid/low value with cart-to-purchase rate
- **Great Expectations** — 7 quality checks on every batch
- **Watermarking** — handles late-arriving events up to 15 minutes

---

## Sample Output

### Purchase Metrics (5-min window)
| window_start | category | country | order_count | total_revenue | avg_order_value |
|---|---|---|---|---|---|
| 2024-01-15 10:00 | Electronics | US | 45 | 3,847.55 | 85.50 |
| 2024-01-15 10:00 | Sports | CA | 28 | 2,139.72 | 76.42 |

### Customer Segments
| customer_segment | count | avg_ltv |
|---|---|---|
| high_value | 342 | $847.20 |
| mid_value | 1,204 | $187.45 |
| low_value | 3,891 | $38.12 |

---

## What This Demonstrates
- Real-time streaming pipeline design (Kafka + PySpark)
- Windowed aggregations with watermarking for late data
- Incremental dbt modeling with partitioning + clustering
- End-to-end orchestration with failure handling
- Production-grade data quality validation
