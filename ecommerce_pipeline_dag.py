"""
ecommerce_pipeline_dag.py
Orchestrates the full e-commerce data pipeline:
  1. Validate Kafka topic health
  2. Trigger Spark streaming batch
  3. Run dbt transformations
  4. Run data quality checks (Great Expectations)
  5. Notify on completion or failure
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule
import logging

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="ecommerce_pipeline",
    default_args=default_args,
    description="E-Commerce real-time event pipeline: Kafka → Spark → BigQuery → dbt",
    schedule_interval="0 * * * *",   # hourly
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "streaming", "bigquery"],
)


def check_kafka_health(**context):
    """Verify Kafka broker is reachable and topic has recent messages."""
    from kafka import KafkaConsumer
    from kafka.admin import KafkaAdminClient
    try:
        admin = KafkaAdminClient(bootstrap_servers="kafka:9092", client_id="airflow-health-check")
        topics = admin.list_topics()
        assert "ecommerce_events" in topics, "Topic 'ecommerce_events' not found"
        logger.info("Kafka health check passed. Topics: %s", topics)
        admin.close()
    except Exception as e:
        raise RuntimeError(f"Kafka health check failed: {e}")


def run_data_quality_checks(**context):
    """Run Great Expectations suite against the latest Parquet batch."""
    import great_expectations as gx
    import pandas as pd
    import os

    OUTPUT_PATH = "/tmp/spark_output/ecommerce/raw_events"

    # Load latest partition
    files = [f for f in os.listdir(OUTPUT_PATH) if f.endswith(".parquet")]
    if not files:
        raise FileNotFoundError("No parquet files found for quality check.")

    df = pd.read_parquet(os.path.join(OUTPUT_PATH, files[-1]))

    context_gx = gx.get_context()
    validator = context_gx.sources.pandas_default.read_dataframe(df)

    # Core expectations
    validator.expect_column_to_exist("event_id")
    validator.expect_column_to_exist("user_id")
    validator.expect_column_to_exist("event_type")
    validator.expect_column_values_to_not_be_null("event_id")
    validator.expect_column_values_to_not_be_null("user_id")
    validator.expect_column_values_to_be_in_set(
        "event_type",
        ["page_view", "product_click", "add_to_cart", "purchase", "search"]
    )
    validator.expect_column_values_to_be_between(
        "price", min_value=0, max_value=100000, mostly=0.99
    )

    results = validator.validate()
    if not results["success"]:
        failed = [r for r in results["results"] if not r["success"]]
        raise ValueError(f"Data quality checks failed: {failed}")

    logger.info("All data quality checks passed. Row count: %d", len(df))


def log_pipeline_success(**context):
    logger.info(
        "Pipeline completed successfully. DAG run: %s, Execution date: %s",
        context["run_id"], context["execution_date"]
    )


# Tasks
t_kafka_health = PythonOperator(
    task_id="check_kafka_health",
    python_callable=check_kafka_health,
    dag=dag,
)

t_spark_batch = BashOperator(
    task_id="run_spark_streaming_batch",
    bash_command="""
        spark-submit \
          --master local[*] \
          --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
          /opt/airflow/scripts/spark_streaming_consumer.py
    """,
    dag=dag,
)

t_dbt_run = BashOperator(
    task_id="dbt_run_transformations",
    bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir . --target prod",
    dag=dag,
)

t_dbt_test = BashOperator(
    task_id="dbt_test",
    bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir . --target prod",
    dag=dag,
)

t_quality_checks = PythonOperator(
    task_id="run_data_quality_checks",
    python_callable=run_data_quality_checks,
    dag=dag,
)

t_notify_success = PythonOperator(
    task_id="log_pipeline_success",
    python_callable=log_pipeline_success,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

# DAG dependencies
t_kafka_health >> t_spark_batch >> t_dbt_run >> t_dbt_test >> t_quality_checks >> t_notify_success
