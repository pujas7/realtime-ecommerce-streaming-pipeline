"""
spark_streaming_consumer.py
Reads e-commerce events from Kafka using PySpark Structured Streaming.
Performs real-time aggregations and writes to BigQuery (or local Parquet for dev).
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, sum as spark_sum,
    avg, when, to_timestamp, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "ecommerce_events"
CHECKPOINT_DIR = "/tmp/spark_checkpoints/ecommerce"
OUTPUT_PATH = "/tmp/spark_output/ecommerce"

# Schema matching producer output
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("device", StringType()),
    StructField("country", StringType()),
    StructField("page", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("quantity", IntegerType()),
    StructField("total_amount", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("search_term", StringType()),
    StructField("results_count", IntegerType()),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommerceStreamingPipeline")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
        )
        .getOrCreate()
    )


def read_kafka_stream(spark):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_events(raw_df):
    """Parse JSON payload and cast timestamp."""
    return (
        raw_df
        .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_timestamp", to_timestamp(col("timestamp")))
        .withColumn("ingestion_timestamp", current_timestamp())
    )


def compute_purchase_metrics(events_df):
    """
    Tumbling 5-minute window: total revenue, order count, avg order value by category.
    """
    return (
        events_df
        .filter(col("event_type") == "purchase")
        .withWatermark("event_timestamp", "10 minutes")
        .groupBy(
            window(col("event_timestamp"), "5 minutes"),
            col("category"),
            col("country")
        )
        .agg(
            count("event_id").alias("order_count"),
            spark_sum("total_amount").alias("total_revenue"),
            avg("total_amount").alias("avg_order_value"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category"),
            col("country"),
            col("order_count"),
            col("total_revenue"),
            col("avg_order_value"),
        )
    )


def compute_funnel_metrics(events_df):
    """
    Sliding 10-minute window: conversion funnel events per user session.
    """
    return (
        events_df
        .withWatermark("event_timestamp", "15 minutes")
        .groupBy(
            window(col("event_timestamp"), "10 minutes", "5 minutes"),
            col("event_type"),
            col("device")
        )
        .agg(count("event_id").alias("event_count"))
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_type"),
            col("device"),
            col("event_count"),
        )
    )


def write_stream(df, output_mode, path, checkpoint):
    return (
        df.writeStream
        .outputMode(output_mode)
        .format("parquet")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime="30 seconds")
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("Reading from Kafka topic:", KAFKA_TOPIC)
    raw_df = read_kafka_stream(spark)
    events_df = parse_events(raw_df)

    # Stream 1: Purchase revenue metrics
    purchase_metrics = compute_purchase_metrics(events_df)
    q1 = write_stream(
        purchase_metrics,
        "append",
        f"{OUTPUT_PATH}/purchase_metrics",
        f"{CHECKPOINT_DIR}/purchase_metrics"
    )

    # Stream 2: Funnel event counts
    funnel_metrics = compute_funnel_metrics(events_df)
    q2 = write_stream(
        funnel_metrics,
        "append",
        f"{OUTPUT_PATH}/funnel_metrics",
        f"{CHECKPOINT_DIR}/funnel_metrics"
    )

    # Also write raw parsed events for downstream dbt
    q3 = (
        events_df.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", f"{OUTPUT_PATH}/raw_events")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/raw_events")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("Streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
