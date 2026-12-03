"""
PySpark Structured Streaming job that processes e-commerce events from Kafka
and writes real-time aggregations to PostgreSQL.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType,
    IntegerType, TimestampType
)
import logging

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = "kafka:29092"
POSTGRES_URL = "jdbc:postgresql://postgres:5432/ecommerce_analytics"
POSTGRES_PROPS = {
    "user": "streaming",
    "password": "streaming",
    "driver": "org.postgresql.Driver",
}

CLICK_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("page", StringType()),
    StructField("product_id", StringType()),
    StructField("country", StringType()),
    StructField("device", StringType()),
    StructField("timestamp", StringType()),
])

PURCHASE_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("order_id", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("price", FloatType()),
    StructField("quantity", IntegerType()),
    StructField("total_amount", FloatType()),
    StructField("country", StringType()),
    StructField("payment_method", StringType()),
    StructField("timestamp", StringType()),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommerceStreamProcessor")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.7.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


def read_kafka_stream(spark, topic):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )


def write_to_postgres(batch_df, batch_id, table_name):
    """Write a micro-batch to PostgreSQL using JDBC."""
    if batch_df.isEmpty():
        return
    logger.info(f"Writing batch {batch_id} to {table_name} ({batch_df.count()} rows)")
    batch_df.write.jdbc(
        url=POSTGRES_URL,
        table=table_name,
        mode="append",
        properties=POSTGRES_PROPS,
    )


def process_click_stream(spark):
    """Process clickstream: compute page views and active sessions per 1-minute window."""
    raw_stream = read_kafka_stream(spark, "ecommerce.user.clicks")

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), CLICK_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )

    # Windowed page view counts (1-min tumbling windows)
    page_views = (
        parsed
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute"),
            "page",
            "country",
            "device",
        )
        .agg(
            F.count("event_id").alias("view_count"),
            F.approx_count_distinct("user_id").alias("unique_users"),
            F.approx_count_distinct("session_id").alias("unique_sessions"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "page", "country", "device",
            "view_count", "unique_users", "unique_sessions",
        )
    )

    return (
        page_views.writeStream
        .trigger(processingTime="30 seconds")
        .foreachBatch(lambda df, bid: write_to_postgres(df, bid, "page_view_metrics"))
        .outputMode("update")
        .option("checkpointLocation", "/tmp/checkpoints/page_views")
        .start()
    )


def process_purchase_stream(spark):
    """Process purchases: real-time revenue and category metrics per 5-minute windows."""
    raw_stream = read_kafka_stream(spark, "ecommerce.user.purchases")

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), PURCHASE_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )

    # Revenue by category and country in 5-min windows
    revenue_metrics = (
        parsed
        .withWatermark("event_time", "5 minutes")
        .groupBy(
            F.window("event_time", "5 minutes"),
            "category",
            "country",
        )
        .agg(
            F.sum("total_amount").alias("total_revenue"),
            F.count("order_id").alias("order_count"),
            F.avg("total_amount").alias("avg_order_value"),
            F.sum("quantity").alias("units_sold"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category", "country",
            "total_revenue", "order_count", "avg_order_value", "units_sold",
        )
    )

    return (
        revenue_metrics.writeStream
        .trigger(processingTime="60 seconds")
        .foreachBatch(lambda df, bid: write_to_postgres(df, bid, "revenue_metrics"))
        .outputMode("update")
        .option("checkpointLocation", "/tmp/checkpoints/revenue")
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Starting Spark Streaming jobs...")

    click_query = process_click_stream(spark)
    purchase_query = process_purchase_stream(spark)

    logger.info("Both streaming queries running. Press Ctrl+C to stop.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
