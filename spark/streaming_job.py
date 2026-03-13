"""
Spark Structured Streaming job:
  - Consumes web traffic events from Kafka topic 'web-traffic'
  - Applies windowed aggregations (requests/sec, error rates, top IPs)
  - Runs anomaly detection
  - Writes results to Kafka topic 'traffic-analytics' and console
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as spark_sum,
    when, lit, current_timestamp, to_json, struct,
    countDistinct, max as spark_max
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, LongType
)

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
INPUT_TOPIC     = 'web-traffic'
OUTPUT_TOPIC    = 'traffic-analytics'
ANOMALY_TOPIC   = 'traffic-anomalies'

TRAFFIC_SCHEMA = StructType([
    StructField('event_id',         StringType(),  True),
    StructField('timestamp',        StringType(),  True),
    StructField('ip_address',       StringType(),  True),
    StructField('endpoint',         StringType(),  True),
    StructField('http_method',      StringType(),  True),
    StructField('status_code',      IntegerType(), True),
    StructField('response_time_ms', IntegerType(), True),
    StructField('bytes_sent',       LongType(),    True),
    StructField('user_agent',       StringType(),  True),
    StructField('country',          StringType(),  True),
    StructField('session_id',       StringType(),  True),
    StructField('is_anomaly',       BooleanType(), True),
    StructField('anomaly_type',     StringType(),  True),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("WebTrafficStreamingAnalytics")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0")
        .getOrCreate()
    )


def read_kafka_stream(spark):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_events(raw_df):
    return (
        raw_df
        .select(
            from_json(col("value").cast("string"), TRAFFIC_SCHEMA).alias("data"),
            col("timestamp").alias("kafka_timestamp")
        )
        .select("data.*", "kafka_timestamp")
        .withColumn("event_time", col("kafka_timestamp").cast(TimestampType()))
    )


def compute_window_metrics(parsed_df):
    return (
        parsed_df
        .groupBy(window(col("event_time"), "30 seconds"))
        .agg(
            count("*").alias("total_requests"),
            countDistinct("ip_address").alias("unique_ips"),
            avg("response_time_ms").alias("avg_response_time_ms"),
            spark_max("response_time_ms").alias("max_response_time_ms"),
            spark_sum("bytes_sent").alias("total_bytes_sent"),
            count(when(col("status_code") >= 400, True)).alias("error_count"),
            count(when(col("status_code") >= 500, True)).alias("server_error_count"),
            count(when(col("is_anomaly") == True, True)).alias("anomaly_count"),
            (count(when(col("status_code") >= 400, True)) * 100.0 / count("*")).alias("error_rate_pct"),
        )
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"), "*")
        .drop("window")
    )


def detect_anomalies(parsed_df):
    return (
        parsed_df
        .filter(col("is_anomaly") == True)
        .withColumn("severity",
            when(col("anomaly_type") == "ddos",               lit("CRITICAL"))
            .when(col("anomaly_type") == "brute_force",       lit("HIGH"))
            .when(col("anomaly_type") == "data_exfiltration", lit("HIGH"))
            .when(col("anomaly_type") == "port_scan",         lit("MEDIUM"))
            .otherwise(lit("LOW"))
        )
        .select("event_id", "event_time", "ip_address", "endpoint", "anomaly_type", "severity", "status_code", "response_time_ms", "country")
    )


def top_endpoints(parsed_df):
    return (
        parsed_df
        .groupBy(window(col("event_time"), "1 minute"), col("endpoint"))
        .agg(
            count("*").alias("request_count"),
            avg("response_time_ms").alias("avg_response_ms"),
            count(when(col("status_code") >= 400, True)).alias("errors"),
        )
        .select(col("window.start").alias("window_start"), "endpoint", "request_count", "avg_response_ms", "errors")
    )


def write_to_console(df, query_name, output_mode="update"):
    return (
        df.writeStream
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .queryName(query_name)
        .trigger(processingTime="10 seconds")
        .start()
    )


def write_to_kafka(df, topic, query_name):
    return (
        df.select(to_json(struct("*")).alias("value"))
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic)
        .option("checkpointLocation", f"/tmp/checkpoints/{query_name}")
        .queryName(query_name)
        .trigger(processingTime="10 seconds")
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("  Web Traffic Streaming Analytics - Starting")
    print(f"  Kafka: {KAFKA_BOOTSTRAP} | Input: {INPUT_TOPIC}")
    print("=" * 60)

    raw_df       = read_kafka_stream(spark)
    parsed_df    = parse_events(raw_df)
    metrics_df   = compute_window_metrics(parsed_df)
    anomalies_df = detect_anomalies(parsed_df)
    endpoints_df = top_endpoints(parsed_df)

    write_to_kafka(metrics_df, OUTPUT_TOPIC, "window_metrics")
    write_to_console(metrics_df, "metrics_console")
    write_to_kafka(anomalies_df, ANOMALY_TOPIC, "anomaly_sink")
    write_to_console(anomalies_df, "anomaly_console", output_mode="append")
    write_to_console(endpoints_df, "top_endpoints")

    spark.streams.awaitAnyTermination()


if __name__ == '__main__':
    main()
