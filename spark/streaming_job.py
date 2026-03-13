"""
Spark Structured Streaming Job
Consumes vehicle events from Kafka, applies transformations,
runs anomaly detection, and writes aggregated results to Redis.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, max, min, count, sum as spark_sum,
    when, lit, current_timestamp, expr, stddev, udf
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, TimestampType
)
import json
import redis
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))

# Schema matching the generator output
VEHICLE_SCHEMA = StructType([
    StructField("event_id",            StringType(),  True),
    StructField("vehicle_id",          StringType(),  True),
    StructField("vehicle_type",        StringType(),  True),
    StructField("make",                StringType(),  True),
    StructField("year",                StringType(),  True),
    StructField("license_plate",       StringType(),  True),
    StructField("timestamp",           StringType(),  True),
    StructField("zone",                StringType(),  True),
    StructField("latitude",            DoubleType(),  True),
    StructField("longitude",           DoubleType(),  True),
    StructField("speed_kmh",           DoubleType(),  True),
    StructField("speed_limit_kmh",     DoubleType(),  True),
    StructField("heading_degrees",     DoubleType(),  True),
    StructField("engine_temp_celsius", DoubleType(),  True),
    StructField("fuel_level_pct",      DoubleType(),  True),
    StructField("is_anomaly",          BooleanType(), True),
    StructField("anomaly_type",        StringType(),  True),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("VehicleStreamingAnalytics")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,"
                "redis.clients:jedis:4.3.1")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def write_to_redis(df, epoch_id, key_prefix):
    """Write aggregated micro-batch results to Redis."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    rows = df.collect()
    pipe = r.pipeline()

    for row in rows:
        data = row.asDict()
        key = f"{key_prefix}:{data.get('zone', data.get('vehicle_type', 'global'))}"
        pipe.hset(key, mapping={k: str(v) for k, v in data.items() if v is not None})
        pipe.expire(key, 300)  # 5 min TTL

    # Store latest update timestamp
    pipe.set(f"{key_prefix}:last_updated", str(epoch_id))
    pipe.execute()
    logger.info(f"✅ Wrote {len(rows)} rows to Redis under prefix '{key_prefix}'")


def run_streaming_pipeline(spark):
    # ── 1. Read raw stream from Kafka ──────────────────────────────────────
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "vehicle-events")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # ── 2. Parse JSON payload ───────────────────────────────────────────────
    parsed = (
        raw_stream
        .select(from_json(col("value").cast("string"), VEHICLE_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", col("timestamp").cast(TimestampType()))
    )

    # ── 3. Enrich: add derived columns ──────────────────────────────────────
    enriched = parsed.withColumn(
        "speed_violation",
        when(col("speed_kmh") > col("speed_limit_kmh") * 1.1, True).otherwise(False)
    ).withColumn(
        "overheat_flag",
        when(col("engine_temp_celsius") > 105, True).otherwise(False)
    ).withColumn(
        "low_fuel_flag",
        when(col("fuel_level_pct") < 10, True).otherwise(False)
    ).withColumn(
        "risk_score",
        (when(col("speed_violation"), lit(40)).otherwise(lit(0)) +
         when(col("overheat_flag"),   lit(35)).otherwise(lit(0)) +
         when(col("low_fuel_flag"),   lit(15)).otherwise(lit(0)) +
         when(col("is_anomaly"),      lit(10)).otherwise(lit(0)))
    )

    # ── 4. Zone-level aggregations (1-min tumbling window) ──────────────────
    zone_agg = (
        enriched
        .withWatermark("event_time", "30 seconds")
        .groupBy(window("event_time", "1 minute"), col("zone"))
        .agg(
            count("event_id").alias("total_events"),
            avg("speed_kmh").alias("avg_speed_kmh"),
            max("speed_kmh").alias("max_speed_kmh"),
            avg("engine_temp_celsius").alias("avg_engine_temp"),
            spark_sum(when(col("speed_violation"), 1).otherwise(0)).alias("speed_violations"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
            avg("risk_score").alias("avg_risk_score"),
        )
        .select(
            col("zone"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("total_events"),
            col("avg_speed_kmh"),
            col("max_speed_kmh"),
            col("avg_engine_temp"),
            col("speed_violations"),
            col("anomaly_count"),
            col("avg_risk_score"),
        )
    )

    # ── 5. Vehicle-type aggregations ────────────────────────────────────────
    type_agg = (
        enriched
        .withWatermark("event_time", "30 seconds")
        .groupBy(window("event_time", "1 minute"), col("vehicle_type"))
        .agg(
            count("event_id").alias("total_events"),
            avg("speed_kmh").alias("avg_speed_kmh"),
            avg("fuel_level_pct").alias("avg_fuel_level"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
        )
        .select(
            col("vehicle_type"),
            col("window.start").alias("window_start"),
            col("total_events"),
            col("avg_speed_kmh"),
            col("avg_fuel_level"),
            col("anomaly_count"),
        )
    )

    # ── 6. Write streams ─────────────────────────────────────────────────────
    zone_query = (
        zone_agg.writeStream
        .outputMode("update")
        .foreachBatch(lambda df, eid: write_to_redis(df, eid, "zone_stats"))
        .option("checkpointLocation", "/tmp/spark-checkpoints/zone")
        .trigger(processingTime="10 seconds")
        .start()
    )

    type_query = (
        type_agg.writeStream
        .outputMode("update")
        .foreachBatch(lambda df, eid: write_to_redis(df, eid, "type_stats"))
        .option("checkpointLocation", "/tmp/spark-checkpoints/type")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # ── 7. Console sink for debugging ────────────────────────────────────────
    console_query = (
        enriched
        .filter(col("is_anomaly") == True)
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .trigger(processingTime="5 seconds")
        .start()
    )

    logger.info("🚀 Streaming pipeline running. Waiting for termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    run_streaming_pipeline(spark)
