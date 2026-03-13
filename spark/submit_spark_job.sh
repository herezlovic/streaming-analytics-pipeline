#!/bin/bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
  --py-files /app/anomaly_detection/detector.py \
  --conf spark.sql.streaming.checkpointLocation=/tmp/checkpoint \
  /app/spark/streaming_job.py
echo "Spark job submitted!"
