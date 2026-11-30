#!/usr/bin/env bash
# TERMINAL 1: inicia Spark Structured Streaming dentro de spark-master. Ctrl+C para detener.
source "$(dirname "$0")/config.sh"
$DOCKER exec -it -e KAFKA_TOPIC="$KAFKA_TOPIC" spark-master bash -lc '
/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /app/procesamiento_clima.py --modo streaming'
