#!/usr/bin/env bash
# terminal 1: spark streaming (Ctrl+C para parar)
source "$(dirname "$0")/config.sh"
$DOCKER exec -it -e KAFKA_TOPIC="$KAFKA_TOPIC" spark-master bash -lc '
/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /app/procesamiento_clima.py --modo streaming'
