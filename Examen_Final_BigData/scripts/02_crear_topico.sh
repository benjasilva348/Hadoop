#!/usr/bin/env bash
# Crea el topico con 3 particiones y factor de replicacion 1, y lo describe.
set -e
source "$(dirname "$0")/config.sh"
$DOCKER exec kafka bash -lc "kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic $KAFKA_TOPIC --partitions 3 --replication-factor 1"
$DOCKER exec kafka bash -lc "kafka-topics --bootstrap-server localhost:9092 --describe --topic $KAFKA_TOPIC"
