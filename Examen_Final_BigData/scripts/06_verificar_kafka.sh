#!/usr/bin/env bash
# Evidencia Kafka: descripcion del topico, offsets finales por particion y 6 mensajes
# mostrando particion, offset y clave.
source "$(dirname "$0")/config.sh"
echo "===== TOPICO ====="
$DOCKER exec kafka bash -lc "kafka-topics --bootstrap-server localhost:9092 --describe --topic $KAFKA_TOPIC"
echo; echo "===== OFFSET FINAL POR PARTICION (topico:particion:offset) ====="
$DOCKER exec kafka bash -lc "kafka-run-class org.apache.kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 --topic $KAFKA_TOPIC 2>/dev/null \
  || kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $KAFKA_TOPIC"
echo; echo "===== MENSAJES (particion | offset | clave | valor) ====="
$DOCKER exec kafka bash -lc "kafka-console-consumer --bootstrap-server localhost:9092 --topic $KAFKA_TOPIC \
  --from-beginning --max-messages 6 --property print.partition=true --property print.offset=true \
  --property print.key=true --timeout-ms 15000" 2>/dev/null
