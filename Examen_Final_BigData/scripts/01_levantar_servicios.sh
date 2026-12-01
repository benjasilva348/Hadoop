#!/usr/bin/env bash
# levanta solo lo que usamos (kafka, zookeeper y spark) para no quedarnos sin ram
set -e
source "$(dirname "$0")/config.sh"
cd "$REPO"
$COMPOSE up -d zookeeper kafka spark-master spark-worker
sleep 5
$DOCKER ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
echo; echo "Volumenes de spark-master:"
$DOCKER inspect spark-master --format '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{"\n"}}{{end}}'
echo "Kafka (fast-data-dev) puede tardar 1-2 minutos en quedar listo."
