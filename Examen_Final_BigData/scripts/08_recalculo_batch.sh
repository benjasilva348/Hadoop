#!/usr/bin/env bash
# Recalcula los indicadores una vez (sin Kafka) desde /datos/eventos. Util para verificar
# que los JSON se conservan despues de detener el streaming.
source "$(dirname "$0")/config.sh"
$DOCKER exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[2]" /app/procesamiento_clima.py --modo batch'
