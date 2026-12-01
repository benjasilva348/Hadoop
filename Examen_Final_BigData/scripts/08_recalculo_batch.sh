#!/usr/bin/env bash
# recalcula una vez desde /datos/eventos, sin kafka
source "$(dirname "$0")/config.sh"
$DOCKER exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[2]" /app/procesamiento_clima.py --modo batch'
