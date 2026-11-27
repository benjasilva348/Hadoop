#!/usr/bin/env bash
# Prueba de persistencia: lista los JSON, REINICIA spark-master y vuelve a listarlos.
source "$(dirname "$0")/config.sh"
echo "== Antes del reinicio =="; $DOCKER exec spark-master sh -c 'ls -la /datos/indicadores/resumen; cat /datos/indicadores/resumen/part-*.json'
$DOCKER restart spark-master; sleep 5
echo; echo "== Despues del reinicio =="; $DOCKER exec spark-master sh -c 'ls -la /datos/indicadores/resumen; cat /datos/indicadores/resumen/part-*.json'
echo; echo "== Mismos archivos vistos desde el disco de EC2 =="; ls -la "$PROYECTO/datos/indicadores/resumen"
