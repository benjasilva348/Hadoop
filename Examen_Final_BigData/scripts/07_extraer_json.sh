#!/usr/bin/env bash
# Muestra los JSON DENTRO del contenedor y los copia a resultados_ejemplo/ para subirlos al repo.
set -e
source "$(dirname "$0")/config.sh"
echo "===== JSON dentro del contenedor spark-master (/datos) ====="
$DOCKER exec spark-master sh -c 'find /datos/indicadores -name "*.json" | sort; echo; for f in /datos/indicadores/resumen/part-*.json; do cat "$f"; done'
DESTINO="$PROYECTO/resultados_ejemplo"
mkdir -p "$DESTINO"
for carpeta in resumen por_ciudad historico; do
  # docker cp demuestra la extraccion desde el contenedor (tambien estan en ../datos por el volumen)
  rm -rf "/tmp/extraccion_$carpeta"
  $DOCKER cp "spark-master:/datos/indicadores/$carpeta" "/tmp/extraccion_$carpeta"
  cat /tmp/extraccion_$carpeta/part-*.json > "$DESTINO/$carpeta.json"
done
head -c 400 "$DESTINO/resumen.json"; echo
# muestra de eventos crudos (primeras 40 lineas)
$DOCKER exec spark-master sh -c 'cat /datos/eventos/part-*.json' | head -n 40 > "$DESTINO/muestra_eventos.json"
ls -la "$DESTINO"
echo "Listo. Revisa y sube resultados_ejemplo/ al repositorio."
