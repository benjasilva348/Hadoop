#!/usr/bin/env bash
# saca los json del contenedor y los deja en resultados_ejemplo/
set -e
source "$(dirname "$0")/config.sh"
echo "===== JSON dentro del contenedor spark-master (/datos) ====="
$DOCKER exec spark-master sh -c 'find /datos/indicadores -name "*.json" | sort; echo; for f in /datos/indicadores/resumen/part-*.json; do cat "$f"; done'
DESTINO="$PROYECTO/resultados_ejemplo"
mkdir -p "$DESTINO"
for carpeta in resumen por_ciudad historico; do
  # tambien estan en ../datos, pero asi se ve que salen del contenedor
  rm -rf "/tmp/extraccion_$carpeta"
  $DOCKER cp "spark-master:/datos/indicadores/$carpeta" "/tmp/extraccion_$carpeta"
  cat /tmp/extraccion_$carpeta/part-*.json > "$DESTINO/$carpeta.json"
done
head -c 400 "$DESTINO/resumen.json"; echo
# algunos eventos de ejemplo
$DOCKER exec spark-master sh -c 'cat /datos/eventos/part-*.json' | head -n 40 > "$DESTINO/muestra_eventos.json"
ls -la "$DESTINO"
echo "Listo. Revisa y sube resultados_ejemplo/ al repositorio."
