#!/usr/bin/env bash
# Configuracion comun de los scripts. Ajustar si es necesario.
export KAFKA_TOPIC="${KAFKA_TOPIC:-clima_chile}"
export KAFKA_BOOTSTRAP_HOST="${KAFKA_BOOTSTRAP_HOST:-localhost:9092}"   # alternativa: 172.27.1.16:9092
export VENV_DIR="${VENV_DIR:-$HOME/bigdata-venv}"
# Si tu usuario necesita sudo para docker, ejecuta:  export DOCKER="sudo docker"
export DOCKER="${DOCKER:-docker}"
# Carpeta Examen_Final_BigData (donde esta este proyecto)
export PROYECTO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO="$(cd "$PROYECTO/.." && pwd)"
# docker compose (v2) o docker-compose (v1), segun lo instalado
if $DOCKER compose version >/dev/null 2>&1; then export COMPOSE="$DOCKER compose"; else export COMPOSE="${DOCKER%docker}docker-compose"; fi
