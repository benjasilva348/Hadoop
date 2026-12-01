#!/usr/bin/env bash
# variables que usan todos los scripts
export KAFKA_TOPIC="${KAFKA_TOPIC:-clima_chile}"
export KAFKA_BOOTSTRAP_HOST="${KAFKA_BOOTSTRAP_HOST:-localhost:9092}"   # alternativa: 172.27.1.16:9092
export VENV_DIR="${VENV_DIR:-$HOME/bigdata-venv}"
# si docker pide sudo: export DOCKER="sudo docker"
export DOCKER="${DOCKER:-docker}"
# carpeta del proyecto y del repo
export PROYECTO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO="$(cd "$PROYECTO/.." && pwd)"
# usa docker compose o docker-compose segun cual este instalado
if $DOCKER compose version >/dev/null 2>&1; then export COMPOSE="$DOCKER compose"; else export COMPOSE="${DOCKER%docker}docker-compose"; fi
