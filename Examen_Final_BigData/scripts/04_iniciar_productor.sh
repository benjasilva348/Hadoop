#!/usr/bin/env bash
# TERMINAL 2: inicia el productor Kafka (consulta Open-Meteo cada 60 s). Ctrl+C para detener.
# Ejemplos:  ./04_iniciar_productor.sh            (infinito)
#            ./04_iniciar_productor.sh --ciclos 3 --intervalo 30
source "$(dirname "$0")/config.sh"
source "$VENV_DIR/bin/activate"
python "$PROYECTO/productor/productor_clima.py" "$@"
