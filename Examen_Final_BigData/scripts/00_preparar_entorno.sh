#!/usr/bin/env bash
# Crea el entorno virtual Python del anfitrion (una sola vez). No usar sudo.
set -e
source "$(dirname "$0")/config.sh"
python3 -m venv "$VENV_DIR"
source "$VENV_DIR/bin/activate"
python -m pip install --upgrade pip -q
python -m pip install -r "$PROYECTO/requirements.txt" -q
python -c "import requests, kafka, gspread; print('Entorno Python preparado correctamente en', '$VENV_DIR')"
mkdir -p "$PROYECTO/datos" && chmod 777 "$PROYECTO/datos"
