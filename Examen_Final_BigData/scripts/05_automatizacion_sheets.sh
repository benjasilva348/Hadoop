#!/usr/bin/env bash
# terminal 3: sube los json a sheets cuando cambian
# antes: export SHEET_ID=... (la llave va en ~/credenciales, no en el repo)
source "$(dirname "$0")/config.sh"
source "$VENV_DIR/bin/activate"
if [ -z "$SHEET_ID" ]; then echo "Falta: export SHEET_ID=..."; exit 1; fi
python "$PROYECTO/automatizacion/subir_a_sheets.py" --vigilar "${1:-30}"
