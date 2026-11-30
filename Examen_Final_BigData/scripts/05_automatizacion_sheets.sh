#!/usr/bin/env bash
# TERMINAL 3: sube automaticamente los JSON de Spark a Google Sheets cada vez que cambian.
# Requiere:  export SHEET_ID="<id de tu hoja>"
#            credenciales en ~/credenciales/service_account.json (FUERA del repositorio)
source "$(dirname "$0")/config.sh"
source "$VENV_DIR/bin/activate"
if [ -z "$SHEET_ID" ]; then echo "Falta: export SHEET_ID=..."; exit 1; fi
python "$PROYECTO/automatizacion/subir_a_sheets.py" --vigilar "${1:-30}"
