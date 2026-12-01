#!/usr/bin/env bash
# terminal 2: productor (ej: ./04_iniciar_productor.sh --ciclos 3)
source "$(dirname "$0")/config.sh"
source "$VENV_DIR/bin/activate"
python "$PROYECTO/productor/productor_clima.py" "$@"
