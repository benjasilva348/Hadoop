"""
Automatizacion: JSON generados por Spark  ->  Google Sheets  ->  Looker Studio
==============================================================================

Se ejecuta en el ANFITRION (EC2), dentro del entorno virtual. Lee los archivos
part-*.json que Spark escribe en el volumen persistente y los copia a 3 pestanas
de una hoja de Google Sheets: resumen, por_ciudad, historico.

NO calcula nada: solo traslada lo que Spark ya calculo.

Modos:
  python subir_a_sheets.py --una-vez          # sube una vez y termina
  python subir_a_sheets.py --vigilar 30       # revisa cada 30 s y sube solo si Spark genero
                                              # resultados nuevos (automatizacion)

Configuracion (variables de entorno, NUNCA en el repositorio):
  GOOGLE_CREDENCIALES  ruta al JSON de la cuenta de servicio
                       (por defecto ~/credenciales/service_account.json)
  SHEET_ID             ID de la hoja (lo que va entre /d/ y /edit en la URL)
  DATOS_HOST           carpeta de indicadores en el anfitrion
                       (por defecto ../datos/indicadores relativo a este script)
"""

import argparse
import glob
import json
import os
import sys
import time
from datetime import datetime

import gspread

AQUI = os.path.dirname(os.path.abspath(__file__))
CREDENCIALES = os.path.expanduser(
    os.getenv("GOOGLE_CREDENCIALES", "~/credenciales/service_account.json"))
SHEET_ID = os.getenv("SHEET_ID", "")
DATOS = os.getenv("DATOS_HOST", os.path.join(AQUI, "..", "datos", "indicadores"))

PESTANAS = ["resumen", "por_ciudad", "historico"]


def leer_json_spark(carpeta):
    """Lee todos los part-*.json de una carpeta de salida de Spark (un objeto JSON por linea)."""
    filas = []
    for archivo in sorted(glob.glob(os.path.join(carpeta, "part-*.json"))):
        with open(archivo, encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if linea:
                    filas.append(json.loads(linea))
    return filas


def a_tabla(filas):
    """Convierte una lista de diccionarios en [encabezados] + filas (columnas en orden estable)."""
    if not filas:
        return []
    columnas = list(filas[0].keys())
    for fila in filas[1:]:
        for c in fila.keys():
            if c not in columnas:
                columnas.append(c)
    tabla = [columnas]
    for fila in filas:
        tabla.append([fila.get(c, "") if fila.get(c) is not None else "" for c in columnas])
    return tabla


def marca_resultados():
    """Huella de la ultima escritura de Spark (fecha de modificacion de los _SUCCESS)."""
    marcas = []
    for p in PESTANAS:
        exito = os.path.join(DATOS, p, "_SUCCESS")
        marcas.append(os.path.getmtime(exito) if os.path.exists(exito) else 0)
    return tuple(marcas)


def obtener_hoja(libro, nombre):
    try:
        return libro.worksheet(nombre)
    except gspread.WorksheetNotFound:
        return libro.add_worksheet(title=nombre, rows=1000, cols=30)


def subir(libro):
    exito_resumen = os.path.join(DATOS, "resumen", "_SUCCESS")
    if not os.path.exists(exito_resumen):
        print("Todavia no hay resultados de Spark en", DATOS)
        return False
    for nombre in PESTANAS:
        filas = leer_json_spark(os.path.join(DATOS, nombre))
        if nombre == "historico":
            filas.sort(key=lambda f: f.get("fecha_corte", ""))
        tabla = a_tabla(filas)
        if not tabla:
            print("  %-11s sin filas, se omite" % nombre)
            continue
        hoja = obtener_hoja(libro, nombre)
        hoja.clear()
        # RAW: los numeros se guardan como numeros (sin depender de la coma decimal regional)
        hoja.update(values=tabla, range_name="A1", value_input_option="RAW")
        print("  %-11s %3d filas subidas" % (nombre, len(tabla) - 1))
    print("Subida completa:", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    return True


def main():
    parser = argparse.ArgumentParser(description="Sube los JSON de Spark a Google Sheets")
    grupo = parser.add_mutually_exclusive_group()
    grupo.add_argument("--una-vez", action="store_true", help="subir una vez y salir")
    grupo.add_argument("--vigilar", type=int, metavar="SEG", help="revisar cada SEG segundos")
    args = parser.parse_args()

    if not SHEET_ID:
        sys.exit("Falta la variable SHEET_ID (ID de la hoja de Google Sheets).")
    if not os.path.exists(CREDENCIALES):
        sys.exit("No se encuentra el archivo de credenciales: %s" % CREDENCIALES)

    cliente = gspread.service_account(filename=CREDENCIALES)
    libro = cliente.open_by_key(SHEET_ID)
    print("Hoja:", libro.title, "| Carpeta de resultados:", os.path.abspath(DATOS))

    if not args.vigilar:
        subir(libro)
        return

    print("Modo automatico: revisando cada %d s (Ctrl+C para detener)" % args.vigilar)
    ultima = None
    try:
        while True:
            actual = marca_resultados()
            if actual != ultima and any(actual):
                print("\nSpark genero resultados nuevos -> subiendo a Google Sheets")
                try:
                    if subir(libro):
                        ultima = actual
                except Exception as error:  # p. ej. Spark reescribiendo el archivo en ese instante
                    print("  Error al subir (se reintenta en el proximo ciclo):", error)
            time.sleep(args.vigilar)
    except KeyboardInterrupt:
        print("\nAutomatizacion detenida.")


if __name__ == "__main__":
    main()
