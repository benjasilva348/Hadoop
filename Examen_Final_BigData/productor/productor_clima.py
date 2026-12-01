# Productor Kafka: consulta Open-Meteo para las 16 capitales regionales y manda
# cada ciudad como un mensaje al topico clima_chile (la clave es la ciudad).
# Corre en la instancia EC2, no en un contenedor.
#
# uso:
#   python productor_clima.py                  (cada 60 s, Ctrl+C para parar)
#   python productor_clima.py --ciclos 3 --intervalo 30
#
# si no conecta con localhost:9092 se puede cambiar con KAFKA_BOOTSTRAP_HOST

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL_API = "https://api.open-meteo.com/v1/forecast"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "clima_chile")

# variables que pedimos a la api
VARIABLES = [
    "temperature_2m",
    "apparent_temperature",  # sensacion termica
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_gusts_10m",        # rafagas
    "weather_code",
]

# capitales regionales de norte a sur
CIUDADES = [
    # ciudad, region, zona, lat, lon
    ("Arica", "Arica y Parinacota", "Norte", -18.4783, -70.3126),
    ("Iquique", "Tarapaca", "Norte", -20.2307, -70.1357),
    ("Antofagasta", "Antofagasta", "Norte", -23.6509, -70.3975),
    ("Copiapo", "Atacama", "Norte", -27.3668, -70.3314),
    ("La Serena", "Coquimbo", "Norte", -29.9027, -71.2519),
    ("Valparaiso", "Valparaiso", "Centro", -33.0472, -71.6127),
    ("Santiago", "Metropolitana", "Centro", -33.4489, -70.6693),
    ("Rancagua", "O'Higgins", "Centro", -34.1708, -70.7444),
    ("Talca", "Maule", "Centro", -35.4264, -71.6554),
    ("Chillan", "Nuble", "Sur", -36.6066, -72.1034),
    ("Concepcion", "Biobio", "Sur", -36.8270, -73.0503),
    ("Temuco", "La Araucania", "Sur", -38.7359, -72.5904),
    ("Valdivia", "Los Rios", "Sur", -39.8142, -73.2459),
    ("Puerto Montt", "Los Lagos", "Sur", -41.4693, -72.9424),
    ("Coyhaique", "Aysen", "Austral", -45.5752, -72.0662),
    ("Punta Arenas", "Magallanes", "Austral", -53.1638, -70.9171),
]


def consultar_api():
    # una sola peticion con todas las coordenadas
    parametros = {
        "latitude": ",".join(str(c[3]) for c in CIUDADES),
        "longitude": ",".join(str(c[4]) for c in CIUDADES),
        "current": ",".join(VARIABLES),
        "timezone": "America/Santiago",
        "wind_speed_unit": "kmh",
    }
    respuesta = requests.get(URL_API, params=parametros, timeout=30)
    respuesta.raise_for_status()
    datos = respuesta.json()
    # con varias coordenadas la api devuelve una lista
    if isinstance(datos, dict):
        datos = [datos]
    return respuesta.status_code, datos


def construir_mensaje(ciudad_info, dato_api, id_ciclo, hora_captura):
    ciudad, region, zona, lat, lon = ciudad_info
    actual = dato_api.get("current") or {}
    return {
        "id_ciclo": id_ciclo,
        "ciudad": ciudad,
        "region": region,
        "zona": zona,
        "orden_ns": [c[0] for c in CIUDADES].index(ciudad) + 1,
        "latitud": lat,
        "longitud": lon,
        "hora_observacion": actual.get("time"),   # hora del dato segun la api
        "hora_captura": hora_captura,             # cuando lo consultamos (UTC)
        "temperatura_c": actual.get("temperature_2m"),
        "sensacion_termica_c": actual.get("apparent_temperature"),
        "humedad_pct": actual.get("relative_humidity_2m"),
        "precipitacion_mm": actual.get("precipitation"),
        "viento_kmh": actual.get("wind_speed_10m"),
        "rafagas_kmh": actual.get("wind_gusts_10m"),
        "codigo_clima": actual.get("weather_code"),
    }


def crear_productor():
    return KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )


def ejecutar_ciclo(productor, numero_ciclo):
    id_ciclo = uuid.uuid4().hex[:8]
    hora_captura = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    codigo_http, datos = consultar_api()
    print("\n=== Ciclo %d | id_ciclo=%s | HTTP %s | ciudades recibidas: %d ==="
          % (numero_ciclo, id_ciclo, codigo_http, len(datos)))

    publicados = 0
    for ciudad_info, dato_api in zip(CIUDADES, datos):
        mensaje = construir_mensaje(ciudad_info, dato_api, id_ciclo, hora_captura)
        if mensaje["temperatura_c"] is None:
            print("  Omitido (sin temperatura):", mensaje["ciudad"])
            continue
        confirmacion = productor.send(TOPICO, key=mensaje["ciudad"], value=mensaje).get(timeout=20)
        publicados += 1
        print("  Publicado: %-13s | %5.1f C | viento %5.1f km/h | particion=%d | offset=%d"
              % (mensaje["ciudad"], mensaje["temperatura_c"], mensaje["viento_kmh"] or 0,
                 confirmacion.partition, confirmacion.offset))
    productor.flush()
    print("  Total publicados en el ciclo:", publicados)
    return publicados


def main():
    parser = argparse.ArgumentParser(description="Productor Kafka clima Chile (Open-Meteo)")
    parser.add_argument("--intervalo", type=int, default=60, help="segundos entre consultas")
    parser.add_argument("--ciclos", type=int, default=0, help="cantidad de ciclos (0 = infinito)")
    args = parser.parse_args()

    print("Broker:", BROKER, "| Topico:", TOPICO, "| Intervalo:", args.intervalo, "s")
    productor = crear_productor()
    total = 0
    numero = 0
    try:
        while True:
            numero += 1
            try:
                total += ejecutar_ciclo(productor, numero)
            except requests.RequestException as error:
                # si falla la api seguimos con el siguiente ciclo
                print("  Error consultando la API:", error)
            if args.ciclos and numero >= args.ciclos:
                break
            time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    finally:
        productor.flush()
        productor.close()
        print("Productor finalizado. Mensajes publicados en total:", total)


if __name__ == "__main__":
    main()
