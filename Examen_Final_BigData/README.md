# Examen Final Big Data — Monitoreo climático de las capitales regionales de Chile

**Universidad de Las Américas · Big Data · Proyecto integrador práctico · Modalidad presencial**

| Integrantes |
|---|
| Guillermo Suitt López |
| Benjamín Silva |
| Emilio Fernández |

**Repositorio:** https://github.com/benjasilva348/Hadoop

**Dashboard Looker Studio (público):** https://lookerstudio.google.com/reporting/7d9fb78d-143b-40ef-b366-92f2c9ac6596

**Informe técnico (PDF):** [docs/informe_tecnico.pdf](docs/informe_tecnico.pdf)

---

## 1. Problema y API elegida

Chile tiene condiciones climáticas muy distintas de norte a sur. En un mismo momento puede haber calor extremo en Arica y ráfagas peligrosas en Punta Arenas. El prototipo monitorea en tiempo casi real (NRT) el clima de las **16 capitales regionales**. Así se puede saber rápidamente **qué tan caluroso está el país en promedio** y **qué proporción de ciudades presenta condiciones de riesgo**.

**API: [Open-Meteo](https://open-meteo.com/)** (`https://api.open-meteo.com/v1/forecast`), distinta de las usadas en clases (USGS sismos y Citybikes):

- es pública y gratuita, y **no requiere clave**, así que no hay credenciales que proteger;
- permite pedir las 16 ciudades en **una sola petición** (responde una lista JSON, un elemento por ciudad);
- entrega condiciones actuales actualizadas cada 15 minutos: temperatura, sensación térmica, humedad, precipitación, viento y ráfagas.

## 2. Arquitectura y flujo

```mermaid
flowchart LR
    A[API Open-Meteo<br/>16 ciudades] -->|HTTP cada 60 s| B[productor_clima.py<br/>anfitrión EC2]
    B -->|clave = ciudad| C[(Kafka<br/>tópico clima_chile<br/>3 particiones)]
    C -->|Structured Streaming<br/>micro-lotes 30 s| D[procesamiento_clima.py<br/>contenedor spark-master]
    D -->|limpieza + deduplicación<br/>+ 2 indicadores| E[/JSON en volumen<br/>/datos/indicadores/]
    E -->|subir_a_sheets.py<br/>automático| F[Google Sheets]
    F --> G[Looker Studio<br/>dashboard público]
```

Todo corre en una instancia **AWS EC2 Ubuntu t2.large** (2 vCPU, 8 GB RAM) con la infraestructura Docker del repositorio oficial. Solo se levantan los contenedores necesarios: `zookeeper`, `kafka`, `spark-master` y `spark-worker`.

## 3. Indicadores (calculados en Spark)

Antes de calcular, Spark **deduplica**: como la API se consulta cada minuto, una misma ciudad aparece muchas veces. Por eso se usa solo **la observación más reciente de cada ciudad** (`row_number()` sobre una ventana por `ciudad`, ordenada por `hora_observacion` y `hora_captura` descendentes).

| # | Indicador | Cálculo en Spark | Interpretación |
|---|---|---|---|
| I1 | **Temperatura promedio nacional (°C)** | `avg(temperatura_c)` de la última observación de cada ciudad | Nivel térmico general del país en el corte |
| I2 | **Porcentaje de ciudades en alerta (%)** | `sum(en_alerta) / count(ciudad) × 100` | Proporción del país con condiciones de riesgo |

Una ciudad está **en alerta** si cumple al menos una condición:

| Alerta | Condición |
|---|---|
| calor | sensación térmica ≥ 30 °C |
| frío | temperatura ≤ 5 °C |
| viento | ráfagas ≥ 50 km/h |
| lluvia | precipitación ≥ 1 mm (15 min) |

Además se calculan: ciudades analizadas, ciudades en alerta, temperatura máxima y mínima, registros totales y la fecha de corte.

## 4. Estructura del repositorio

```
Hadoop/                                  (fork del repositorio oficial)
├── docker-compose.yml                   (original del curso, sin cambios)
├── docker-compose.override.yml          (NUEVO: volúmenes /app y /datos en spark-master)
└── Examen_Final_BigData/
    ├── README.md
    ├── requirements.txt                 (bibliotecas del anfitrión)
    ├── productor/productor_clima.py     (API → Kafka)
    ├── spark/procesamiento_clima.py     (Kafka → Spark Streaming → indicadores → JSON)
    ├── automatizacion/subir_a_sheets.py (JSON → Google Sheets, automático)
    ├── scripts/                         (00 a 09: preparación, ejecución y verificación)
    ├── datos/                           (volumen persistente; no se sube a GitHub)
    ├── resultados_ejemplo/              (JSON reales extraídos del contenedor)
    ├── evidencias/                      (capturas de pantalla)
    └── docs/                            (informe PDF y guías)
```

## 5. Ejecución

La guía detallada paso a paso está en [docs/guia_despliegue_ec2.md](docs/guia_despliegue_ec2.md). Resumen, en la instancia EC2 y desde la carpeta `Examen_Final_BigData/scripts`:

```bash
./00_preparar_entorno.sh          # una vez: entorno virtual Python (requests, kafka-python, gspread)
./01_levantar_servicios.sh        # zookeeper, kafka, spark-master (con volúmenes), spark-worker
./02_crear_topico.sh              # tópico clima_chile, 3 particiones, replicación 1

./03_iniciar_spark_streaming.sh   # TERMINAL 1: Spark Structured Streaming (Ctrl+C para detener)
./04_iniciar_productor.sh         # TERMINAL 2: productor, consulta cada 60 s
export SHEET_ID="..."             # TERMINAL 3
./05_automatizacion_sheets.sh     # sube los JSON a Google Sheets cada vez que Spark los actualiza

./06_verificar_kafka.sh           # evidencia: particiones, offsets y mensajes
./07_extraer_json.sh              # copia los JSON desde el contenedor a resultados_ejemplo/
./09_prueba_persistencia.sh       # reinicia spark-master y comprueba que los JSON siguen ahí
```

## 6. Resultados JSON y persistencia

| Ruta en el contenedor `spark-master` | Ruta en EC2 | Contenido | Escritura |
|---|---|---|---|
| `/datos/eventos/` | `Examen_Final_BigData/datos/eventos/` | Observaciones válidas recibidas desde Kafka, con partición y offset | append |
| `/datos/indicadores/resumen/` | `.../datos/indicadores/resumen/` | 1 fila: los 2 indicadores y métricas del corte | overwrite |
| `/datos/indicadores/por_ciudad/` | `.../datos/indicadores/por_ciudad/` | 16 filas: última observación y alerta por ciudad | overwrite |
| `/datos/indicadores/historico/` | `.../datos/indicadores/historico/` | 1 fila por recálculo, para ver la evolución | append |
| `/datos/checkpoint_clima/` | `.../datos/checkpoint_clima/` | Checkpoint de Structured Streaming (offsets y commits) | Spark |

`/datos` es un **bind mount** definido en `docker-compose.override.yml`. Los archivos quedan en el disco de la instancia EC2, por lo que **se conservan al detener Spark, al reiniciar y al recrear el contenedor**. Ejemplos reales: [resultados_ejemplo/](resultados_ejemplo/).

## 7. Automatización Google Sheets → Looker Studio

`subir_a_sheets.py --vigilar 30` revisa cada 30 s la fecha de los archivos `_SUCCESS` que escribe Spark. Cuando cambian, lee los `part-*.json` y reemplaza las pestañas `resumen`, `por_ciudad` e `historico` de la hoja mediante la **Google Sheets API**, usando una cuenta de servicio. Looker Studio usa esa hoja como fuente; los cambios se ven al pulsar *Actualizar datos* o al cumplirse la frecuencia de actualización del conector. El script **no calcula nada**: solo traslada lo que calculó Spark.

## 8. Verificación

Último corte del 28-11-2026: `resumen.json` es el lote 12 (20:41:01). La última subida automática a Sheets y Looker fue el lote 11 (20:40:01), justo antes de detener la automatización. Los valores son idénticos porque los ciclos cayeron en la misma actualización de la API.

| Comprobación | Spark (consola) | resumen.json | Google Sheets | Looker |
|---|---|---|---|---|
| Temperatura promedio (°C) | 19,89 | 19.89 | 19,89 | 19,89 |
| % ciudades en alerta | 6,25 | 6.25 | 6,25 | 6,25 |
| Ciudades analizadas | 16 | 16 | 16 | 16 |

Otras verificaciones:
- **Deduplicación:** 240 registros acumulados se reducen a 16 ciudades.
- **Persistencia:** el mismo `resumen` (287 bytes) antes y después de `docker restart spark-master`.
- **Recálculo:** el modo batch dio los mismos valores que el último micro-lote.
- **Kafka:** offsets finales por partición 6 / 18 / 8 en la prueba inicial de 32 mensajes.

Las evidencias (capturas) están en [evidencias/](evidencias/):

| Archivo | Muestra |
|---|---|
| `02_docker_ps.png` | Contenedores activos y volúmenes `/app` y `/datos` |
| `03_topico.png` | Tópico `clima_chile`: 3 particiones, replicación 1 |
| `04_productor.png` | Productor publicando con partición y offset |
| `05_spark_indicadores.png` | Micro-lote de Spark con los indicadores |
| `06_kafka_offsets.png` | Offsets por partición y mensajes en Kafka |
| `07_json_contenedor.png` | JSON dentro del contenedor y extracción con `docker cp` |
| `08_persistencia.png` | JSON antes y después de reiniciar `spark-master` |
| `09_automatizacion.png` | Subidas automáticas a Google Sheets |
| `10_sheets.png` | Pestaña `resumen` en Google Sheets |
| `11_looker.png` | Dashboard publicado |
| `12_recalculo_batch.png` | Recálculo batch con resultados idénticos |
| `etapa6_tres_terminales.png` | Spark, productor y automatización corriendo a la vez |

## 9. Seguridad

No se publican contraseñas, tokens, claves `.pem` ni credenciales de AWS o Google. El archivo de la cuenta de servicio vive **fuera del repositorio** (`~/credenciales/`) y además está excluido en `.gitignore`.
