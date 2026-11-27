"""
Procesamiento Spark - Clima de capitales regionales de Chile
============================================================

Se ejecuta DENTRO del contenedor `spark-master` (Spark 2.4.0, Scala 2.11, Java 8).

Dos modos:

  --modo streaming  (por defecto)
      Spark Structured Streaming lee el topico Kafka `clima_chile`, interpreta el JSON
      con un esquema explicito y, en cada micro-lote (foreachBatch):
        1. limpia registros inconsistentes,
        2. agrega los registros validos a /datos/eventos (JSON, capa "cruda limpia"),
        3. recalcula los indicadores sobre TODAS las observaciones guardadas,
           quedandose con la observacion MAS RECIENTE de cada ciudad (sin duplicados),
        4. escribe los resultados en /datos/indicadores/ (JSON).

  --modo batch
      Recalcula los mismos indicadores una sola vez a partir de /datos/eventos
      (corte analitico, util para verificar sin Kafka).

/datos es un volumen (bind mount) definido en docker-compose.override.yml, por lo que
los JSON SIGUEN EXISTIENDO al detener Spark, e incluso si el contenedor se recrea.

Indicadores (calculados aqui, en Spark):
  I1. Temperatura promedio nacional (C): promedio de la temperatura de la ultima
      observacion de cada ciudad.
  I2. Porcentaje de ciudades en alerta climatica (%): ciudades con al menos una
      condicion de riesgo / ciudades analizadas x 100.
      Condiciones: calor (sensacion termica >= 30 C), frio (temperatura <= 5 C),
      viento (rafagas >= 50 km/h), lluvia (precipitacion >= 1 mm en 15 min).
"""

import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "clima_chile")
# "file://" obliga a usar el disco del contenedor (el volumen /datos) y no HDFS,
# aunque la imagen tenga configurado fs.defaultFS=hdfs://namenode:8020
BASE = "file://" + os.getenv("DATOS_DIR", "/datos")
EVENTOS = BASE + "/eventos"                 # observaciones validas acumuladas (append)
INDICADORES = BASE + "/indicadores"         # resultados (resumen, por_ciudad, historico)
CHECKPOINT = BASE + "/checkpoint_clima"     # progreso de la consulta streaming (offsets)
MASTER = os.getenv("SPARK_MASTER_LOCAL", "local[2]")
TRIGGER = os.getenv("TRIGGER", "30 seconds")

# Umbrales de alerta (justificados en el informe)
UMBRAL_CALOR = 30.0     # sensacion termica C
UMBRAL_FRIO = 5.0       # temperatura C
UMBRAL_RAFAGA = 50.0    # km/h
UMBRAL_LLUVIA = 1.0     # mm

# Esquema EXPLICITO del mensaje que publica el productor
ESQUEMA = StructType([
    StructField("id_ciclo", StringType()),
    StructField("ciudad", StringType()),
    StructField("region", StringType()),
    StructField("zona", StringType()),
    StructField("orden_ns", IntegerType()),
    StructField("latitud", DoubleType()),
    StructField("longitud", DoubleType()),
    StructField("hora_observacion", StringType()),
    StructField("hora_captura", StringType()),
    StructField("temperatura_c", DoubleType()),
    StructField("sensacion_termica_c", DoubleType()),
    StructField("humedad_pct", DoubleType()),
    StructField("precipitacion_mm", DoubleType()),
    StructField("viento_kmh", DoubleType()),
    StructField("rafagas_kmh", DoubleType()),
    StructField("codigo_clima", IntegerType()),
])

# Esquema de /datos/eventos = mensaje + metadatos Kafka
ESQUEMA_EVENTOS = StructType(ESQUEMA.fields + [
    StructField("kafka_particion", IntegerType()),
    StructField("kafka_offset", StringType()),
])


def crear_spark(nombre):
    spark = (SparkSession.builder
             .master(MASTER)
             .appName(nombre)
             .config("spark.sql.session.timeZone", "America/Santiago")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def limpiar(df):
    """Tratamiento de inconsistencias: nulos, rangos fisicamente imposibles, textos vacios."""
    return (df
            .filter(F.col("ciudad").isNotNull() & (F.trim(F.col("ciudad")) != ""))
            .filter(F.col("hora_observacion").isNotNull())
            .filter(F.col("temperatura_c").isNotNull()
                    & F.col("temperatura_c").between(-40, 55))
            .filter(F.col("humedad_pct").isNull() | F.col("humedad_pct").between(0, 100))
            .filter(F.col("viento_kmh").isNull() | (F.col("viento_kmh") >= 0))
            .filter(F.col("rafagas_kmh").isNull() | (F.col("rafagas_kmh") >= 0))
            .filter(F.col("precipitacion_mm").isNull() | (F.col("precipitacion_mm") >= 0)))


def calcular_indicadores(spark, eventos, lote):
    """Recibe TODAS las observaciones validas y devuelve (resumen, por_ciudad)."""
    total_registros = eventos.count()
    # Marca temporal del corte: se calcula UNA vez en Spark y se reutiliza en todas las salidas
    fecha_corte = spark.sql(
        "SELECT date_format(current_timestamp(), 'yyyy-MM-dd HH:mm:ss') AS f").first()["f"]

    # 1) Deduplicacion: la misma ciudad aparece en cada consulta a la API.
    #    Nos quedamos con la observacion mas reciente de cada ciudad.
    ventana = Window.partitionBy("ciudad").orderBy(
        F.col("hora_observacion").desc(), F.col("hora_captura").desc())
    ultimas = (eventos
               .withColumn("rn", F.row_number().over(ventana))
               .filter(F.col("rn") == 1)
               .drop("rn"))

    # 2) Clasificacion de alertas por ciudad
    por_ciudad = (ultimas
        .withColumn("alerta_calor", (F.col("sensacion_termica_c") >= UMBRAL_CALOR).cast("int"))
        .withColumn("alerta_frio", (F.col("temperatura_c") <= UMBRAL_FRIO).cast("int"))
        .withColumn("alerta_viento", (F.coalesce(F.col("rafagas_kmh"), F.lit(0.0)) >= UMBRAL_RAFAGA).cast("int"))
        .withColumn("alerta_lluvia", (F.coalesce(F.col("precipitacion_mm"), F.lit(0.0)) >= UMBRAL_LLUVIA).cast("int"))
        .withColumn("en_alerta", F.greatest("alerta_calor", "alerta_frio", "alerta_viento", "alerta_lluvia"))
        .withColumn("tipo_alerta", F.concat_ws(", ",
            F.when(F.col("alerta_calor") == 1, F.lit("calor")),
            F.when(F.col("alerta_frio") == 1, F.lit("frio")),
            F.when(F.col("alerta_viento") == 1, F.lit("viento")),
            F.when(F.col("alerta_lluvia") == 1, F.lit("lluvia"))))
        .withColumn("tipo_alerta", F.when(F.col("tipo_alerta") == "", F.lit("sin alerta"))
                    .otherwise(F.col("tipo_alerta")))
        .withColumn("fecha_corte", F.lit(fecha_corte))
        .select("fecha_corte", "orden_ns", "ciudad", "region", "zona", "latitud", "longitud",
                "hora_observacion", "temperatura_c", "sensacion_termica_c", "humedad_pct",
                "precipitacion_mm", "viento_kmh", "rafagas_kmh", "en_alerta", "tipo_alerta")
        .orderBy("orden_ns")
        .cache())

    # 3) Indicadores agregados
    resumen = (por_ciudad.agg(
            F.count("ciudad").alias("ciudades_analizadas"),
            F.round(F.avg("temperatura_c"), 2).alias("temperatura_promedio_c"),                 # I1
            F.round(F.sum("en_alerta") * 100.0 / F.count("ciudad"), 2).alias("porcentaje_ciudades_alerta"),  # I2
            F.sum("en_alerta").alias("ciudades_en_alerta"),
            F.round(F.max("temperatura_c"), 1).alias("temperatura_maxima_c"),
            F.round(F.min("temperatura_c"), 1).alias("temperatura_minima_c"),
            F.max("hora_observacion").alias("ultima_observacion"))
        .withColumn("registros_totales", F.lit(total_registros))
        .withColumn("lote_spark", F.lit(lote))
        .withColumn("fecha_corte", F.lit(fecha_corte))
        .select("fecha_corte", "lote_spark", "ciudades_analizadas", "registros_totales",
                "temperatura_promedio_c", "porcentaje_ciudades_alerta", "ciudades_en_alerta",
                "temperatura_maxima_c", "temperatura_minima_c", "ultima_observacion")
        .cache())
    return resumen, por_ciudad


def guardar_resultados(resumen, por_ciudad):
    # Un unico archivo part-*.json por carpeta (coalesce(1)), facil de extraer y de leer
    resumen.coalesce(1).write.mode("overwrite").json(INDICADORES + "/resumen")
    por_ciudad.coalesce(1).write.mode("overwrite").json(INDICADORES + "/por_ciudad")
    # El historico se ACUMULA: una fila por recalculo -> permite ver la evolucion en Looker
    resumen.coalesce(1).write.mode("append").json(INDICADORES + "/historico")


def mostrar(resumen, por_ciudad):
    print("=== INDICADORES (calculados en Spark) ===")
    resumen.show(truncate=False)
    por_ciudad.select("ciudad", "zona", "hora_observacion", "temperatura_c",
                      "sensacion_termica_c", "rafagas_kmh", "precipitacion_mm",
                      "tipo_alerta").show(20, truncate=False)


def procesar_lote(df_lote, id_lote):
    """Se ejecuta por cada micro-lote del streaming (foreachBatch)."""
    spark = df_lote.sql_ctx.sparkSession
    df_lote.persist()  # evita volver a leer Kafka varias veces dentro del mismo lote
    recibidos = df_lote.count()
    print("\n########## Micro-lote %d | mensajes recibidos desde Kafka: %d ##########"
          % (id_lote, recibidos))
    if recibidos == 0:
        print("Micro-lote vacio: no llegaron mensajes nuevos (no es un error).")
        df_lote.unpersist()
        return
    validos = limpiar(df_lote)
    n_validos = validos.count()
    print("Registros validos: %d | descartados por inconsistencias: %d"
          % (n_validos, recibidos - n_validos))
    if n_validos > 0:
        validos.write.mode("append").json(EVENTOS)

    eventos = spark.read.schema(ESQUEMA_EVENTOS).json(EVENTOS)
    resumen, por_ciudad = calcular_indicadores(spark, eventos, id_lote)
    guardar_resultados(resumen, por_ciudad)
    mostrar(resumen, por_ciudad)
    df_lote.unpersist()
    print("JSON actualizados en", INDICADORES)


def modo_streaming():
    spark = crear_spark("Clima_Chile_Streaming")
    entrada = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .option("failOnDataLoss", "false")
               .load())
    mensajes = (entrada.select(
                    F.from_json(F.col("value").cast("string"), ESQUEMA).alias("m"),
                    F.col("partition").alias("kafka_particion"),
                    F.col("offset").cast("string").alias("kafka_offset"))
                .select("m.*", "kafka_particion", "kafka_offset"))

    consulta = (mensajes.writeStream
                .foreachBatch(procesar_lote)
                .option("checkpointLocation", CHECKPOINT)
                .trigger(processingTime=TRIGGER)
                .start())
    print("Streaming iniciado. Topico=%s | Checkpoint=%s | Trigger=%s"
          % (TOPICO, CHECKPOINT, TRIGGER))
    try:
        consulta.awaitTermination()
    except KeyboardInterrupt:
        print("Deteniendo la consulta...")
    finally:
        if consulta.isActive:
            consulta.stop()
        spark.stop()


def modo_batch():
    spark = crear_spark("Clima_Chile_Batch")
    eventos = spark.read.schema(ESQUEMA_EVENTOS).json(EVENTOS)
    resumen, por_ciudad = calcular_indicadores(spark, eventos, -1)
    guardar_resultados(resumen, por_ciudad)
    mostrar(resumen, por_ciudad)
    spark.stop()


if __name__ == "__main__":
    modo = "streaming"
    if "--modo" in sys.argv:
        modo = sys.argv[sys.argv.index("--modo") + 1]
    if modo == "batch":
        modo_batch()
    else:
        modo_streaming()
