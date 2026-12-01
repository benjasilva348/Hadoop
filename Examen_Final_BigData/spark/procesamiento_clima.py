# Procesamiento con Spark del clima de las capitales regionales.
# Corre dentro del contenedor spark-master (Spark 2.4).
#
# streaming (por defecto): lee el topico clima_chile y en cada micro-lote limpia los
#   datos, los guarda en /datos/eventos y recalcula los indicadores.
# batch: recalcula los indicadores una vez desde /datos/eventos, sin Kafka
#   (lo usamos para comprobar que da lo mismo).
#
# I1 = temperatura promedio de las ciudades (ultima medicion de cada una)
# I2 = % de ciudades con alguna alerta (calor, frio, viento o lluvia)

import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "clima_chile")
# con file:// escribe en el disco del contenedor; sin eso intenta usar HDFS
BASE = "file://" + os.getenv("DATOS_DIR", "/datos")
EVENTOS = BASE + "/eventos"
INDICADORES = BASE + "/indicadores"
CHECKPOINT = BASE + "/checkpoint_clima"
MASTER = os.getenv("SPARK_MASTER_LOCAL", "local[2]")
TRIGGER = os.getenv("TRIGGER", "30 seconds")

# umbrales para las alertas
UMBRAL_CALOR = 30.0     # sensacion termica
UMBRAL_FRIO = 5.0
UMBRAL_RAFAGA = 50.0    # km/h
UMBRAL_LLUVIA = 1.0     # mm

# esquema del json que manda el productor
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

# lo mismo + particion y offset de kafka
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
    # saca nulos y valores que no tienen sentido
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
    total_registros = eventos.count()
    # misma hora de corte para todos los archivos
    fecha_corte = spark.sql(
        "SELECT date_format(current_timestamp(), 'yyyy-MM-dd HH:mm:ss') AS f").first()["f"]

    # cada ciudad llega muchas veces, nos quedamos con la mas reciente
    ventana = Window.partitionBy("ciudad").orderBy(
        F.col("hora_observacion").desc(), F.col("hora_captura").desc())
    ultimas = (eventos
               .withColumn("rn", F.row_number().over(ventana))
               .filter(F.col("rn") == 1)
               .drop("rn"))

    # alertas por ciudad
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

    resumen = (por_ciudad.agg(
            F.count("ciudad").alias("ciudades_analizadas"),
            F.round(F.avg("temperatura_c"), 2).alias("temperatura_promedio_c"),  # I1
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
    # coalesce(1) para que quede un solo archivo por carpeta
    resumen.coalesce(1).write.mode("overwrite").json(INDICADORES + "/resumen")
    por_ciudad.coalesce(1).write.mode("overwrite").json(INDICADORES + "/por_ciudad")
    # el historico se va acumulando (para el grafico de evolucion)
    resumen.coalesce(1).write.mode("append").json(INDICADORES + "/historico")


def mostrar(resumen, por_ciudad):
    print("=== INDICADORES (calculados en Spark) ===")
    resumen.show(truncate=False)
    por_ciudad.select("ciudad", "zona", "hora_observacion", "temperatura_c",
                      "sensacion_termica_c", "rafagas_kmh", "precipitacion_mm",
                      "tipo_alerta").show(20, truncate=False)


def procesar_lote(df_lote, id_lote):
    spark = df_lote.sql_ctx.sparkSession
    df_lote.persist()  # para no leer kafka dos veces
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
