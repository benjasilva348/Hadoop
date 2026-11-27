# Guía paso a paso — despliegue y ejecución

Orden recomendado. Cada parte indica **dónde** se ejecuta: tu PC, GitHub, la instancia EC2 o Google.

---

## Parte A — Fork y subida del proyecto (GitHub, una vez)

1. Entra a https://github.com/juliopez/Hadoop con la cuenta **GuillermoSuitt** y pulsa **Fork**. Queda `https://github.com/GuillermoSuitt/Hadoop`, que debe ser **público**.
2. Agrega Benjamín y Emilio como colaboradores: *Settings → Collaborators*.
3. Sube los archivos del proyecto al fork. Desde tu PC o Codespaces:
   ```bash
   git clone https://github.com/GuillermoSuitt/Hadoop.git
   cd Hadoop
   # copiar aquí la carpeta Examen_Final_BigData/ y el archivo docker-compose.override.yml
   git add Examen_Final_BigData docker-compose.override.yml
   git commit -m "Examen final: productor Kafka, Spark Streaming, JSON y automatización Sheets"
   git push
   ```

## Parte B — Traer el fork a la instancia EC2

Los contenedores del curso ya se crearon desde una carpeta `Hadoop` de la instancia. Conviene usar **esa misma carpeta**: si clonas el fork en otra carpeta, Docker intentará crear contenedores con los mismos nombres y chocarán.

```bash
cd ~/Hadoop                 # ajusta a la ruta real (búscala con: find ~ -name docker-compose.yml)
git status                  # si muestra cambios locales, guárdalos con: git stash
git remote set-url origin https://github.com/GuillermoSuitt/Hadoop.git
git pull origin main        # o master, según la rama del fork
ls Examen_Final_BigData docker-compose.override.yml
chmod +x Examen_Final_BigData/scripts/*.sh
```

Si en tu instancia Docker necesita `sudo`, ejecuta `export DOCKER="sudo docker"` en cada terminal antes de usar los scripts.

## Parte C — Preparar y levantar servicios (EC2)

```bash
cd ~/Hadoop/Examen_Final_BigData/scripts
./00_preparar_entorno.sh        # una vez
```

Para liberar RAM, detén lo que no se usa (NiFi, StreamSets, Hue, Zeppelin y Hive consumen mucha memoria):

```bash
docker stop nifi streamsets hue zeppelin hive-server hive-metastore hive-metastore-postgresql database 2>/dev/null
./01_levantar_servicios.sh      # recrea spark-master con /app y /datos
```

En la salida de `01` deben aparecer los volúmenes `.../Examen_Final_BigData/spark -> /app` y `.../datos -> /datos`. Espera 1–2 minutos a que Kafka arranque y luego:

```bash
./02_crear_topico.sh            # PartitionCount: 3  ReplicationFactor: 1
```

**Prueba rápida del productor** (2 ciclos):

```bash
./04_iniciar_productor.sh --ciclos 2 --intervalo 10
```

Deben aparecer 16 líneas por ciclo con `particion=` y `offset=`. Si sale `NoBrokersAvailable` o `KafkaTimeoutError`, ejecuta `export KAFKA_BOOTSTRAP_HOST=172.27.1.16:9092` y repite. Es la dirección que anuncia el broker en el `docker-compose.yml` del curso.

## Parte D — Google Sheets con cuenta de servicio (Google, una vez)

1. Entra a https://console.cloud.google.com/ y crea un proyecto, por ejemplo `bigdata-udla`.
2. En *APIs y servicios → Biblioteca*, habilita **Google Sheets API** y **Google Drive API**.
3. En *APIs y servicios → Credenciales → Crear credenciales → Cuenta de servicio*, ponle un nombre como `subida-sheets`, sin roles, y pulsa *Listo*.
4. Entra a la cuenta de servicio, ve a *Claves → Agregar clave → JSON* y se descargará un archivo.
5. Crea una hoja en Google Sheets llamada `Clima_Chile_Kafka_Spark`. Pulsa **Compartir** y agrega el correo de la cuenta de servicio (`...@...iam.gserviceaccount.com`) como **Editor**.
6. Copia el **ID** de la hoja: es la parte de la URL entre `/d/` y `/edit`.
7. Sube la clave a EC2 **fuera del repositorio**:
   ```bash
   # desde tu PC
   scp -i tu-llave.pem service_account.json ubuntu@IP_EC2:~/
   # en EC2
   mkdir -p ~/credenciales && mv ~/service_account.json ~/credenciales/ && chmod 600 ~/credenciales/service_account.json
   ```
   ⚠️ Nunca la copies dentro de `~/Hadoop`, ni la pegues en un chat o en GitHub.

## Parte E — Ejecución completa (EC2, 3 terminales)

| Terminal | Comando | Qué se ve |
|---|---|---|
| 1 | `./03_iniciar_spark_streaming.sh` | Micro-lotes con la tabla de indicadores (la primera vez descarga el conector Kafka) |
| 2 | `./04_iniciar_productor.sh` | Publicaciones con partición y offset cada 60 s |
| 3 | `export SHEET_ID=...` y luego `./05_automatizacion_sheets.sh` | "Spark generó resultados nuevos → subiendo" |

Déjalo correr unos **10–15 minutos** para tener varios puntos en el histórico. Mientras corre, toma las capturas de la **Parte G**.

Para detener: `Ctrl+C` en la terminal 2 (productor), luego en la 1 (Spark) y al final en la 3.

Después de detener:

```bash
./06_verificar_kafka.sh          # particiones, offsets y mensajes
./07_extraer_json.sh             # JSON a resultados_ejemplo/
./09_prueba_persistencia.sh      # reinicia spark-master y los JSON siguen ahí
./08_recalculo_batch.sh          # opcional: recalcula desde los JSON guardados, sin Kafka
```

## Parte F — Dashboard en Looker Studio (Google)

1. En https://lookerstudio.google.com, ve a *Crear → Informe → Google Sheets → `Clima_Chile_Kafka_Spark` → pestaña `resumen`*.
2. Agrega dos fuentes más (*Recurso → Administrar fuentes de datos → Añadir*): las pestañas `por_ciudad` e `historico`.
3. Revisa los tipos en cada fuente: los campos `*_c`, `*_pct`, `*_kmh` y `*_mm` deben ser **Número**, y `fecha_corte` debe ser **Fecha y hora**.
4. Visualizaciones:
   - **Tarjetas** (fuente `resumen`): *Temperatura promedio nacional (°C)* = `temperatura_promedio_c` (agregación *Máx.* o *Media*, porque es una sola fila); *% de ciudades en alerta* = `porcentaje_ciudades_alerta`; *Ciudades analizadas*; *Fecha de corte*.
   - **Gráfico de barras** (fuente `por_ciudad`): dimensión `ciudad`, métrica `temperatura_c`, orden por `orden_ns` ascendente (norte → sur) y desglose o color por `tipo_alerta`. Título: «Temperatura actual por capital regional (°C)».
   - **Serie temporal** (fuente `historico`): dimensión `fecha_corte`, métricas `temperatura_promedio_c` y `porcentaje_ciudades_alerta`. Título: «Evolución de los indicadores en cada recálculo de Spark».
   - Opcional: un **mapa de burbujas** con `latitud,longitud` y color por `tipo_alerta`.
5. Agrega un texto: «Fuente: Open-Meteo. Procesamiento: Kafka + Spark Structured Streaming en AWS EC2. Corte: ver fecha de corte».
6. Para la frecuencia de actualización, ve a *Recurso → Administrar fuentes → Editar → Frecuencia de actualización de datos* y elige la más corta que permita. En la demo usa *Ver → Actualizar datos*.
7. Publica: *Compartir → Gestionar el acceso → Cualquier usuario con el enlace puede ver*. Prueba el enlace en una ventana de incógnito y pégalo en el `README.md`.

## Parte G — Evidencias (capturas para `evidencias/`)

1. `01_ec2_instancia.png`: consola AWS con la instancia t2.large *En ejecución*.
2. `02_docker_ps.png`: salida de `docker ps` y volúmenes de spark-master.
3. `03_topico.png`: `02_crear_topico.sh` con 3 particiones.
4. `04_productor.png`: productor publicando, con particiones y offsets.
5. `05_spark_indicadores.png`: micro-lote de Spark con la tabla de indicadores.
6. `06_kafka_offsets.png`: salida de `06_verificar_kafka.sh`.
7. `07_json_contenedor.png`: salida de `07_extraer_json.sh`.
8. `08_persistencia.png`: salida de `09_prueba_persistencia.sh`.
9. `09_automatizacion.png`: terminal 3 subiendo a Sheets.
10. `10_sheets.png` y `11_looker.png`: la hoja y el dashboard con los mismos valores.

## Problemas frecuentes

| Síntoma | Solución |
|---|---|
| `NoBrokersAvailable` en el productor | Usa `export KAFKA_BOOTSTRAP_HOST=172.27.1.16:9092`, o espera que Kafka termine de arrancar |
| Spark tarda mucho en el primer arranque | Está descargando `spark-sql-kafka-0-10_2.11:2.4.0` desde Maven; es normal la primera vez |
| `Permission denied` en `/datos` | `sudo chmod -R 777 ~/Hadoop/Examen_Final_BigData/datos` |
| La instancia se pone lenta | Detén los contenedores que no se usan (Parte C) y revisa con `free -h` |
| Looker no muestra cambios | Usa *Ver → Actualizar datos*; el conector tiene caché |
| `SpreadsheetNotFound` | La hoja no está compartida con el correo de la cuenta de servicio, o el `SHEET_ID` está mal |
| Spark se queja del checkpoint después de cambiar el código | Detén Spark y ejecuta `sudo rm -rf ~/Hadoop/Examen_Final_BigData/datos/checkpoint_clima` |
