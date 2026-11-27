# Guion de la presentación en vivo (10 minutos)

**Antes de presentar (unos 20 min antes):** enciende EC2, ejecuta `01_levantar_servicios.sh`, deja Spark (terminal 1) y la automatización (terminal 3) corriendo, y abre el dashboard y la hoja en el navegador. El productor se inicia **en vivo**.

| Tiempo | Quién | Qué mostrar | Qué decir (idea clave) |
|---|---|---|---|
| 0:00–2:00 | Integrante 1 | Consola AWS con la instancia t2.large; `docker ps`; `docker inspect` con los volúmenes; `02_crear_topico.sh --describe` | "Desplegamos el fork del curso en EC2 y levantamos solo Kafka, Zookeeper y Spark para ahorrar RAM. Agregamos un override que monta `/datos` en el disco de la instancia." |
| 2:00–5:00 | Integrante 2 | Terminal 2: `./04_iniciar_productor.sh` (partición y offset). Terminal 1: llega un micro-lote con la tabla de indicadores | "Una sola petición a Open-Meteo trae 16 ciudades. Cada ciudad es un mensaje con clave = ciudad, por eso cae siempre en la misma partición. Spark lee con un esquema explícito, limpia y deduplica quedándose con la última observación por ciudad, y calcula I1 e I2." |
| 5:00–7:00 | Integrante 3 | `./07_extraer_json.sh` (JSON dentro del contenedor); `cat` de `resumen.json` | "Spark escribe JSON en `/datos`. Es un volumen, así que si detenemos Spark o reiniciamos el contenedor los archivos siguen ahí." (Si sobra tiempo, mostrar `09_prueba_persistencia.sh`.) |
| 7:00–9:00 | Integrante 3 | Terminal 3 detecta resultados nuevos y sube; refrescar Sheets; en Looker, *Ver → Actualizar datos*; mostrar tarjetas, barras y serie temporal | "La subida es automática con la API de Google Sheets. Looker solo visualiza: no calcula nada." |
| 9:00–10:00 | Integrante 1 | Comparar el mismo número en la consola de Spark, el JSON, Sheets y Looker | "Los cuatro coinciden. Limitación: Looker tiene caché, así que el dashboard no es tiempo real, y la API entrega datos cada 15 minutos, así que consultas seguidas pueden repetir valores. Por eso deduplicamos." |

## Preguntas probables del profesor (prepararlas)

1. **¿Por qué la clave del mensaje es la ciudad?** Kafka asigna la partición con un hash de la clave. Así todas las observaciones de una ciudad quedan ordenadas en la misma partición.
2. **¿Qué guarda el checkpoint?** Los offsets procesados (`offsets/`) y los lotes confirmados (`commits/`). Al reiniciar, Spark continúa desde donde quedó. **No elimina duplicados de negocio**; eso lo hace la ventana `row_number`.
3. **¿Por qué `foreachBatch`?** Porque en cada micro-lote necesitamos guardar eventos y recalcular indicadores sobre todo lo acumulado, escribiendo JSON con `overwrite`. Eso no se puede con un sink de streaming normal.
4. **¿Qué pasa si la API falla?** El productor captura la excepción y reintenta en el próximo ciclo, sin caerse. Spark descarta registros nulos o con valores fuera de rango.
5. **¿Por qué 3 particiones y replicación 1?** Las 3 particiones permiten paralelismo. Hay un solo broker, así que no se puede replicar más.
6. **¿Por qué los JSON se conservan?** `/datos` es un bind mount al disco de EC2, definido en `docker-compose.override.yml`.
7. **¿Dónde se ve que los cálculos son de Spark?** En `spark/procesamiento_clima.py` (`calcular_indicadores`) y en la tabla que imprime cada micro-lote. El script de Sheets solo copia valores.
