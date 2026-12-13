# Misión de Refuerzo: Cuarentena de Datos, Enriquecimiento Stream-Static y Optimización de Joins en Spark SQL

**Módulo:** 5075 – Big Data Aplicado (IABD – RD 279/2021)  
**Autor:** Adrián Chao Béjar  y Carlos Álvarez Domínguez
**Repositorio:** `5075-lab-spark-sql-Adrian-Chao-Bejar`  

---

## E1 (Cuarentena y KPI de integridad)

Para evitar la pérdida de trazabilidad sobre registros corruptos o manipulados en la capa de ingesta, se implementó el script `sql/auditoria_calidad.sql`, que aísla en HDFS (`/datos/cuarentena/batch_rechazados/`) los registros defectuosos (`temperatura_c IS NULL OR retraso_min < 0`) etiquetándolos mediante `CASE WHEN` según su causa (`TEMP_NULA`, `RETRASO_NEGATIVO` o `MULTIPLE`) y calcula el KPI global de integridad del lote.

* **Resultados obtenidos sobre el lote de 500 registros:**
  * **Registros válidos:** 450 (`90.00 %` de integridad).
  * **Registros aislados en cuarentena:** 50 (`29` por `TEMP_NULA`, `20` por `RETRASO_NEGATIVO` y `1` por `MULTIPLE`).
  * **Materialización en HDFS:** Fichero columnar Parquet (`part-00000-...snappy.parquet`, 4.123 bytes) y marcador `_SUCCESS` en `/datos/cuarentena/batch_rechazados/`.

![Evidencia E1: Cuarentena en HDFS y KPI de integridad](evidencias/E1_Cuarentena_y_KPI_de_integridad.png)

---

## E2 (Enriquecimiento Stream-Static)

Mediante el patrón híbrido (`createOrReplaceTempView` + `spark.sql()`) implementado en `src/streaming_enriquecido_sql.py`, se cruzó en tiempo real el flujo de alertas térmicas desde Apache Kafka (`telemetria-sensores`, con filtro `temperatura_c > 8.0`) contra la dimensión estática en Parquet (`hdfs://namenode:9000/datos/curated/resumen_rutas/`) usando un `LEFT JOIN` por `id_ruta`.

* **Validación funcional en la capa enriquecida (`/datos/alertas_enriquecidas/`):**
  * **Enriquecimiento histórico:** Para rutas catalogadas (`RUTA-O02`, `RUTA-N02`, `RUTA-S02`) se incorporan su `zona` y `temp_media_c`, calculando `desviacion_c` (`ROUND(temperatura_c - temp_media_c, 2)`).
  * **Clasificación de severidad:** El envío `ENV-2003` con `13.4 °C` (`>= 12.0 °C`) se clasifica automáticamente como `CRITICA`, mientras que los envíos entre `8.0 °C` y `12.0 °C` se etiquetan como `ALTA`.
  * **Resiliencia ante rutas no catalogadas:** El envío `ENV-2005` asociado a `RUTA-X99` (inexistente en el catálogo estático) no se pierde gracias al `LEFT JOIN`; conserva su alerta (`ALTA`) asignando `NULL` a `zona`, `temp_media_c` y `desviacion_c`.

![Evidencia E2: Consulta de alertas enriquecidas en HDFS](evidencias/E2_Enriquecimiento_Stream_Static.png)

---

## E3 (Auditoría de Join y Shuffle)

### Extracto del Plan Físico de Catalyst (`EXPLAIN EXTENDED`)

Al auditar la ejecución mediante `query.explain(True)`, se confirma que Catalyst aplica *Predicate Pushdown* (`IsNotNull(id_ruta)`), *Column Pruning* (leyendo únicamente `id_ruta`, `temp_media_c` y `zona` del fichero Parquet) y resuelve el cruce mediante **`BroadcastHashJoin`** sin introducir operadores de *shuffle* sobre el flujo de Kafka:

```text
== Physical Plan ==
*(2) Project [id_envio#35, id_ruta#36, zona#4, temperatura_c#37, temp_media_c#3, round((temperatura_c#37 - temp_media_c#3), 2) AS desviacion_c#55, CASE WHEN (temperatura_c#37 >= 12.0) THEN CRITICA ELSE ALTA END AS nivel_alerta#56, marca_tiempo#38]
+- *(2) BroadcastHashJoin [id_ruta#36], [id_ruta#0], LeftOuter, BuildRight, false
   :- *(2) Project [datos#39.id_envio AS id_envio#35, datos#39.id_ruta AS id_ruta#36, datos#39.temperatura_c AS temperatura_c#37, datos#39.marca_tiempo AS marca_tiempo#38]
   :  +- Project [from_json(StructField(id_envio,StringType,true), StructField(id_ruta,StringType,true), StructField(temperatura_c,DoubleType,true), StructField(marca_tiempo,TimestampType,true), cast(value#22 as string), Some(Etc/UTC)) AS datos#39]
   :     +- Filter (isnotnull(value#22) AND (from_json(StructField(temperatura_c,DoubleType,true), cast(value#22 as string), Some(Etc/UTC)).temperatura_c > 8.0))
   :        +- MicroBatchScan[key#21, value#22, topic#23, partition#24, offset#25L, timestamp#26, timestampType#27] class org.apache.spark.sql.kafka010.KafkaSourceProvider$KafkaScan
   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=49]
      +- *(1) Filter isnotnull(id_ruta#0)
         +- *(1) ColumnarToRow
            +- FileScan parquet [id_ruta#0,temp_media_c#3,zona#4] Batched: true, DataFilters: [isnotnull(id_ruta#0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[hdfs://namenode:9000/datos/curated/resumen_rutas], PartitionFilters: [], PushedFilters: [IsNotNull(id_ruta)], ReadSchema: struct<id_ruta:string,temp_media_c:double>
```

### Cuestiones técnicas de optimización

-¿Ha aplicado Catalyst un BroadcastHashJoin automáticamente sobre catalogo_rutas? 

BroadcastHashJoin se ejecuta automaticamente al leer una telemetria de catalogo_rutas, pero se debe especificar en el código optimizando el JOIN convencional con el uso de este método:

```python
df_cruzado = df_alertas.join(
    F.broadcast(df_catalogo),
    on="id_ruta",
    how="left"
)
df_cruzado.createOrReplaceTempView("alertas_cruzadas")
```

-¿Por qué es preferible frente a un SortMergeJoin en un entorno de streaming?.

Es mas preferible usar BroadcastHashJoin en un entorno de streaming comparado con SortMergeJoin debido a que el `SortMergeJoin` exige aplicar una operación de *shuffle* (`Exchange hashpartitioning`) y ordenación global (`Sort`) sobre ambos lados del cruce en cada micro-lote para co-localizar las claves `id_ruta` en los mismos *executors*. En *Structured Streaming*, este movimiento continuo de datos por red y volcado a disco introduce una alta latencia de sincronización entre etapas y penaliza el rendimiento de los micro-lotes. Por el contrario, `BroadcastHashJoin` serializa la tabla estática pequeña (`resumen_rutas`, 6,7 KiB en disco) una sola vez mediante `BroadcastExchange`, construye una tabla *hash* en la memoria de cada *executor* (`HashedRelation`) y permite que cada partición de Kafka cruce los eventos localmente en $O(1)$ sin redistribuir el flujo por red.

### Auditoría en Spark Web UI (`http://localhost:4040`) y comparativa frente a la práctica anterior

En el grafo DAG de la Spark Web UI se verifica cómo la rama de lectura de Parquet (`Scan parquet`, 5 ficheros / 13 filas) pasa por `BroadcastExchange` e inyecta directamente la tabla difundida en el nodo `BroadcastHashJoin` dentro de `WholeStageCodegen (2)` junto a `MicroBatchScan`, sin ningún nodo `Exchange` de *shuffle* sobre los eventos de Kafka.

![Evidencia E3: DAG Visualization con BroadcastHashJoin en Spark Web UI](evidencias/evidencia_4.png)

Comparando las métricas de ejecución frente a la práctica de la semana pasada (consultas *batch* con `GROUP BY` y `ORDER BY`):

| Métrica auditada | Práctica semana pasada (Batch con `GROUP BY` / `ORDER BY`) | Práctica actual (Streaming con `BroadcastHashJoin`) |
| :--- | :--- | :--- |
| **Volumen de Shuffle Read / Write** | **Activo (`1.4 KiB / 13 records`):** El operador `Exchange hashpartitioning` obligaba a escribir resultados intermedios (`Shuffle Write`) y leerlos por red en otra etapa (`Shuffle Read`) mediante `AQEShuffleRead`. | **Nulo en el stream (`0 B`):** No existe intercambio de eventos de streaming entre *executors*; únicamente se difunde en memoria la dimensión estática (`BroadcastExchange`, `6.7 KiB` leídos en Parquet). |
| **Número de Stages** | **Múltiples Stages dependientes:** Cada operación de agrupación u ordenación dividía el *Job* en etapas secuenciales separadas por barreras de *shuffle*. | **1 Stage de procesamiento por micro-lote** (`WholeStageCodegen (2)`), más un único *Stage* inicial ligero (`WholeStageCodegen (1)`) para leer y difundir la tabla estática. |

---

## Referencias (Estilo IEEE)

[1] España, «Real Decreto 279/2021, de 20 de abril, por el que se establece el Curso de especialización en Inteligencia Artificial y Big Data y se fijan los aspectos básicos del currículo», *Boletín Oficial del Estado*, núm. 107, pp. 53463–53495, 5 de mayo de 2021. [En línea]. Disponible: https://www.boe.es/eli/es/rd/2021/04/20/279  
[2] Apache Software Foundation, «Spark SQL, DataFrames and Datasets Guide: Performance Tuning», *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html  
[3] Apache Software Foundation, «Structured Streaming Programming Guide: Stream-static Joins», *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/streaming/index.html  
[4] Apache Software Foundation, «Web UI Monitoring and Instrumentation», *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html  