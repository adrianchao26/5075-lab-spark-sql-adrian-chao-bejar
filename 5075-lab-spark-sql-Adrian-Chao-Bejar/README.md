#Laboratorio de pruebas Apache Spark SQL 

El proyecto crea un entorno de Spark para observar como funciona el procesamiento *batch* de telemetría logística en HDFS y la detección de alertas en streaming desde Apache Kafka.

##Estructura del proyecto

```text
5075-lab-spark-sql-Adrian-Chao-Bejar/
├── docs/
│   └── informe_evidencias.pdf
├── sql/
│   └── etl_logistica.sql
├── src/
│   └── streaming_alertas_sql.py
├── .gitignore
├── docker-compose.yml
└── README.md
```

##Instrucciones de ejecución

* **Programas requerido:** Docker Desktop (con soporte WSL2 activo), Visual Studio Code y terminal **PowerShell**.
* **Puertos requeridos:** 4040:4040

## 1. Fase 0: Despliegue de Infraestructura e Ingesta en HDFS

### 1.1. Levantar los contenedores del clúster
En la raiz del proyecto

```powershell
docker compose up -d --build
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Comprobación del estado de las interfaces
* **HDFS NameNode UI:** `http://localhost:9870` 
* **Spark Master UI:** `http://localhost:8080` 

### 1.2. Crear directorios en HDFS y asignar permisos
Se crean las rutas de las capas Bronce, Plata y Oro; salida de *streaming* y *checkpoints*, otorgando permisos de escritura al usuario interno `spark`:

```powershell
docker exec bigdata-namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec bigdata-namenode hdfs dfs -chmod -R 777 /datos /checkpoints
```

### 1.3. Ingesta inicial del dataset CSV en HDFS
Copia el fichero `telemetria_envios.csv` al contenedor NameNode y súbelo a la capa Bronce:

```powershell
docker cp C:\ruta\a\telemetria_envios.csv bigdata-namenode:/tmp/telemetria_envios.csv
docker exec bigdata-namenode hdfs dfs -put /tmp/telemetria_envios.csv /datos/raw/
docker exec bigdata-namenode hdfs dfs -ls /datos/raw/
```

---

## 2. Fase 1: Pipeline Batch (100% Spark SQL)

### 2.1. Ejecutar el script ETL en Spark SQL
Copia `sql/etl_logistica.sql` al contenedor maestro y ejecútalo contra el clúster Spark:

```powershell
docker cp sql/etl_logistica.sql bigdata-spark-master:/tmp/etl_logistica.sql
docker exec bigdata-spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /tmp/etl_logistica.sql
```

### 2.2. Verificar particiones Parquet en HDFS

```powershell
docker exec bigdata-namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

---

## 3. Fase 2: Streaming Híbrido desde Kafka (`spark.sql()`)

### 3.1. Crear el topic en Apache Kafka

```powershell
docker exec bigdata-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-sensores --partitions 3 --replication-factor 1
docker exec bigdata-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic telemetria-sensores
```

### 3.2. Lanzar la aplicación de Structured Streaming
Copia `src/streaming_alertas_sql.py` al contenedor y ejecútalo con `spark-submit` incluyendo el conector oficial de Kafka para Spark 3.5.0:

```powershell
docker cp src/streaming_alertas_sql.py bigdata-spark-master:/tmp/streaming_alertas_sql.py

docker exec -it bigdata-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
  /tmp/streaming_alertas_sql.py
```

### 3.3. Emitir eventos JSON de prueba
En una segunda terminal PowerShell, inicia el productor de consola de Kafka:

```powershell
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores
```

Introduce los 6 eventos iniciales uno a uno (3 temperaturas normales y 3 alertas $> 8,0\ ^\circ\text{C}$):

```json
{"id_envio": "ENV-1001", "id_ruta": "RUTA-SUR-01", "temperatura_c": 4.2, "marca_tiempo": "2026-12-01T10:00:00Z"}
{"id_envio": "ENV-1002", "id_ruta": "RUTA-NORTE-02", "temperatura_c": 9.5, "marca_tiempo": "2026-12-01T10:00:05Z"}
{"id_envio": "ENV-1003", "id_ruta": "RUTA-CENTRO-01", "temperatura_c": 6.8, "marca_tiempo": "2026-12-01T10:00:10Z"}
{"id_envio": "ENV-1004", "id_ruta": "RUTA-LEVANTE-03", "temperatura_c": 11.3, "marca_tiempo": "2026-12-01T10:00:15Z"}
{"id_envio": "ENV-1005", "id_ruta": "RUTA-SUR-01", "temperatura_c": 8.0, "marca_tiempo": "2026-12-01T10:00:20Z"}
{"id_envio": "ENV-1006", "id_ruta": "RUTA-NORTE-02", "temperatura_c": 8.4, "marca_tiempo": "2026-12-01T10:00:25Z"}
```

### 3.4. Prueba de resiliencia y verificación de checkpoints
1. Detén el proceso `spark-submit` con `Ctrl + C`.
2. Envía 2 nuevas alertas críticas desde el productor de Kafka:

```json
{"id_envio": "ENV-1007", "id_ruta": "RUTA-SUR-01", "temperatura_c": 10.1, "marca_tiempo": "2026-12-01T10:05:00Z"}
{"id_envio": "ENV-1008", "id_ruta": "RUTA-CENTRO-01", "temperatura_c": 12.6, "marca_tiempo": "2026-12-01T10:05:10Z"}
```

3. Relanza el comando `spark-submit` del paso **3.2**, espera 15 segundos y comprueba la persistencia en HDFS sin duplicados:

```powershell
docker exec bigdata-namenode hdfs dfs -ls -R /datos/alertas_termicas/
docker exec bigdata-namenode hdfs dfs -ls -R /checkpoints/alertas_termicas/
```

---

## 4. Fase 3: Auditoría en Spark Web UI y Parada del Entorno

### 4.1. Inspección del DAG, Stages y Executors
Para mantener activo el puerto `4040` (`http://localhost:4040`) y auditar el plan físico del flujo *batch*, ejecuta el script SQL en modo interactivo (`-i`):

```powershell
docker exec -it bigdata-spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -i /tmp/etl_logistica.sql
```

### 4.2. Detener la infraestructura Docker
Para apagar los contenedores conservando los volúmenes de datos:

```powershell
docker compose down
```

##Conclusiones técnicas

*Apache Spark* es una gran herramienta para integrar el almacenamiento distribuido y la lectura de eventos en tiempo real en una misma interfaz.
En batch al usar *Catalyst* junto al almacenamiento *Parquet* reduce de forma significativa la latencia de lecturas y trafico en la red. 
Por su parte, el *Structured Streaming* cambia el topic de kafka en una tabla lógica ilimitada donde cada particion del broker se mapea en una partición de Spark.
Junto a esto, los registros de offsets mediante checkpoints y una semantica de exactly-once nos permiten recuperar eventos pendientes tras una caida sin perdidas ni duplicados.
Por ultimo, la Spark Web UI nos proporciona una vista detallada con tablas de tiempo sobre los eventos de nuestra aplicación, genera diagramas DAG en cada etapa que muestra todas las operaciones que ha realizado en orden y muestra la información general de cada Executor.