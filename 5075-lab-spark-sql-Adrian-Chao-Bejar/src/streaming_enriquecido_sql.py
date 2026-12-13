import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("AlertasTermicasEnriquecidasSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Carga estática en Parquet seleccionando solo las columnas necesarias (Reglas 2.3 y 2.5)
    df_catalogo = (
        spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
        .select("id_ruta", "zona", "temp_media_c")
    )

    # 2. Lectura continua desde Apache Kafka
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "latest")
        .load()
    )
    df_kafka.createOrReplaceTempView("kafka_raw")

    # 3. Parseo JSON con esquema explícito y filtrado en Spark SQL (Reglas 2.1 y 2.4)
    df_alertas = spark.sql("""
        WITH eventos_parseados AS (
            SELECT
                from_json(
                    CAST(value AS STRING),
                    'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
                ) AS datos
            FROM kafka_raw
        )
        SELECT
            datos.id_envio AS id_envio,
            datos.id_ruta AS id_ruta,
            datos.temperatura_c AS temperatura_c,
            datos.marca_tiempo AS marca_tiempo
        FROM eventos_parseados
        WHERE datos.temperatura_c > 8.0
    """)

    # 4. Cruce Stream-Static optimizado con F.broadcast() por la clave común 'id_ruta' (Regla 2.6 y Ejemplo 3)
    df_cruzado = df_alertas.join(
        F.broadcast(df_catalogo),
        on="id_ruta",
        how="left"
    )
    df_cruzado.createOrReplaceTempView("alertas_cruzadas")

    # 5. Cálculo de desviación térmica y clasificación de severidad en Spark SQL
    df_enriquecido = spark.sql("""
        SELECT
            id_envio,
            id_ruta,
            zona,
            temperatura_c,
            temp_media_c,
            ROUND(temperatura_c - temp_media_c, 2) AS desviacion_c,
            CASE
                WHEN temperatura_c >= 12.0 THEN 'CRITICA'
                ELSE 'ALTA'
            END AS nivel_alerta,
            marca_tiempo
        FROM alertas_cruzadas
    """)


    # 6. Persistencia tolerante a fallos en HDFS en formato Parquet
    query = (
        df_enriquecido.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # 7. Auditoría del plan físico ya compilado tras iniciar el stream (Regla 2.10)
    time.sleep(12)
    query.explain(True)
    query.awaitTermination()


if __name__ == "__main__":
    main()