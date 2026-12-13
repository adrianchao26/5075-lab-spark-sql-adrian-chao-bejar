from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("AlertasTermicasCadenaFrio")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Lectura desde Apache Kafka
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "earliest")
        .load()
    )

    # Registro de vista temporal para delegar toda la lógica a Spark SQL
    df_kafka.createOrReplaceTempView("kafka_raw")

    # JSON con esquema explícito y filtrado de alertas 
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

    # Persistencia tolerante a fallos en HDFS en formato Parquet
    query = (
        df_alertas.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
        .trigger(processingTime="10 seconds")   
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()