-- Cargamos la vista temporal desde el archivo CSV en HDFS
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

-- Inspeccionamos el plan de ejecución de Catalyst
EXPLAIN EXTENDED
SELECT
  id_ruta,
  zona,
  COUNT(id_envio) AS total_envios,
  ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- Creamos la nueva tabla en formato Parquet particionada por zona
CREATE TABLE IF NOT EXISTS resumen_rutas
USING parquet
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
  id_ruta,
  zona,
  COUNT(id_envio) AS total_envios,
  ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- Consultamos la tabla materializada
SELECT id_ruta, zona, total_envios, retraso_medio_min, temp_media_c
FROM resumen_rutas
ORDER BY retraso_medio_min DESC
LIMIT 10;
