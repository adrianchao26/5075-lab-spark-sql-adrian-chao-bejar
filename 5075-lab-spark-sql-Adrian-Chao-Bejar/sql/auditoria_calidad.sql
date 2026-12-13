-- Cogemos el registro de telemetria_envios
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

-- Crea el parquet de los registros rechazados con sus motivos
CREATE TABLE IF NOT EXISTS cuarentena_batch
USING parquet
LOCATION 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
AS
SELECT
  *,
  CASE
    WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
    WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
  END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL
   OR retraso_min < 0;

-- Consulta de integridad de los datos
SELECT
  COUNT(*) AS total_registros,
  SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) AS registros_validos,
  SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1 ELSE 0 END) AS registros_cuarentena,
  ROUND(
    (SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) * 100.0) / COUNT(*),
    2
  ) AS porcentaje_integridad
FROM telemetria_raw;

-- Comprobacion de la tabla en cuarentena
SELECT
  motivo_rechazo,
  COUNT(*) AS total_rechazados
FROM cuarentena_batch
GROUP BY motivo_rechazo;