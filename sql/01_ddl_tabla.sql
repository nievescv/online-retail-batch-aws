-- ============================================================
--  Online Retail II · Pipeline batch en AWS
--  Base de datos y tabla externa sobre la zona processed/ del Data Lake
--  Motor: Amazon Athena (Presto) · Formato: Parquet + Snappy
-- ============================================================

CREATE DATABASE IF NOT EXISTS retail_analytics;

-- Tabla externa: no mueve ni copia datos, solo proyecta un esquema
-- sobre los Parquet que escribió AWS Glue en S3 (schema-on-read).
-- Los tipos deben coincidir con los que infirió Spark:
--   quantity  -> bigint
--   price     -> double
--   customer_id -> bigint
CREATE EXTERNAL TABLE IF NOT EXISTS retail_analytics.ventas_limpias (
  `invoice`     string,
  `stockcode`   string,
  `description` string,
  `quantity`    bigint,
  `invoicedate` string,
  `price`       double,
  `customer_id` bigint,
  `country`     string
)
STORED AS PARQUET
LOCATION 's3://uax-reto-batch-nieves/processed/'
TBLPROPERTIES ("parquet.compress" = "SNAPPY");
