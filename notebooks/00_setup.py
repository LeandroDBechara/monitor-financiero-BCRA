# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG bcra;
# MAGIC
# MAGIC -- Esquemas por capa
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Datos crudos de las APIs del BCRA';
# MAGIC CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Datos limpios y normalizados';
# MAGIC CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Tablas analíticas y KPIs';
# MAGIC CREATE SCHEMA IF NOT EXISTS ops    COMMENT 'Control y calidad del pipeline';
# MAGIC
# MAGIC -- Volumen para guardar los JSON originales
# MAGIC CREATE VOLUME IF NOT EXISTS bronze.raw_files
# MAGIC   COMMENT 'Respuestas JSON crudas de la API del BCRA';
# MAGIC
# MAGIC -- Bronze: una tabla por endpoint, con el JSON completo y metadatos de carga
# MAGIC CREATE TABLE IF NOT EXISTS bronze.monetarias_variables_raw (
# MAGIC   payload      STRING    COMMENT 'JSON crudo de la respuesta',
# MAGIC   endpoint     STRING,
# MAGIC   ingest_ts    TIMESTAMP,
# MAGIC   batch_id     STRING
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS bronze.monetarias_datos_raw      LIKE bronze.monetarias_variables_raw;
# MAGIC CREATE TABLE IF NOT EXISTS bronze.cambiarias_monedas_raw    LIKE bronze.monetarias_variables_raw;
# MAGIC CREATE TABLE IF NOT EXISTS bronze.cambiarias_cotizaciones_raw LIKE bronze.monetarias_variables_raw;
# MAGIC CREATE TABLE IF NOT EXISTS bronze.transparencia_raw         LIKE bronze.monetarias_variables_raw;
# MAGIC
# MAGIC -- Ops: registro de cada ejecución
# MAGIC CREATE TABLE IF NOT EXISTS ops.ingest_log (
# MAGIC   batch_id     STRING,
# MAGIC   endpoint     STRING,
# MAGIC   params       STRING,
# MAGIC   status       STRING    COMMENT 'ok | error',
# MAGIC   rows_loaded  BIGINT,
# MAGIC   error_msg    STRING,
# MAGIC   started_at   TIMESTAMP,
# MAGIC   finished_at  TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

filas = [
    (1248, "Base monetaria",                         "Liquidez"),
    (1244, "Reservas internacionales",               "Liquidez"),
    (1369, "Depósitos totales (pesos)",              "Depósitos"),
    (1414, "Depósitos totales (USD)",                "Depósitos"),
    (7,    "BADLAR bancos privados",                 "Tasas de depósitos"),
    (1207, "Plazo fijo a 30 días",                   "Tasas de depósitos"),
    (2899, "Préstamos personales a tasa fija",       "Tasas de préstamos"),
    (3963, "Hipotecarios UVA",                       "Tasas de préstamos"),
    (1720, "Adelantos en cta. cte. a empresas",      "Tasas de préstamos"),
    (31,   "UVA",                                    "Indexación"),
]
(spark.createDataFrame(filas, "id_variable long, nombre_corto string, grupo string")
      .withColumn("activo", F.lit(True))
      .write.mode("overwrite").saveAsTable("bcra.gold.indicadores"))

# Validación: todos deben existir y tener datos
display(spark.sql("""
  SELECT i.id_variable, i.nombre_corto, d.descripcion, d.moneda, d.unidad_expresion,
         d.periodicidad, d.tiene_datos
  FROM bcra.gold.indicadores i
  LEFT JOIN bcra.silver.dim_variable d USING (id_variable)
  ORDER BY i.grupo, i.id_variable"""))