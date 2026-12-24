# Databricks notebook source
from pyspark.sql import functions as F

VOLUME = "/Volumes/bcra/bronze/raw_files"
spark.sql("""CREATE TABLE IF NOT EXISTS bcra.bronze.monetarias_metodologia_raw
             LIKE bcra.bronze.monetarias_variables_raw""")

CARGAS = [
    ("monetarias/catalogo",        "monetarias_variables_raw"),
    ("monetarias/metodologia",     "monetarias_metodologia_raw"),
    ("monetarias/variable_*",      "monetarias_datos_raw"),
    ("cambiarias/divisas",         "cambiarias_monedas_raw"),
    ("cambiarias/cotizaciones_*",  "cambiarias_cotizaciones_raw"),
]

for patron, tabla in CARGAS:
    destino = f"bcra.bronze.{tabla}"
    df = spark.read.format("binaryFile").load(f"{VOLUME}/{patron}/*/*.json")
    nuevo = df.select(
        F.col("content").cast("string").alias("payload"),
        F.regexp_extract("path", r"raw_files/([^/]+/[^/]+)/", 1).alias("endpoint"),
        F.col("modificationTime").alias("ingest_ts"),
        F.regexp_extract("path", r"/([0-9a-f]{12})_p\d+\.json", 1).alias("batch_id"),
    )
    ya = [r.batch_id for r in spark.table(destino).select("batch_id").distinct().collect()]
    if ya:
        nuevo = nuevo.where(~F.col("batch_id").isin(ya))
    n = nuevo.count()
    nuevo.write.mode("append").insertInto(destino)
    print(f"{destino}: +{n} páginas")