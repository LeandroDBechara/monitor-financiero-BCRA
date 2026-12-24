# Databricks notebook source
from pyspark.sql import functions as F, Window
from pyspark.sql.types import *

# ---------- Esquemas (tomados de los JSON reales) ----------
S_CATALOGO = StructType([StructField("results", ArrayType(StructType([
    StructField("categoria", StringType()), StructField("descripcion", StringType()),
    StructField("idVariable", LongType()), StructField("moneda", StringType()),
    StructField("periodicidad", StringType()), StructField("primerFechaInformada", StringType()),
    StructField("tipoSerie", StringType()), StructField("ultFechaInformada", StringType()),
    StructField("ultValorInformado", DoubleType()), StructField("unidadExpresion", StringType()),
])))])
S_METODOLOGIA = StructType([StructField("results", ArrayType(StructType([
    StructField("detalle", StringType()), StructField("id", LongType())])))])
S_SERIE = StructType([StructField("results", ArrayType(StructType([
    StructField("idVariable", LongType()),
    StructField("detalle", ArrayType(StructType([
        StructField("fecha", StringType()), StructField("valor", DoubleType())]))),
])))])
S_DIVISAS = StructType([StructField("results", ArrayType(StructType([
    StructField("codigo", StringType()), StructField("denominacion", StringType())])))])
S_COTIZ = StructType([StructField("results", ArrayType(StructType([
    StructField("fecha", StringType()),
    StructField("detalle", ArrayType(StructType([
        StructField("codigoMoneda", StringType()), StructField("descripcion", StringType()),
        StructField("tipoCotizacion", DoubleType()), StructField("tipoPase", DoubleType())]))),
])))])

# ---------- Helpers ----------
def bronze(tabla, esquema):
    """Parsea el JSON de cada página y explota 'results' (una fila por elemento)."""
    return (spark.table(f"bcra.bronze.{tabla}")
            .withColumn("j", F.from_json("payload", esquema))
            .select("ingest_ts", "batch_id", F.explode("j.results").alias("r")))

def ultimo_lote(df, claves):
    w = Window.partitionBy(*claves).orderBy(F.col("ingest_ts").desc(), F.col("batch_id").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

def limpiar(col):   # quita guion blando (U+00AD) y espacios sobrantes
    return F.trim(F.regexp_replace(col, "\u00AD", ""))

def guardar(df, nombre):
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"bcra.silver.{nombre}__stg"))
    print(f"silver.{nombre}: {spark.table(f'bcra.silver.{nombre}__stg').count()} filas")

# ---------- dim_variable ----------
dim_variable = ultimo_lote(
    bronze("monetarias_variables_raw", S_CATALOGO).select(
        "ingest_ts", "batch_id",
        F.col("r.idVariable").alias("id_variable"),
        limpiar("r.categoria").alias("categoria"),
        limpiar("r.descripcion").alias("descripcion"),
        limpiar("r.moneda").alias("moneda"),
        limpiar("r.periodicidad").alias("periodicidad"),
        limpiar("r.tipoSerie").alias("tipo_serie"),
        limpiar("r.unidadExpresion").alias("unidad_expresion"),
        F.to_date("r.primerFechaInformada").alias("primera_fecha"),
        F.to_date("r.ultFechaInformada").alias("ultima_fecha"),
        F.col("r.ultValorInformado").alias("ultimo_valor"),
    ), ["id_variable"]
).drop("ingest_ts", "batch_id") \
 .withColumn("tiene_datos", F.col("ultima_fecha").isNotNull())
guardar(dim_variable, "dim_variable")

# ---------- dim_variable_metodologia ----------
metodologia = ultimo_lote(
    bronze("monetarias_metodologia_raw", S_METODOLOGIA).select(
        "ingest_ts", "batch_id",
        F.col("r.id").alias("id_variable"),
        limpiar("r.detalle").alias("metodologia")),
    ["id_variable"]
).drop("ingest_ts", "batch_id")
guardar(metodologia, "dim_variable_metodologia")

# ---------- fact_variable_valor ----------
fact_valor = ultimo_lote(
    bronze("monetarias_datos_raw", S_SERIE)
    .select("ingest_ts", "batch_id", F.col("r.idVariable").alias("id_variable"),
            F.explode("r.detalle").alias("d"))
    .select("ingest_ts", "batch_id", "id_variable",
            F.to_date("d.fecha").alias("fecha"), F.col("d.valor").alias("valor")),
    ["id_variable", "fecha"]
).drop("ingest_ts", "batch_id")
guardar(fact_valor, "fact_variable_valor")

# ---------- dim_moneda ----------
w = Window.partitionBy("codigo").orderBy(
    F.col("ingest_ts").desc(),
    F.length("denominacion").desc(),
    F.col("denominacion"))

dim_moneda = (
    bronze("cambiarias_monedas_raw", S_DIVISAS).select(
        "ingest_ts",
        F.col("r.codigo").alias("codigo"),
        limpiar("r.denominacion").alias("denominacion"))
    .withColumn("_rn", F.row_number().over(w))
    .where("_rn = 1").drop("_rn", "ingest_ts")
)
guardar(dim_moneda, "dim_moneda")

# ---------- fact_cotizacion ----------
fact_cotiz = ultimo_lote(
    bronze("cambiarias_cotizaciones_raw", S_COTIZ)
    .select("ingest_ts", "batch_id", F.to_date("r.fecha").alias("fecha"),
            F.explode("r.detalle").alias("d"))
    .select("ingest_ts", "batch_id", "fecha",
            F.col("d.codigoMoneda").alias("codigo_moneda"),
            F.col("d.tipoCotizacion").alias("tipo_cotizacion"),
            F.col("d.tipoPase").alias("tipo_pase")),
    ["codigo_moneda", "fecha"]
).drop("ingest_ts", "batch_id")
guardar(fact_cotiz, "fact_cotizacion")

# ---------- Controles de calidad ----------
FALLOS = []

def chequeo(nombre, df, condicion_mala):
    malos = df.where(condicion_mala).count()
    print(f"{'OK ' if malos == 0 else 'REVISAR'}  {nombre}: {malos} filas con problema")
    if malos:
        FALLOS.append(nombre)

chequeo("fechas nulas fuera de 'Tasas de interés de préstamos'", dim_variable,
        "(primera_fecha IS NULL OR ultima_fecha IS NULL) "
        "AND categoria <> 'Tasas de interés de préstamos'")
chequeo("fact_valor sin fecha o valor", fact_valor, "fecha IS NULL OR valor IS NULL")
chequeo("fact_cotizacion sin fecha", fact_cotiz, "fecha IS NULL")
chequeo("variables con serie pero sin catálogo",
        fact_valor.join(dim_variable, "id_variable", "left_anti"), "true")
        
if FALLOS:
    raise Exception("Controles fallidos: " + ", ".join(FALLOS))

# COMMAND ----------

TABLAS = ["dim_variable", "dim_variable_metodologia", "fact_variable_valor", "dim_moneda", "fact_cotizacion"]; [(spark.sql(f"CREATE OR REPLACE TABLE bcra.silver.{n} AS SELECT * FROM bcra.silver.{n}__stg"), spark.sql(f"DROP TABLE bcra.silver.{n}__stg")) for n in TABLAS]; print(f"Silver publicado: {len(TABLAS)} tablas, tras pasar los controles")