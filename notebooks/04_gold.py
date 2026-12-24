# Databricks notebook source
from pyspark.sql import functions as F, Window

def guardar_gold(df, nombre):
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"bcra.gold.{nombre}__stg"))
    print(f"gold.{nombre}__stg: {spark.table(f'bcra.gold.{nombre}__stg').count()} filas")

# ---------- 1. cotizacion_diaria ----------
dim_mon = spark.table("bcra.silver.dim_moneda").withColumnRenamed("codigo", "codigo_moneda")
w_ord = Window.partitionBy("codigo_moneda").orderBy("fecha")
w_30 = (Window.partitionBy("codigo_moneda")
        .orderBy(F.col("fecha").cast("timestamp").cast("long"))
        .rangeBetween(-29 * 86400, 0))            # ventana de 30 días corridos

cotizacion_diaria = (
    spark.table("bcra.silver.fact_cotizacion")
    .join(dim_mon, "codigo_moneda", "left")
    .withColumn("_ant", F.lag("tipo_cotizacion").over(w_ord))
    .withColumn("var_diaria_pct",
                F.when(F.col("_ant") != 0,
                       F.round((F.col("tipo_cotizacion") / F.col("_ant") - 1) * 100, 4)))
    .withColumn("media_movil_30d", F.round(F.avg("tipo_cotizacion").over(w_30), 4))
    .drop("_ant"))
cotizacion_diaria = (
    cotizacion_diaria
    .withColumn("tipo_pase", F.when(F.col("tipo_pase") == 0, F.lit(None)).otherwise(F.col("tipo_pase")))
    .withColumnRenamed("tipo_cotizacion", "pesos_por_unidad")
    .withColumnRenamed("tipo_pase", "usd_por_unidad"))
guardar_gold(cotizacion_diaria, "cotizacion_diaria")


# ---------- 2. indicador_diario ----------
ind = spark.table("bcra.gold.indicadores").where("activo")
dim = spark.table("bcra.silver.dim_variable").select("id_variable", "moneda", "unidad_expresion")
w = Window.partitionBy("id_variable").orderBy("fecha")
es_tasa = F.lower(F.col("unidad_expresion")).contains("porcentaje")

indicador_diario = (
    spark.table("bcra.silver.fact_variable_valor")
    .join(ind, "id_variable").join(dim, "id_variable")
    .withColumn("_ant", F.lag("valor").over(w))
    .withColumn("tipo_variacion", F.when(es_tasa, "pp").otherwise("pct"))
    .withColumn("variacion_diaria",
                F.when(es_tasa, F.round(F.col("valor") - F.col("_ant"), 4))
                 .when(F.col("_ant") != 0,
                       F.round((F.col("valor") / F.col("_ant") - 1) * 100, 4)))
    .drop("_ant", "activo"))
guardar_gold(indicador_diario, "indicador_diario")

# ---------- 3. indicador_mensual ----------
cierre = (
    indicador_diario
    .withColumn("mes", F.trunc("fecha", "month"))
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("id_variable", "mes").orderBy(F.col("fecha").desc())))
    .where("_rn = 1")
    .select("id_variable", "nombre_corto", "grupo", "moneda", "unidad_expresion",
            "tipo_variacion", "mes",
            F.col("fecha").alias("fecha_cierre"), F.col("valor").alias("valor_cierre")))

def mes_previo(meses, nombre):   # valor de cierre de hace N meses, unido por clave
    return cierre.select("id_variable", F.add_months("mes", meses).alias("mes"),
                         F.col("valor_cierre").alias(nombre))

def variacion(actual, previo, tipo):
    return (F.when(tipo == "pp", F.round(actual - previo, 4))
             .when(previo != 0, F.round((actual / previo - 1) * 100, 4)))

indicador_mensual = (
    cierre
    .join(mes_previo(1, "valor_mes_ant"), ["id_variable", "mes"], "left")
    .join(mes_previo(12, "valor_anio_ant"), ["id_variable", "mes"], "left")
    .withColumn("variacion_mensual",
                variacion(F.col("valor_cierre"), F.col("valor_mes_ant"), F.col("tipo_variacion")))
    .withColumn("variacion_interanual",
                variacion(F.col("valor_cierre"), F.col("valor_anio_ant"), F.col("tipo_variacion")))
    .withColumn("es_mes_parcial", F.col("mes") == F.trunc(F.current_date(), "month")))
guardar_gold(indicador_mensual, "indicador_mensual")

# ---------- 4. spread_tasas_diario (borrar si las metodologías no son comparables) ----------
d = spark.table("bcra.gold.indicador_diario")
spread = (
    d.where("id_variable = 2899").select("fecha", F.col("valor").alias("tasa_prestamos_personales"))
    .join(d.where("id_variable = 1207").select("fecha", F.col("valor").alias("tasa_plazo_fijo_30d")), "fecha")
    .withColumn("spread_pp", F.round(F.col("tasa_prestamos_personales") - F.col("tasa_plazo_fijo_30d"), 4)))
guardar_gold(spread, "spread_tasas_diario")

# ---------- Controles ----------
FALLOS = []
def sin_duplicados(tabla, claves):
    dup = spark.table(f"bcra.gold.{tabla}__stg").groupBy(*claves).count().where("count > 1").count()
    print(f"{'OK ' if dup == 0 else 'REVISAR'}  {tabla}: {dup} claves duplicadas")
    if dup:
        FALLOS.append(tabla)

sin_duplicados("cotizacion_diaria", ["codigo_moneda", "fecha"])
sin_duplicados("indicador_diario", ["id_variable", "fecha"])
sin_duplicados("indicador_mensual", ["id_variable", "mes"])
sin_duplicados("spread_tasas_diario", ["fecha"])

if FALLOS:
    raise Exception("Controles fallidos: " + ", ".join(FALLOS))

# COMMAND ----------

TABLAS = ["cotizacion_diaria", "indicador_diario", "indicador_mensual", "spread_tasas_diario"]; [(spark.sql(f"CREATE OR REPLACE TABLE bcra.gold.{n} AS SELECT * FROM bcra.gold.{n}__stg"), spark.sql(f"DROP TABLE bcra.gold.{n}__stg")) for n in TABLAS]; print(f"Gold publicado: {len(TABLAS)} tablas, tras pasar los controles")

# COMMAND ----------

T = {"silver.dim_variable": "Catalogo de variables monetarias del BCRA (una fila por id_variable)", "silver.dim_variable_metodologia": "Descripcion metodologica de cada variable del BCRA", "silver.dim_moneda": "Catalogo de divisas del BCRA", "silver.fact_variable_valor": "Valores diarios por variable monetaria (una fila por id_variable y fecha); ultimo lote gana", "silver.fact_cotizacion": "Cotizaciones diarias de divisas (una fila por codigo_moneda y fecha)", "gold.indicadores": "Variables seleccionadas para el dashboard con nombre corto y grupo", "gold.indicador_diario": "Serie diaria de indicadores con variacion diaria (pp para tasas, pct para el resto)", "gold.indicador_mensual": "Cierre mensual por indicador con variaciones mensual e interanual", "gold.cotizacion_diaria": "Cotizacion diaria USD y EUR con variacion diaria y media movil de 30 dias", "gold.spread_tasas_diario": "Spread referencial diario: prestamos personales menos plazo fijo a 30 dias (pp)"}; C = {("silver.fact_variable_valor", "valor"): "Valor informado por el BCRA en la unidad de la variable", ("silver.fact_variable_valor", "fecha"): "Fecha de la observacion", ("silver.fact_variable_valor", "id_variable"): "Id de variable del BCRA", ("silver.fact_cotizacion", "tipo_cotizacion"): "Pesos por unidad de moneda extranjera", ("silver.fact_cotizacion", "tipo_pase"): "Equivalencia en USD por unidad de moneda", ("gold.indicador_diario", "variacion_diaria"): "Variacion vs dato previo: puntos porcentuales si es tasa, porcentaje en otro caso", ("gold.indicador_diario", "tipo_variacion"): "pp o pct segun la unidad de la variable", ("gold.indicador_mensual", "valor_cierre"): "Ultimo valor disponible del mes", ("gold.indicador_mensual", "variacion_mensual"): "Variacion del cierre vs el mes anterior", ("gold.indicador_mensual", "variacion_interanual"): "Variacion del cierre vs el mismo mes del anio anterior", ("gold.indicador_mensual", "es_mes_parcial"): "True si el mes todavia no termino", ("gold.cotizacion_diaria", "pesos_por_unidad"): "Pesos por unidad de moneda extranjera", ("gold.cotizacion_diaria", "usd_por_unidad"): "USD por unidad de moneda (nulo si el pase es 0)", ("gold.cotizacion_diaria", "media_movil_30d"): "Media movil de 30 dias corridos", ("gold.spread_tasas_diario", "spread_pp"): "Tasa prestamos personales menos tasa plazo fijo 30 dias, en puntos porcentuales"}; [spark.sql(f"COMMENT ON TABLE bcra.{t} IS '{d}'") for t, d in T.items()]; [spark.sql(f"ALTER TABLE bcra.{t} ALTER COLUMN {c} COMMENT '{d}'") for (t, c), d in C.items()]; print(f"Metadatos aplicados: {len(T)} tablas, {len(C)} columnas")