# Databricks notebook source
import os, json, uuid, time, requests
from datetime import datetime, timezone, date, timedelta
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

BASE = "https://api.bcra.gob.ar"
VOLUME = "/Volumes/bcra/bronze/raw_files"
BATCH_ID = uuid.uuid4().hex[:12]
HOY = date.today().isoformat()
LOG = []

# COMMAND ----------

def contar(j):
    r = j.get("results")
    if isinstance(r, dict):
        d = r.get("detalle", [])
        return len(d) if isinstance(d, list) else 1
    if isinstance(r, list):
        return sum(
            len(x["detalle"]) if isinstance(x, dict) and isinstance(x.get("detalle"), list) else 1
            for x in r
        )
    return 0

# COMMAND ----------

def llamar(path, params=None, reintentos=3):
    for intento in range(reintentos):
        r = requests.get(f"{BASE}{path}", params=params, timeout=30)
        if r.status_code == 200:
            return r
        if r.status_code in (429, 500, 502, 503):   # esperar y reintentar
            time.sleep(2 ** intento)
            continue
        r.raise_for_status()
    r.raise_for_status()


# COMMAND ----------

def guardar(api, nombre, contenido: bytes, pagina=0):
    carpeta = f"{VOLUME}/{api}/{nombre}/{HOY}"
    os.makedirs(carpeta, exist_ok=True)
    ruta = f"{carpeta}/{BATCH_ID}_p{pagina:04d}.json"
    with open(ruta, "wb") as f:      # bytes crudos: preserva la codificación original
        f.write(contenido)
    return ruta

# COMMAND ----------

def ingestar(api, nombre, path, params=None, paginar=False, limit=1000):
    inicio = datetime.now(timezone.utc)
    params, offset, pagina, total = dict(params or {}), 0, 0, 0
    estado, error = "ok", None
    try:
        while True:
            p = dict(params)
            if paginar:
                p.update({"limit": limit, "offset": offset})
            r = llamar(path, p)
            guardar(api, nombre, r.content, pagina)
            filas = contar(r.json())
            total += filas
            if not paginar or filas < limit:   # última página: trae menos de `limit`
                break
            offset += limit
            pagina += 1
            time.sleep(0.5)
    except Exception as e:
        estado, error = "error", str(e)[:500]
    LOG.append((BATCH_ID, f"{api}/{nombre}", json.dumps(params), estado,
                total, error, inicio, datetime.now(timezone.utc)))
    print(f"[{estado}] {api}/{nombre}  registros={total}  {error or ''}")

# COMMAND ----------

from datetime import date, timedelta
from pyspark.sql import functions as F

LOOKBACK_DIAS = 7
DESDE_INICIAL = date(2020, 1, 1)
MONEDAS = ["USD", "EUR"]
FORZAR_METODOLOGIA = False
hoy = date.today()

# ---------- Marcas de agua (desde silver) ----------
def ultimas_fechas(tabla, clave):
    filas = spark.table(f"bcra.silver.{tabla}").groupBy(clave).agg(F.max("fecha").alias("f")).collect()
    return {r[clave]: r["f"] for r in filas}

def calcular_desde(ultima):
    if ultima is None:
        return DESDE_INICIAL                         # primera carga (backfill)
    return max(ultima - timedelta(days=LOOKBACK_DIAS), DESDE_INICIAL)

def tramos_anuales(desde, hasta):
    t, ini = [], desde
    while ini <= hasta:
        fin = min(date(ini.year, 12, 31), hasta)
        t.append((ini, fin))
        ini = fin + timedelta(days=1)
    return t

# ---------- Referencias (completas, son pocas páginas) ----------
FORZAR_REFERENCIAS = False
if hoy.weekday() == 0 or FORZAR_REFERENCIAS:       # lunes
    ingestar("monetarias", "catalogo",    "/estadisticas/v4.0/Monetarias", paginar=True)
    ingestar("monetarias", "metodologia", "/estadisticas/v4.0/Metodologia", paginar=True, limit=250)
ingestar("cambiarias", "divisas", "/estadisticascambiarias/v1.0/Maestros/Divisas")

# ---------- Series monetarias (incremental) ----------
ids = [r.id_variable for r in spark.table("bcra.gold.indicadores").where("activo").collect()]
ult_series = ultimas_fechas("fact_variable_valor", "id_variable")

for v in ids:
    desde = calcular_desde(ult_series.get(v))
    modo = "incremental" if v in ult_series else "BACKFILL"
    if desde > hoy:
        print(f"[omitida] variable_{v}: sin ventana por pedir")
        continue
    print(f"variable_{v} ({modo}) desde {desde}")
    ingestar("monetarias", f"variable_{v}", f"/estadisticas/v4.0/Monetarias/{v}",
             params={"desde": desde.isoformat(), "hasta": hoy.isoformat()},
             paginar=True, limit=3000)

# ---------- Cotizaciones (incremental, por tramos de año) ----------
ult_cotiz = ultimas_fechas("fact_cotizacion", "codigo_moneda")

for moneda in MONEDAS:
    desde = calcular_desde(ult_cotiz.get(moneda))
    for ini, fin in tramos_anuales(desde, hoy):
        print(f"cotizaciones_{moneda} {ini} -> {fin}")
        ingestar("cambiarias", f"cotizaciones_{moneda}_{ini.year}",
                 f"/estadisticascambiarias/v1.0/Cotizaciones/{moneda}",
                 params={"fechadesde": ini.isoformat(), "fechahasta": fin.isoformat()})

# ---------- Registrar en ops.ingest_log ----------
esquema = StructType([
    StructField("batch_id", StringType()), StructField("endpoint", StringType()),
    StructField("params", StringType()),   StructField("status", StringType()),
    StructField("rows_loaded", LongType()), StructField("error_msg", StringType()),
    StructField("started_at", TimestampType()), StructField("finished_at", TimestampType()),
])
spark.createDataFrame(LOG, esquema).write.mode("append").saveAsTable("bcra.ops.ingest_log")
display(spark.table("bcra.ops.ingest_log").where(f"batch_id = '{BATCH_ID}'"))

errores = [l for l in LOG if l[3] == "error"]
if errores:
    raise Exception(f"{len(errores)} llamadas fallaron: " +
                    "; ".join(f"{e[1]}: {e[5]}" for e in errores))