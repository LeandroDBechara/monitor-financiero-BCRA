# Argentine Financial System Monitor (BCRA)

🇬🇧 English · 🇦🇷 [Español](README.es.md)

End-to-end data pipeline using a **medallion architecture** on Databricks. It consumes the public APIs of the Central Bank of Argentina (BCRA), models monetary, exchange-rate and interest-rate series, and serves them through a Power BI dashboard.

> Portfolio project, unofficial. It has no relationship with the BCRA. All data comes from its public APIs.

![Dashboard – Summary](docs/img/dashboard_resumen.jpg)

*The dashboard labels and table/column names are in Spanish, matching the source data.*

## What it solves

The BCRA APIs return paginated JSON with different structures per service, series with different frequencies, and a catalog of more than 4,000 variables. This project automates the daily download, keeps the original data, cleans it and makes it analysis-ready, with data quality checks and an incremental load that never re-downloads what it already has.

## Architecture

```mermaid
flowchart LR
    A["BCRA API<br/>Monetary Statistics v4.0<br/>Exchange Rate Statistics v1.0"] -->|"Python (requests)"| B["raw_files volume<br/>untransformed JSON"]
    B --> C["Bronze<br/>*_raw tables (Delta)"]
    C --> D["Silver<br/>clean dimensions and facts"]
    D --> E["Gold<br/>KPIs and variations"]
    E --> F["Power BI<br/>3 pages"]
    G["gold.indicadores<br/>(configuration table)"] -.->|"which series to download"| A
    H["ops.ingest_log"] -.->|"log of every call"| B
```

Everything lives in a Unity Catalog catalog named `bcra`, with one schema per layer:

| Schema | Contents |
|---|---|
| `bronze` | Raw API responses (one row per page, with the full JSON) and the `raw_files` volume with the original files |
| `silver` | Typed, cleaned and deduplicated data |
| `gold` | Analytical tables, variations and the indicator configuration |
| `ops` | Execution log (`ingest_log`) |

## Data sources

| API | What is used |
|---|---|
| **Monetary Statistics v4.0** | Variable catalog (4,037), methodology for each one, and daily series for 10 indicators |
| **Exchange Rate Statistics v1.0** | Currency master and daily USD and EUR quotes |

The APIs are public and need no authentication, but the BCRA may rate-limit by IP, so the pipeline paginates with pauses and retries.

History is downloaded from January 2020.

## Indicators

Indicators are defined in the `gold.indicadores` table (one row per series). Adding or disabling one means editing that table: the pipeline downloads whatever is marked active, and a new series is automatically downloaded in full from 2020.

| Group | Indicators |
|---|---|
| Liquidity | Monetary base, International reserves |
| Deposits | Total deposits (pesos), Total deposits (USD) |
| Deposit rates | BADLAR private banks, 30-day fixed term |
| Loan rates | Fixed-rate personal loans, UVA mortgages, Corporate current-account overdrafts |
| Indexation | UVA |

Also included: daily USD and EUR exchange rates, and a **reference spread** between the personal-loan rate and the 30-day fixed-term rate.

## Data model

**Silver**

| Table | One row per... |
|---|---|
| `dim_variable` | catalog variable (includes `tiene_datos`) |
| `dim_variable_metodologia` | variable |
| `fact_variable_valor` | variable and date |
| `dim_moneda` | currency |
| `fact_cotizacion` | currency and date |

**Gold**

| Table | One row per... | Contents |
|---|---|---|
| `indicadores` | indicator | short name, group, active flag |
| `indicador_diario` | indicator and day | value and daily change |
| `indicador_mensual` | indicator and month | month-end value, monthly and year-over-year change |
| `cotizacion_diaria` | currency and day | peso quote, daily change and 30-day moving average |
| `spread_tasas_diario` | day | personal-loan rate, fixed-term rate and the difference in percentage points |

## Design decisions

**Bronze is append-only.** Every load carries `batch_id` and `ingest_ts`, and the original response bytes are kept. Any correction happens in silver, so data can be reprocessed without calling the API again.

**Incremental load with a watermark taken from silver.** For each series, the last loaded date is queried and only data from that point is downloaded, with a 7-day overlap window to absorb BCRA corrections. If a run fails, the next one repeats the missing range: the design is self-healing. The catalog and methodology are refreshed only on Mondays, since they change rarely.

**Idempotency.** For each key, silver keeps the value from the most recent batch. Running the pipeline twice in a row does not duplicate data.

**Silver and gold are fully rebuilt on each run.** At this volume (under 25,000 rows) it is simpler and safer than a `MERGE`. If the data grew, the next step would be making them incremental with `MERGE INTO`.

**Validate before publishing.** Silver and gold do not write directly to the final tables. They first build staging tables (`<table>__stg`), run the quality checks against them, and only if all pass publish with `CREATE OR REPLACE TABLE ... AS SELECT` and drop the staging table. If a check fails, the task fails and the dashboard keeps reading the last good version. Table and column comments are applied at the end, because replacing a table wipes its comments.

**Variations depend on the series type.** Interest rates are compared in **percentage points** and all other series in **percent**. Saying a rate "rose 10%" when it went from 30% to 33% is ambiguous; the `tipo_variacion` field makes explicit which one applies.

**The current month is flagged as partial** (`es_mes_parcial`) so it is not read as a closed month.

**Exchange rates.** `tipo_cotizacion` is pesos per unit of currency and `tipo_pase` is dollars per unit. In gold they are exposed as `pesos_por_unidad` and `usd_por_unidad`. For the dollar, the API reports the cross rate as 0 (not applicable), which is converted to null.

**No `RELY` keys.** Databricks suggests declaring primary keys with that option to eliminate aggregations, but the pipeline's uniqueness check *is* that aggregation. With `RELY`, the optimizer would take for granted the very property being verified, and the documentation warns that relying on a constraint that does not hold can return incorrect results.

## Data quality and findings

- **Catalog pagination.** In the catalog, the response's `count` field is not the total but what remains from the current `offset`. Stopping at `offset >= count` lost more than a thousand variables. The correct stop condition is a page returning fewer rows than the `limit`.
- **219 series with a null last-data date**, all in the "Loan interest rates" category. Instead of discarding them, they are flagged with `tiene_datos = false`.
- **Catalog text.** Some descriptions contain an invisible soft hyphen (U+00AD), which is removed in silver.
- **Duplicate currency.** The code `NIO` appears twice with different names (`CORDOBAS` and `CORDOBA NICARAGUENSE`). The more descriptive one is kept, with a deterministic tie-break.
- **Different frequencies.** UVA is calendar-based (includes weekends); the rest are business days and end on different dates, so they do not align by date except in the spread.
- **Automatic checks** in silver and gold: null dates outside the expected category, missing values or dates, series without a catalog entry, and duplicate keys. They run against staging, and a failed check fails the task before anything is published.
- **Catalog documentation.** Gold tables have descriptions and comments on their main columns, visible in Unity Catalog.

## Orchestration

A Databricks job with four chained tasks on serverless compute:

```
Ingesta  →  Carga_Bronze  →  Silver  →  Gold
```

A full run takes 2 to 3 minutes. The job runs once a day at **10:00 (America/Buenos_Aires)**, with automatic per-task retries and an email notification on failure.

The project runs on **Databricks Free Edition**, which only offers serverless compute, a minimum-size SQL warehouse and a maximum of 5 concurrent tasks, with no availability guarantees. That is why the pipeline was designed to be lightweight and the code lives in this repository.

## Dashboard (Power BI)

It connects to `bcra.gold` in **Import** mode, with a shared calendar table and the `indicadores` table related to the facts.

| Page | Contents |
|---|---|
| **Resumen** (Summary) | Official dollar, reserves, monetary base, deposits and spread, with the dollar's evolution and moving average |
| **Tasas** (Rates) | Evolution of the five rates, reference spread and a latest-values table |
| **Liquidez y depósitos** (Liquidity and deposits) | Monetary base, deposits and reserves (one chart per currency) and year-over-year change |

![Rates](docs/img/dashboard_tasas.jpg)
![Liquidity and deposits](docs/img/dashboard_liquidez.jpg)

The file `powerbi/bcra_monitor.pbix` includes the imported data and the color theme (`powerbi/bcra_tema.json`).

## Interpretation caveats

- **The spread is a reference, not a margin.** Both rates come from new operations in the period, in pesos, fixed-rate and nominal annual, weighted by amount. But deposits are 30-day and personal loans usually have longer terms, so the difference is not a pure margin.
- **Peso series are nominal.** Their year-over-year changes include inflation and do not equal real growth.
- **USD deposits** cover all sectors combined, not just household savings.

## Known limitations

- **The ingestion cut-off date uses UTC.** A manual run made after 21:00 in Buenos Aires asks the BCRA for next day's date and the API answers 400. The scheduled 10:00 run is not affected. The fix is to compute the date with the `America/Argentina/Buenos_Aires` time zone.
- **The bronze load rereads the full history on every run** and skips what was already loaded by `batch_id`. This is acceptable at this volume; with more data, Auto Loader would be the better choice.
- **Free Edition has no availability guarantees**, so a scheduled run may not be launched.

## Repository structure

```
├── notebooks/
│   ├── 00_setup.py           # (SQL) catalog, schemas, volume and tables
│   ├── 01_ingesta_api.py     # API → volume, incremental load, log
│   ├── 02_carga_bronze.py    # volume → bronze tables
│   ├── 03_silver.py          # cleaning, typing, checks and publishing
│   └── 04_gold.py            # KPIs, variations, checks and publishing
├── powerbi/
│   ├── bcra_monitor.pbix
│   └── bcra_tema.json
├── docs/
│   └── img/                  # dashboard screenshots
├── README.md
└── README.es.md
```

## How to reproduce

1. Create a Databricks account (Free Edition is enough) and a catalog named `bcra`.
2. Run `00_setup.py` (SQL cells) to create the schemas, volume, and the bronze and control tables.
3. Create the `gold.indicadores` table with the series IDs to download. Look the IDs up in `silver.dim_variable` once the catalog is loaded.
4. Run the four notebooks in order, or create a job with them chained and schedule it.
5. Connect Power BI Desktop (Windows) to the SQL warehouse using *Server hostname*, *HTTP path* and a personal access token. **Do not commit the token to the repository.**

## Stack

Databricks (Unity Catalog, Delta Lake, Jobs, serverless) · Apache Spark / PySpark · SQL · Python (`requests`) · Power BI · GitHub

## Next steps

- Add the **Transparency Regime** API to compare fees and rates by institution.
- Incremental silver and gold with `MERGE INTO`.
- Bronze load with Auto Loader and Delta constraints (`NOT NULL`, `CHECK`) in silver.
- Define the job as code with Declarative Automation Bundles.
- More indicators and currencies from the configuration table.

## Author

**Leandro David Bechara** · Information Systems Engineer
[LinkedIn](https://www.linkedin.com/in/leandrodavidbechara) · [GitHub](https://github.com/LeandroDBechara)
