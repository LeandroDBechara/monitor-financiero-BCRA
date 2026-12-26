# Monitor del sistema financiero argentino (BCRA)

🇬🇧 [English](README.md) · 🇦🇷 Español

Pipeline de datos de punta a punta con arquitectura **medallion** en Databricks que consume las APIs públicas del Banco Central de la República Argentina (BCRA), modela series monetarias, cambiarias y de tasas de interés, y las expone en un dashboard de Power BI.

> Proyecto de portfolio, no oficial. No tiene relación con el BCRA. Los datos provienen de sus APIs públicas.

![Dashboard – Resumen](docs/img/dashboard_resumen.jpg)

## Qué resuelve

Las APIs del BCRA devuelven JSON paginado, con estructuras distintas según el servicio, series con periodicidades diferentes y un catálogo de más de 4.000 variables. Este proyecto automatiza la descarga diaria, conserva el dato original, lo limpia y lo deja listo para análisis, con controles de calidad y una carga incremental que no repite lo ya descargado.

## Arquitectura

```mermaid
flowchart LR
    A["API del BCRA<br/>Estadísticas Monetarias v4.0<br/>Estadísticas Cambiarias v1.0"] -->|"Python (requests)"| B["Volumen raw_files<br/>JSON sin transformar"]
    B --> C["Bronze<br/>tablas *_raw (Delta)"]
    C --> D["Silver<br/>dimensiones y hechos limpios"]
    D --> E["Gold<br/>KPIs y variaciones"]
    E --> F["Power BI<br/>3 páginas"]
    G["gold.indicadores<br/>(tabla de configuración)"] -.->|"qué series descargar"| A
    H["ops.ingest_log"] -.->|"registro de cada llamada"| B
```

Todo vive en un catálogo de Unity Catalog llamado `bcra`, con un esquema por capa:

| Esquema | Contenido |
|---|---|
| `bronze` | Respuestas crudas de la API (una fila por página, con el JSON completo) y el volumen `raw_files` con los archivos originales |
| `silver` | Datos tipados, limpios y deduplicados |
| `gold` | Tablas analíticas, variaciones y la configuración de indicadores |
| `ops` | Registro de ejecuciones (`ingest_log`) |

## Fuentes de datos

| API | Qué se usa |
|---|---|
| **Estadísticas Monetarias v4.0** | Catálogo de variables (4.037), metodología de cada una y series diarias de 10 indicadores |
| **Estadísticas Cambiarias v1.0** | Maestro de monedas y cotizaciones diarias de USD y EUR |

Las APIs son públicas y no requieren autenticación, pero el BCRA puede limitar la tasa de consultas por IP, por lo que el pipeline pagina con pausas y reintentos.

El histórico se descarga desde enero de 2020.

## Indicadores

Los indicadores se definen en la tabla `gold.indicadores` (una fila por serie). Agregar o desactivar uno es modificar esa tabla: el pipeline descarga lo que figura como activo, y una serie nueva se baja completa desde 2020 de forma automática.

| Grupo | Indicadores |
|---|---|
| Liquidez | Base monetaria, Reservas internacionales |
| Depósitos | Depósitos totales (pesos), Depósitos totales (USD) |
| Tasas de depósitos | BADLAR bancos privados, Plazo fijo a 30 días |
| Tasas de préstamos | Préstamos personales a tasa fija, Hipotecarios UVA, Adelantos en cuenta corriente a empresas |
| Indexación | UVA |

Además: cotización diaria del USD y EUR, y un **spread referencial** entre la tasa de préstamos personales y la de plazo fijo a 30 días.

## Modelo de datos

**Silver**

| Tabla | Una fila por... |
|---|---|
| `dim_variable` | variable del catálogo (incluye `tiene_datos`) |
| `dim_variable_metodologia` | variable |
| `fact_variable_valor` | variable y fecha |
| `dim_moneda` | moneda |
| `fact_cotizacion` | moneda y fecha |

**Gold**

| Tabla | Una fila por... | Contenido |
|---|---|---|
| `indicadores` | indicador | nombre corto, grupo, activo |
| `indicador_diario` | indicador y día | valor y variación diaria |
| `indicador_mensual` | indicador y mes | cierre de mes, variación mensual e interanual |
| `cotizacion_diaria` | moneda y día | cotización en pesos, variación diaria y media móvil de 30 días |
| `spread_tasas_diario` | día | tasa de préstamos personales, tasa de plazo fijo y diferencia en puntos porcentuales |

## Decisiones de diseño

**Bronze solo agrega, nunca modifica.** Cada carga lleva `batch_id` e `ingest_ts`, y se guardan los bytes originales de la respuesta. Cualquier corrección ocurre en silver, así se puede reprocesar sin volver a llamar a la API.

**Carga incremental con marca de agua tomada de silver.** Para cada serie se consulta la última fecha cargada y se descarga solo desde ahí, con una ventana de solapamiento de 7 días para absorber correcciones del BCRA. Si una ejecución falla, la siguiente repite el tramo faltante: el diseño se autorrepara. El catálogo y la metodología se refrescan solo los lunes, porque cambian poco.

**Idempotencia.** Silver conserva, para cada clave, el valor del lote más reciente. Ejecutar el pipeline dos veces seguidas no duplica datos.

**Silver y gold se reconstruyen completos en cada corrida.** Con este volumen (menos de 25.000 filas) es más simple y más seguro que un `MERGE`. Si los datos crecieran, el paso siguiente sería hacerlos incrementales con `MERGE INTO`.

**Validar antes de publicar.** Silver y gold no escriben directamente sobre las tablas finales: primero generan tablas de staging (`<tabla>__stg`), ejecutan sobre ellas los controles de calidad y solo si todos pasan las publican con `CREATE OR REPLACE TABLE ... AS SELECT` y eliminan el staging. Si un control falla, la tarea falla y el dashboard sigue leyendo la última versión buena. Los comentarios de tablas y columnas se aplican al final, porque el reemplazo de una tabla borra sus comentarios.

**Variaciones según el tipo de serie.** Las tasas se comparan en **puntos porcentuales** y el resto de las series en **porcentaje**. Decir que una tasa "subió 10%" cuando pasó de 30% a 33% es ambiguo; el campo `tipo_variacion` deja explícito cuál se aplica.

**El mes en curso se marca como parcial** (`es_mes_parcial`) para que no se interprete como un mes cerrado.

**Cotizaciones.** `tipo_cotizacion` es pesos por unidad de moneda y `tipo_pase` es dólares por unidad. En gold se exponen como `pesos_por_unidad` y `usd_por_unidad`. Para el dólar, la API informa el pase en 0 (no aplica), que se convierte en nulo.

**No se usaron claves con `RELY`.** Databricks sugiere declarar claves primarias con esa opción para eliminar agregaciones, pero el control de unicidad del pipeline *es* esa agregación. Con `RELY`, el optimizador daría por cumplida la propiedad que se quiere verificar, y la documentación advierte que apoyarse en una restricción que no se cumple puede dar resultados incorrectos.

## Calidad de datos y particularidades encontradas

- **Paginación del catálogo.** En el catálogo, el campo `count` de la respuesta no es el total sino lo que queda desde el `offset` actual. Cortar con `offset >= count` perdía más de mil variables. El corte correcto es cuando una página trae menos filas que el `limit`.
- **219 series con fecha de último dato nula**, todas de la categoría "Tasas de interés de préstamos". En lugar de descartarlas, se marcan con `tiene_datos = false`.
- **Texto del catálogo.** Algunas descripciones traen un guion blando (U+00AD) invisible, que se elimina en silver.
- **Moneda duplicada.** El código `NIO` aparece dos veces con denominaciones distintas (`CORDOBAS` y `CORDOBA NICARAGUENSE`). Se conserva la más descriptiva, con desempate determinista.
- **Periodicidades distintas.** La UVA es calendario (incluye fines de semana); el resto son días hábiles y llegan hasta fechas distintas, por lo que no se alinean por fecha salvo en el spread.
- **Controles automáticos** en silver y gold: fechas nulas fuera de la categoría esperada, valores o fechas faltantes, series sin catálogo y claves duplicadas. Se ejecutan sobre el staging y un control fallido hace fallar la tarea antes de publicar.
- **Documentación en el catálogo.** Las tablas de gold tienen descripción y comentarios en sus columnas principales, visibles en Unity Catalog.

## Orquestación

Un job de Databricks con cuatro tareas encadenadas sobre cómputo serverless:

```
Ingesta  →  Carga_Bronze  →  Silver  →  Gold
```

Una ejecución completa tarda entre 2 y 3 minutos. El job corre una vez por día a las **10:00 (America/Buenos_Aires)**, con reintentos automáticos por tarea y notificación por correo ante fallos.

El proyecto corre en **Databricks Free Edition**, que solo ofrece cómputo serverless, un SQL warehouse de tamaño mínimo y un máximo de 5 tareas concurrentes, sin garantías de disponibilidad. Por eso el pipeline se diseñó liviano y el código vive en este repositorio.

## Dashboard (Power BI)

Se conecta a `bcra.gold` en modo **Importar**, con una tabla de calendario compartida y la tabla `indicadores` relacionada con los hechos.

| Página | Contenido |
|---|---|
| **Resumen** | Dólar oficial, reservas, base monetaria, depósitos y spread, con la evolución del dólar y su media móvil |
| **Tasas** | Evolución de las cinco tasas, spread referencial y tabla de últimos valores |
| **Liquidez y depósitos** | Base monetaria, depósitos y reservas (un gráfico por moneda) y variación interanual |

![Tasas](docs/img/dashboard_tasas.jpg)
![Liquidez y depósitos](docs/img/dashboard_liquidez.jpg)

El archivo `powerbi/bcra_monitor.pbix` incluye los datos importados y el tema de colores (`powerbi/bcra_tema.json`).

## Salvedades de interpretación

- **El spread es referencial.** Ambas tasas son de operaciones nuevas del período, en pesos, a tasa fija y nominal anual, ponderadas por monto. Pero los depósitos son a 30 días y los préstamos personales suelen tener plazos mayores, así que la diferencia no es un margen puro.
- **Las series en pesos están en términos nominales.** Sus variaciones interanuales incluyen la inflación y no equivalen a crecimiento real.
- **Los depósitos en dólares** corresponden al total de sectores, no solo a ahorro de particulares.

## Limitaciones conocidas

- **La fecha de corte de la ingesta usa UTC.** Una ejecución manual hecha pasadas las 21:00 en Buenos Aires pide al BCRA una fecha del día siguiente y la API responde 400. La ejecución programada de las 10:00 no se ve afectada. La corrección es calcular la fecha con la zona horaria `America/Argentina/Buenos_Aires`.
- **La carga a bronze relee todo el histórico en cada corrida** y descarta lo ya cargado por `batch_id`. Con este volumen es aceptable; con más datos convendría Auto Loader.
- **Free Edition no ofrece garantías de disponibilidad**, por lo que una ejecución programada puede no lanzarse.

## Estructura del repositorio

```
├── notebooks/
│   ├── 00_setup.py           # (SQL) catálogo, esquemas, volumen y tablas
│   ├── 01_ingesta_api.py     # API → volumen, carga incremental, log
│   ├── 02_carga_bronze.py    # volumen → tablas bronze
│   ├── 03_silver.py          # limpieza, tipado, controles y publicación
│   └── 04_gold.py            # KPIs, variaciones, controles y publicación
├── powerbi/
│   ├── bcra_monitor.pbix
│   └── bcra_tema.json
├── docs/
│   └── img/                  # capturas del dashboard
├── README.md
└── README.es.md
```

## Cómo reproducirlo

1. Crear una cuenta de Databricks (alcanza con Free Edition) y un catálogo llamado `bcra`.
2. Ejecutar `00_setup.py` (celdas SQL) para crear esquemas, volumen y tablas de bronze y de control.
3. Crear la tabla `gold.indicadores` con los IDs de series a descargar. Los IDs se buscan en `silver.dim_variable` una vez cargado el catálogo.
4. Ejecutar los cuatro notebooks en orden, o crear un job con ellos encadenados y programarlo.
5. Conectar Power BI Desktop (Windows) al SQL warehouse con *Server hostname*, *HTTP path* y un token de acceso personal. **No subas el token al repositorio.**

## Stack

Databricks (Unity Catalog, Delta Lake, Jobs, serverless) · Apache Spark / PySpark · SQL · Python (`requests`) · Power BI · GitHub

## Próximos pasos

- Incorporar la API de **Régimen de Transparencia** para comparar comisiones y tasas por entidad.
- Silver y gold incrementales con `MERGE INTO`.
- Carga a bronze con Auto Loader y restricciones Delta (`NOT NULL`, `CHECK`) en silver.
- Definir el job como código con Declarative Automation Bundles.
- Más indicadores y monedas desde la tabla de configuración.

## Autor

**Leandro David Bechara** · Ingeniero en Sistemas de Información
[LinkedIn](https://www.linkedin.com/in/leandrodavidbechara) · [GitHub](https://github.com/LeandroDBechara)
