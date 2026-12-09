# promotions-analysis

Pipeline de datos en **Databricks** para medir el retorno de las promociones de **Taco Bueno** y reasignar su presupuesto. El proyecto toma los CSV diarios de ventas del punto de venta (POS), los limpia y transforma con una **arquitectura medallion** (bronze → silver → gold) en Unity Catalog, valida la calidad, estima el retorno incremental por segmento y optimiza la asignación del mismo presupuesto entre canales, franjas horarias y perfiles de tienda.

## Pregunta de negocio

¿Dónde rinde el descuento y cómo reasignar el MISMO presupuesto entre canales, franjas horarias y perfiles de tienda para maximizar ventas incrementales?

"Rinde" = $1 de descuento trae más de $1 de venta incremental. Las cifras finales se reportan solo para **P3** (desde 2026-02-01, POS nuevo); P1 (< 2025-11-01) y P2 (nov–ene, transición) se usan solo como contexto — el POS cambió el registro y no son comparables. Moneda: **USD**. Los hallazgos que motivan el modelo están en [docs/hallazgos.md](docs/hallazgos.md).

## Arquitectura

```mermaid
flowchart LR
    CSV["CSV diarios POS<br/>/Volumes/tacobueno/tickets/ventas_csv<br/>(597 archivos, 3 versiones de header)"]
    B["tickets_bronze<br/>1 fila = 1 línea de menú<br/>todo STRING"]
    S["tickets_silver<br/>1 fila = 1 línea de menú<br/>tipada, limpia, con banderas"]
    TB["gold.mv_tickets_base<br/>1 fila = 1 ticket"]
    TD["gold.mv_tienda_dia<br/>tienda × día"]
    TDC["gold.mv_tienda_dia_canal<br/>tienda × día × canal"]
    TV["gold.mv_tienda_variables<br/>tienda × periodo"]
    PR["gold.mv_promo_resumen_mes<br/>mes"]
    QS["Vistas de evaluación silver<br/>mv_silver_*"]
    V["08_validaciones.py<br/>V1–V5"]

    CSV --> B --> S --> TB
    TB --> TD --> TV
    TB --> TDC
    TB --> PR
    B --> QS
    S --> QS
    TB & TD & TDC & TV --> V
V --> M["ml.retorno_segmento<br/>Modelo de retorno por $1<br/>(canal × franja × perfil)"]
    M --> O["ml.plan_asignacion<br/>Optimizador mismo presupuesto<br/>±50% por segmento"]
    O --> D["Dashboard<br/>Taco Bueno Promo KPIs"]
    ```

| Capa | Objeto(s) | Esquema | Grano | Documentación |
|---|---|---|---|---|
| Bronze | `tickets_bronze`, `ingesta_archivos` | `tacobueno.tickets` | Línea de menú | [docs/01_bronze.md](docs/01_bronze.md) |
| Silver | `tickets_silver` + 5 vistas `mv_silver_*` | `tacobueno.tickets` | Línea de menú | [docs/02_silver.md](docs/02_silver.md) |
| Gold | 5 vistas materializadas `mv_*` | `tacobueno.gold` | Ticket, tienda-día, tienda-periodo, mes | [docs/03_gold.md](docs/03_gold.md) |
| Validación | `08_validaciones.py` (→ `gold.dq_historial`) | — | — | [docs/04_validaciones.md](docs/04_validaciones.md) |
| Modelo | `ml.retorno_segmento`, `ml.escenarios`, `ml.plan_asignacion` | `tacobueno.ml` | canal × franja × perfil | — |

La descripción completa del flujo, las reglas de negocio transversales y los periodos de análisis están en [docs/00_proceso_de_datos.md](docs/00_proceso_de_datos.md).

## Estructura del repositorio

```
promotions-analysis/
├── README.md
├── docs/
│   ├── 00_proceso_de_datos.md      Visión general del flujo y reglas transversales
│   ├── 01_bronze.md                Ingesta de CSV crudos
│   ├── 02_silver.md                Limpieza, tipado y banderas
│   ├── 03_gold.md                  Vistas materializadas de consumo
│   ├── 04_validaciones.md          Controles de calidad V1–V5
│   └── hallazgos.md                Hallazgos del EDA con cifras y notebooks de origen
├── dashboards/
│   └── Taco Bueno Promo KPIs.lvdash.json   Dashboard AI/BI (Overview, Drivers, Efficiency,
│                                           Data Health, Modelo)
└── etl_taco_bueno/                         Declarative Automation Bundle (DAB)
    ├── databricks.yml                        Configuración del bundle (targets dev/prod)
    ├── resources/
    │   ├── etl_taco_bueno.pipeline.yml              Definición del pipeline SDP "ETL Taco Bueno"
    │   └── etl_taco_bueno_file_arrival.job.yml      Job con gatillo file_arrival
    └── src/etl_taco_bueno/
        ├── bronze/ventas_bronze.py          Auto Loader → tickets_bronze (SDP)
        ├── silver/ventas_silver.py          tickets_bronze → tickets_silver (SDP)
        ├── silver/01…05_mv_silver_*.sql     Vistas de evaluación bronze vs silver
        ├── gold/01_gold_setup.sql           CREATE SCHEMA tacobueno.gold (manual)
        ├── gold/02…07_*.sql                 Vistas materializadas gold (07 = panel franja)
        ├── jobs/                            Scripts operativos (Databricks Jobs)
        │   ├── ticket_bronze.py                 Ingesta batch + inventario de archivos
        │   ├── ticket_silver.py                 Silver batch con métricas impresas
        │   └── 08_validaciones.py               Validaciones V1–V5 → gold.dq_historial
        └── explorations/
            ├── 07_run_gold.py                   Ejecución manual de los .sql gold (supersedido)
            ├── eda/                             EDA vigente (1 notebook por tema)
            │   ├── 01_calidad                  Desfase de fecha, días parciales, huecos
            │   ├── 02_promos                   Cambio de registro del POS, alcance de promos
            │   ├── 03_promos_react             Reacción de tiendas y canales a promos
            │   ├── 04_perfiles                 Clusters de tiendas y elasticidad
            │   ├── 05_lift                      Lift de tráfico vs gasto por periodo
            │   ├── 06_canibalizacion           Canibalización en salón (tijeras, dosis-respuesta)
            │   ├── 07_asignacion               Eficiencia del $ de descuento (canal, dow, tienda)
            │   └── 08_estacionalidad           Índice mensual, like-for-like, día de semana
            └── legacy/                          Versiones viejas (descartadas, solo referencia)
```

El proyecto tiene **dos implementaciones** de bronze y silver con la misma lógica:

- **`etl_taco_bueno/src/etl_taco_bueno/{bronze,silver,gold}/`** usa Spark Declarative Pipelines (`pyspark.pipelines`). Es la implementación principal: bronze ingiere con Auto Loader en streaming y silver y gold son vistas materializadas que el pipeline refresca.
- **`jobs/`** son scripts batch que reescriben las tablas completas (`mode("overwrite")`) e imprimen conteos de control en cada paso. Sirven como referencia, para depurar y para correr la validación como tarea de un Job.

## Requisitos

- Workspace de Databricks con **Unity Catalog** habilitado.
- Un runtime compatible con **Spark Declarative Pipelines** (Lakeflow) y con `try_cast` (Spark 3.5+ / DBR 14+). El silver usa `cast` normal como respaldo si `try_cast` no existe.
- Permisos para crear objetos en el catálogo `tacobueno` y los esquemas `tickets` y `gold`.
- Los CSV de ventas cargados en el volumen `/Volumes/tacobueno/tickets/ventas_csv`.

## Puesta en marcha

1. **Crear catálogo, esquemas y volumen** (una sola vez). El esquema gold no se puede crear dentro del pipeline:

   ```sql
   CREATE CATALOG IF NOT EXISTS tacobueno;
   CREATE SCHEMA  IF NOT EXISTS tacobueno.tickets;
   CREATE SCHEMA  IF NOT EXISTS tacobueno.gold
     COMMENT 'Capa gold: vistas materializadas de tickets y agregados de promociones.';
   CREATE VOLUME  IF NOT EXISTS tacobueno.tickets.ventas_csv;
   ```

2. **Subir los CSV** al volumen `ventas_csv`. Los nombres de archivo deben contener la fecha en formato `MM-dd-yyyy`, porque de ahí se deriva `fecha_archivo`.

3. **Crear el pipeline SDP** "ETL Taco Bueno":
   - Catálogo `tacobueno`, esquema por defecto `tickets`.
   - Definición en `etl_taco_bueno/resources/etl_taco_bueno.pipeline.yml` (bundle DAB "etl_taco_bueno"). El job `ETL Taco Bueno - File Arrival` dispara el update cuando llega un CSV nuevo al volumen.
   - Ejecutar un *update* completo. El pipeline resuelve las dependencias entre tablas y vistas.

4. **Validar**: correr `jobs/08_validaciones.py` como tarea posterior al update del pipeline dentro del mismo Job. Si falla V1, V2, V3 o V4, la tarea termina con `AssertionError`.

### Alternativa batch (sin pipeline)

Ejecutar en orden, como tareas de un Job o en un notebook:

1. `jobs/ticket_bronze.py`
2. `jobs/ticket_silver.py`
3. `explorations/07_run_gold.py` (antes, ajustar `GOLD_DIR` a la ruta del workspace)
4. `jobs/08_validaciones.py`

## Datos de entrada

CSV diarios exportados del POS de Taco Bueno, de 2025 a 2026: 597 archivos con tres versiones de encabezado (19, 21 y 22 columnas). Cada fila es una línea de menú de un ticket. Un ticket se identifica por la llave `store_id | fecha | check_number`.

## Flujo de extremo a extremo

1. **CSV → Pipeline**: los 597 CSV diarios del POS llegan a `/Volumes/tacobueno/tickets/ventas_csv`; el job `ETL Taco Bueno - File Arrival` (gatillo `file_arrival`) dispara el pipeline SDP "ETL Taco Bueno" (bronze Auto Loader → silver tipado con banderas → gold: `mv_tickets_base`, `mv_tienda_dia`, `mv_tienda_dia_canal`, `mv_tienda_variables`, `mv_promo_resumen_mes`, `mv_panel_franja`).
2. **Validaciones**: `08_validaciones.py` (V1–V5) corre tras el update, escribe el resultado en `gold.dq_historial` y soporta `--forzar_falla`.
3. **Modelo**: notebook de modelo registra en MLflow y produce `ml.retorno_segmento` (retorno por $1 con IC y semáforo por canal × franja × perfil; tratamiento = terciles de intensidad de descuento dentro de tienda, placebo con tratamiento adelantado, LinearDML o regresión con efectos fijos).
4. **Optimizador**: `scipy linprog` con el mismo presupuesto, ±50 % por segmento, maximizando el límite inferior del retorno → `ml.plan_asignacion` y `ml.escenarios` (−30 % a +30 %).
5. **Dashboard**: "Taco Bueno Promo KPIs" (USD) muestra el monitoreo, el semáforo del modelo, el plan y un simulador de escenarios; se refresca al final del job.

## Resultados principales del EDA

Los hallazgos completos, con cifras y notebooks de origen, están en [docs/hallazgos.md](docs/hallazgos.md). Resumen:

- La fecha de archivo va un día adelantada respecto a la fecha de negocio (597/597); el día parcial es 2025-11-26 — aplicar shift `fecha + 1` antes de usar día de la semana.
- El POS cambió entre nov 2025 y feb 2026 (`item_discount` → 0, sin líneas `Discount`); `total_discount > 0` es la única señal comparable; ~90 % de los tickets no usa promoción.
- P3: drive_thru rinde $58.5 de venta por $ de descuento; salón solo $15.5 con la mayor profundidad (canibalización: ticket salón $15.09 → $13.15 mientras el de la cadena sube); el lunes concentra $459K de descuento con la peor eficiencia ($24.6/$).
- La estacionalidad es suave (índice 90–106 por tienda-día) y el efecto de revenue en P3 es casi todo estacional (−83 % con FE de semana) — el modelo causal es necesario antes de reasignar.

## Autores

Desarrollado por [@Drklight5](https://github.com/Drklight5) y colaboradores.