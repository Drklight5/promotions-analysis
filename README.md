# promotions-analysis

Pipeline de datos en **Databricks** para analizar el uso de promociones en los tickets de venta de **Taco Bueno**. El proyecto toma los CSV diarios de ventas del punto de venta (POS), los limpia y los transforma siguiendo una **arquitectura medallion** (bronze → silver → gold) en Unity Catalog, y publica vistas materializadas listas para análisis y segmentación de tiendas por comportamiento promocional.

## Pregunta de negocio

¿Dónde están las promociones? Es decir: qué proporción de tickets usa algún mecanismo de descuento, cuánto descuento se otorga, cómo cambió la forma de registrarlo en el POS a lo largo de 2025–2026, y qué tiendas se parecen entre sí por su uso de promociones, su patrón semanal y horario, y su mezcla de canales.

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
```

| Capa | Objeto(s) | Esquema | Grano | Documentación |
|---|---|---|---|---|
| Bronze | `tickets_bronze`, `ingesta_archivos` | `tacobueno.tickets` | Línea de menú | [docs/01_bronze.md](docs/01_bronze.md) |
| Silver | `tickets_silver` + 5 vistas `mv_silver_*` | `tacobueno.tickets` | Línea de menú | [docs/02_silver.md](docs/02_silver.md) |
| Gold | 5 vistas materializadas `mv_*` | `tacobueno.gold` | Ticket, tienda-día, tienda-periodo, mes | [docs/03_gold.md](docs/03_gold.md) |
| Validación | `08_validaciones.py` | — | — | [docs/04_validaciones.md](docs/04_validaciones.md) |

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
│   └── 04_validaciones.md          Controles de calidad V1–V5
├── dashboards/
│   └── Taco Bueno Promo KPIs.lvdash.json   Dashboard AI/BI de KPIs de promoción
└── etl_taco_bueno/                         Declarative Automation Bundle (DAB)
    ├── databricks.yml                        Configuración del bundle (targets dev/prod)
    ├── resources/
    │   ├── etl_taco_bueno.pipeline.yml              Definición del pipeline SDP "ETL Taco Bueno"
    │   └── etl_taco_bueno_file_arrival.job.yml      Job con gatillo file_arrival (espejo)
    └── src/etl_taco_bueno/
        ├── bronze/ventas_bronze.py          Auto Loader → tickets_bronze (SDP)
        ├── silver/ventas_silver.py          tickets_bronze → tickets_silver (SDP)
        ├── silver/01…05_mv_silver_*.sql     Vistas de evaluación bronze vs silver
        ├── gold/01_gold_setup.sql           CREATE SCHEMA tacobueno.gold (manual)
        ├── gold/02…06_*.sql                 Vistas materializadas gold
        ├── jobs/                            Versión batch (Databricks Jobs)
        │   ├── ticket_bronze.py                 Ingesta batch + inventario de archivos
        │   ├── ticket_silver.py                 Silver batch con métricas impresas
        │   └── 08_validaciones.py               Validaciones de la capa gold
        └── explorations/
            ├── 000_promos.ipynb                 EDA de promociones (origen de la lógica gold)
            └── 07_run_gold.py                   Ejecución manual de los .sql gold (supersedido)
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

## Resultados principales del EDA

El notebook `explorations/000_promos.ipynb` sustenta las reglas de la capa gold. Sus hallazgos clave son:

- La llave del ticket es confiable: el número de tickets distintos coincide entre bronze y la tabla limpia, y no hay nulos en la llave.
- El POS cambió entre noviembre de 2025 y enero de 2026: `check_number` pasa de 6 a 14 caracteres, desaparecen las líneas `Discount` y `void`, `item_discount` queda en 0 y la definición de `total` cambia (ecuación E1 en 2025, E3 en 2026).
- `total_discount > 0` es la única medida de promoción comparable en toda la serie. Desde diciembre de 2025 aparece un segundo mecanismo, las líneas `price_adjustment` ("Item Promo", con sufijos Coupon, OrderReduction y Bogo).
- Alrededor del 90 % de los tickets no usa ningún mecanismo de promoción.

## Autores

Desarrollado por [@Drklight5](https://github.com/Drklight5) y colaboradores.