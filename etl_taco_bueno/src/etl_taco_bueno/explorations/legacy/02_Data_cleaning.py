# Databricks notebook source
# MAGIC %md
# MAGIC # Limpieza y preparación de datos
# MAGIC
# MAGIC Transforma la tabla bronze (`tacobueno.discounts.ventas_bronze`) en una tabla limpia y tipada (`tacobueno.discounts.ventas_clean`) lista para análisis de **descuentos, precios, promociones, estacionalidad, lift y canibalización**.
# MAGIC
# MAGIC **Pipeline de limpieza:**
# MAGIC
# MAGIC Fase 1 - Segura: 
# MAGIC 1. Carga y casteo de tipos desde la tabla bronze
# MAGIC 2. Eliminación de columnas 100% nulas o constantes
# MAGIC 3. Deduplicacion de filas con precio o cantidad cero (preserva la formula del total)
# MAGIC
# MAGIC Fase 2 - En aprobación:
# MAGIC 4. Renombrado de `menu_item` nulo según `pos_code` (MODIFIER_NO, MODIFIER_EXTRA, UNNAMED_ITEM)
# MAGIC 5. Clasificación de filas (`row_type`): producto, price_adjustment, modificador, donación, propina, delivery, void
# MAGIC 6. Estandarización de campos categóricos (`report_group`, `tender_type`)
# MAGIC 7. Bandera de días parciales y tiendas de baja cobertura (sin eliminar filas)
# MAGIC 8. Enriquecimiento de dimensiones temporales
# MAGIC 9. Escritura a tabla Delta limpia y resumen
# MAGIC
# MAGIC **Criterio:** todo se procesa en Spark — nunca se traen las 85M de filas a pandas.

# COMMAND ----------

# DBTITLE 1,Setup
# ============ CONFIG INLINE (from 00_config) ============
# %run fails because the path has spaces; inlined config values directly.

CATALOG = "tacobueno"
SCHEMA  = "tickets"
VOLUME  = "ventas_csv"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

def t(nombre: str) -> str:
    return f"{CATALOG}.{SCHEMA}.{nombre}"

T_BRONZE = t("ventas_bronze")
T_CLEAN  = t("ventas_clean")

# Columnas
COLS_NUMERICAS   = ["total", "total_discount", "tax", "quantity", "menu_price", "item_discount"]
COLS_CATEGORICAS = ["store_id", "transaction_type", "order_voided", "item_voided", "pop", "pos_code"]
COLS_FECHA_HORA  = ["fecha", "begin_time", "end_time"]
LLAVE_TICKET     = ["store_id", "fecha", "check_number"]

# Formatos
FMT_FECHA = "M/d/yyyy"
FMT_HORA  = "h:mm a"

# Reglas
VALORES_NULOS = ["", "NULL", "null", "N/A", "NA", "-"]

# Cache
CACHE_TABLE = "vw_bronze_typed"
USE_CACHE = False

# Spark session
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# Imports
from pyspark.sql import functions as F, types as T, Window as W
from pyspark.sql.types import DateType, DecimalType, BooleanType, StringType

print(f"Config cargada | Bronze: {T_BRONZE} | Clean: {T_CLEAN}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga y casteo de tipos
# MAGIC
# MAGIC Carga la tabla bronze (todo en texto) y aplica casteo seguro a tipos nativos de Spark, reutilizando las listas del config (`COLS_NUMERICAS`, `COLS_CATEGORICAS`, `COLS_FECHA_HORA`).
# MAGIC
# MAGIC Los valores en `VALORES_NULOS` ("", "NULL", "null", "N/A", "NA", "-") se reemplazan por NULL antes de castear. Los montos y cantidades se castean a `DECIMAL(20,6)` con `try_cast` (Spark 3.5+); los fallos quedan como NULL.

# COMMAND ----------

# DBTITLE 1,1. Carga y casteo
# ──────────────────────────────────────────────────────────
# 1. Carga y casteo de tipos
# ──────────────────────────────────────────────────────────

df_bronze = spark.table(T_BRONZE)
schema = df_bronze.schema

# Metadata que se conserva sin casteo
META_COLS = {"_corrupt", "archivo_origen", "fecha_archivo", "ingesta_ts"}

# Valores nulos del config → NULL antes de castear
_NULL_VALUES = [v.lower() for v in VALORES_NULOS]

def clean_nulls(col_name: str):
    """Reemplaza strings en VALORES_NULOS (config) por NULL antes de castear."""
    return F.when(
        F.col(col_name).isNull() | F.lower(F.trim(F.col(col_name))).isin(_NULL_VALUES),
        F.lit(None)
    ).otherwise(F.col(col_name))

_HAS_TRY_CAST = hasattr(F, 'try_cast')
select_exprs = []

for field in schema.fields:
    name = field.name

    # Metadata: se conserva tal cual
    if name in META_COLS:
        select_exprs.append(F.col(name))
        continue

    # Fecha: to_date con formato del config
    if name == "fecha":
        select_exprs.append(F.to_date(clean_nulls(name), FMT_FECHA).alias(name))

    # Hora: se deja como STRING (se combina con fecha en sección 8)
    elif name in COLS_FECHA_HORA and name != "fecha":
        select_exprs.append(clean_nulls(name).alias(name))

    # Numéricas: try_cast a DECIMAL(20,6)
    elif name in COLS_NUMERICAS:
        if _HAS_TRY_CAST:
            select_exprs.append(F.try_cast(clean_nulls(name), DecimalType(20, 6)).alias(name))
        else:
            select_exprs.append(clean_nulls(name).cast(DecimalType(20, 6)).alias(name))

    # Resto (IDs, categóricas, report_group, tender_type, etc.): STRING limpio
    else:
        select_exprs.append(clean_nulls(name).alias(name))

df = df_bronze.select(*select_exprs)

n_rows_initial = df.count()
n_cols_initial = len(df.columns)

print(f"Tabla bronze cargada: {T_BRONZE}")
print(f"  Filas:    {n_rows_initial:,}")
print(f"  Columnas: {n_cols_initial}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Eliminación de columnas 100% nulas o constantes
# MAGIC
# MAGIC | Columna | Motivo |
# MAGIC |---|---|
# MAGIC | `time_card` | 100% nula (0 valores no-nulos en 85.2M filas) |
# MAGIC | `menu_item_ext_ref` | 100% nula |
# MAGIC | `total_rounding` | 100% nula |
# MAGIC | `_corrupt` | 100% nula, 0 filas corruptas detectadas |
# MAGIC | `order_voided` | Constante: siempre `0.0` (sin varianza, sin valor informativo) |
# MAGIC | `item_voided` | Utilizado en productos eliminados, no agrega valor al total ni se relaciona con otras variables|

# COMMAND ----------

# DBTITLE 1,2. Drop columnas nulas
# ──────────────────────────────────────────────────────────
# 2. Eliminación de columnas 100% nulas o constantes
# ──────────────────────────────────────────────────────────

COLS_DROP = ["time_card", "menu_item_ext_ref", "total_rounding", "_corrupt", "order_voided", "item_voided"]

# Verificar que existen antes de eliminar
cols_to_drop = [c for c in COLS_DROP if c in df.columns]
df = df.drop(*cols_to_drop)

n_cols_after_drop = len(df.columns)
print(f"Columnas eliminadas: {len(cols_to_drop)} → {cols_to_drop}")
print(f"Columnas restantes:  {n_cols_after_drop}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Deduplicacion de filas con precio o cantidad cero
# MAGIC
# MAGIC El 23.7% de las filas son duplicados exactos. Sin embargo, deduplicar todas las filas rompe la formula del `total` para el 26% de los tickets (el POS calculo el total incluyendo filas que se duplican).
# MAGIC
# MAGIC **Estrategia:** solo se deduplican las filas donde `menu_price = 0` OR `quantity = 0` (modificadores, componentes de combo, placeholders). Estas filas contribuyen $0 a `sum(qty x menu_price)`, por lo que eliminar sus duplicados **no afecta el total**. Las filas con precio y cantidad positivos se conservan todas.
# MAGIC
# MAGIC Resultados verificados:
# MAGIC - Se eliminan ~12M filas excesivas (14.2% del total)
# MAGIC - La formula `total = sum(qty x price)` se preserva (tax_included 43.1% sin cambio vs 21.9% con dedup completo)
# MAGIC - Solo 2.9% de tickets caen en "other" vs 26.1% con dedup completo

# COMMAND ----------

# DBTITLE 1,3. Dedup
# ──────────────────────────────────────────────────────────
# 3. Deduplicacion de filas con precio o cantidad cero
# ──────────────────────────────────────────────────────────
# Solo se deduplican filas donde menu_price = 0 OR quantity = 0.
# Estas filas contribuyen $0 a sum(qty x price), por lo que
# eliminar sus duplicados no afecta el total del ticket.
# Las filas con precio y cantidad positivos se conservan todas.

from pyspark.sql import functions as F

# Excluir metadata de ingesta del criterio de duplicado
meta_ingesta = {"archivo_origen", "fecha_archivo", "ingesta_ts"}
dedup_cols = [c for c in df.columns if c not in meta_ingesta]

# Criterio: filas con precio = 0 o cantidad = 0
is_zero_row = (F.col("menu_price") == 0) | (F.col("quantity") == 0)

df_zero = df.filter(is_zero_row)
df_nonzero = df.filter(~is_zero_row)

n_before_dedup = df.count()
n_nonzero = df_nonzero.count()
n_zero_before = df_zero.count()

# Dedup solo las filas cero
df_zero_dedup = df_zero.dropDuplicates(dedup_cols)
n_zero_after = df_zero_dedup.count()

# Recombinar
df = df_nonzero.unionAll(df_zero_dedup)

n_after_dedup = df.count()
n_removed_dedup = n_before_dedup - n_after_dedup
pct_removed_dedup = n_removed_dedup / n_before_dedup * 100

print(f"Filas antes del dedup:        {n_before_dedup:,}")
print(f"  Con precio/qty > 0:        {n_nonzero:,} (conservadas todas)")
print(f"  Con precio/qty = 0:        {n_zero_before:,}")
print(f"    Tras dedup:              {n_zero_after:,}")
print(f"    Exceso eliminado:         {n_zero_before - n_zero_after:,}")
print(f"Filas despues del dedup:     {n_after_dedup:,}")
print(f"Total eliminado:             {n_removed_dedup:,} ({pct_removed_dedup:.1f}%)")
print(f"\nLas filas con precio y cantidad positivos no se deduplican.")
print(f"La formula total = sum(qty x price) se preserva.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Filtrado de filas sin `menu_item`
# MAGIC
# MAGIC El 5.85% de las filas tienen `menu_item` nulo, vacío o "None". En lugar de eliminarlas, se renombran según el patrón de `pos_code` para preservar las filas y distinguir modificadores de ítems sin nombre:
# MAGIC
# MAGIC | `pos_code` patrón | Nuevo `menu_item` | Ejemplo |
# MAGIC |---|---|---|
# MAGIC | Empieza con `NO` | `MODIFIER_NO` | `"NO 001002"`, `"NO 001005"` |
# MAGIC | Empieza con `*No` | `MODIFIER_NO` | `"*No Tomatoes"`, `"*No lettuce"` |
# MAGIC | Empieza con `XT` | `MODIFIER_EXTRA` | `"XT 001004"` |
# MAGIC | Otro / numérico | `UNNAMED_ITEM` | todo lo demás |

# COMMAND ----------

# DBTITLE 1,4. Rename menu_item null
# ──────────────────────────────────────────────────────────
# 4. Renombrado de menu_item nulo según pos_code
# ──────────────────────────────────────────────────────────

n_before_menu = df.count()

# Identificar filas con menu_item nulo, vacío o "None"
is_menu_null = (
    F.col("menu_item").isNull()
    | (F.trim(F.col("menu_item")) == "")
    | (F.lower(F.trim(F.col("menu_item"))) == "none")
)

# Renombrar según el patrón de pos_code
df = df.withColumn(
    "menu_item",
    F.when(~is_menu_null, F.col("menu_item"))
    .when(
        F.col("pos_code").startswith("NO") | F.col("pos_code").startswith("*No"),
        "MODIFIER_NO")
    .when(F.col("pos_code").startswith("XT"), "MODIFIER_EXTRA")
    .otherwise("UNNAMED_ITEM")
)

n_after_menu = df.count()
n_renamed = df.filter(
    F.col("menu_item").isin("MODIFIER_NO", "MODIFIER_EXTRA", "UNNAMED_ITEM")
).count()

print(f"Filas antes del renombrado:   {n_before_menu:,}")
print(f"Filas renombradas:            {n_renamed:,}")
print("\n=== Distribución de menu_item renombrado ===")
df.filter(
    F.col("menu_item").isin("MODIFIER_NO", "MODIFIER_EXTRA", "UNNAMED_ITEM")
).groupBy("menu_item").count().orderBy(F.desc("count")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Clasificación de filas (`row_type`) y manejo de ceros
# MAGIC
# MAGIC El 46.8% de las filas tienen `menu_price ≤ 0` y el 9.5% tienen `quantity ≤ 0`. **No son errores**: son modificadores, componentes de combo, donaciones, propinas, cuotas de delivery y voids.
# MAGIC
# MAGIC Para no inflar las métricas de producto, se clasifica cada fila con `row_type`:
# MAGIC
# MAGIC | `row_type` | Criterio | Tratamiento |
# MAGIC |---|---|---|
# MAGIC | `void` | `transaction_type = 'Void'` | Excluir de ventas |
# MAGIC | `donation` | `menu_item` contiene "Donation" | Excluir de ventas |
# MAGIC | `tip` | `menu_item` contiene "Tip" | Excluir de ventas |
# MAGIC | `delivery_fee` | `menu_item` contiene "Delivery" | Excluir de ventas |
# MAGIC | `price_adjustment` | `menu_price < 0` AND `quantity > 0` (no clasificado arriba) | Trackear como descuento en análisis de promociones |
# MAGIC | `modifier` | `menu_price = 0` OR `quantity = 0` (no clasificado arriba) | Excluir de ventas, sin impacto en revenue |
# MAGIC | `product` | `menu_price > 0` AND `quantity > 0` (no clasificado arriba) | Incluir en ventas |
# MAGIC
# MAGIC El orden de evaluación importa — `price_adjustment` se evalúa antes que `modifier` para que las filas con precio negativo no caigan en el bucket de modifier.

# COMMAND ----------

# DBTITLE 1,5. Clasificación row_type
# ──────────────────────────────────────────────────────────
# 5. Clasificación de filas (row_type)
# ──────────────────────────────────────────────────────────

df = df.withColumn(
    "row_type",
    F.when(F.col("transaction_type") == "Void", "void")
    .when(F.col("menu_item").rlike("(?i)donation"), "donation")
    .when(F.col("menu_item").rlike(r"(?i)\btip\b"), "tip")
    .when(F.col("menu_item").rlike("(?i)delivery"), "delivery_fee")
    .when((F.col("menu_price") < 0) & (F.col("quantity") > 0), "price_adjustment")
    .when((F.col("menu_price") == 0) | (F.col("quantity") == 0), "modifier")
    .otherwise("product")
)

# Resumen de la clasificación
print("=== Distribución de row_type ===")
df.groupBy("row_type").count().orderBy(F.desc("count")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Estandarización de campos categóricos
# MAGIC
# MAGIC | Campo | Problema | Acción |
# MAGIC |---|---|---|
# MAGIC | `report_group` | 29% nulo (solo existe en archivos versión B de encabezado) | Rellenar nulos con `"unknown"` |
# MAGIC | `tender_type` | 87.6% nulo, 131 valores mezclados (marcas, denominaciones, combinaciones) | Rellenar nulos con `"unknown"`; categorización fina queda pendiente |

# COMMAND ----------

# DBTITLE 1,6. Estandarización categóricos
# ──────────────────────────────────────────────────────────
# 6. Estandarización de campos categóricos
# ──────────────────────────────────────────────────────────

df = (df
    # report_group: nulo → "unknown" (esperado en versión A)
    .withColumn("report_group",
        F.coalesce(F.col("report_group"), F.lit("unknown")))

    # tender_type: nulo → "unknown" (categorización pendiente)
    .withColumn("tender_type",
        F.coalesce(F.col("tender_type"), F.lit("unknown")))
)

print("Estandarización completada:")
print("  report_group: nulos → 'unknown'")
print("  tender_type: nulos → 'unknown'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Bandera de días parciales y tiendas de baja cobertura
# MAGIC
# MAGIC **No se eliminan filas.** Se añaden banderas booleanas para que el análisis posterior decida qué excluir según el contexto.
# MAGIC
# MAGIC **Días parciales** (sesgan totales diarios y métricas de estacionalidad):
# MAGIC - 26-nov-2025: 255 filas, 2 tiendas
# MAGIC - 25-ene-2026: 53K filas, 100 tiendas
# MAGIC
# MAGIC **Tiendas de baja cobertura** (no tienen suficiente historial para lift y estacionalidad):
# MAGIC - 4 tiendas con solo 3–4 meses de datos
# MAGIC - Se mantiene `UMBRAL_MESES_MIN = 6` meses como mínimo para análisis estacional
# MAGIC
# MAGIC **Uso downstream:**
# MAGIC - Análisis de estacionalidad / tendencias: filtrar `is_partial_day = false AND is_low_coverage_store = false`
# MAGIC - Análisis de promos / descuentos: usar todas las filas (las promos son raras, cada dato cuenta)
# MAGIC - Totales de revenue: usar todas las filas pero marcar periodos incompletos en el output

# COMMAND ----------

# DBTITLE 1,7. Días parciales y tiendas
# ──────────────────────────────────────────────────────────
# 7. Bandera de días parciales y tiendas de baja cobertura
# ──────────────────────────────────────────────────────────
# No se eliminan filas. Se añaden banderas para que el análisis
# posterior decida qué excluir según el contexto.

# ── Días parciales detectados en el EDA ───────────────────
PARTIAL_DAYS = ["2025-11-26", "2026-01-25"]

df = df.withColumn(
    "is_partial_day",
    F.col("fecha").cast("string").isin(PARTIAL_DAYS)
)

n_partial = df.filter(F.col("is_partial_day")).count()
print(f"Días parciales marcados: {PARTIAL_DAYS}")
print(f"  Filas marcadas: {n_partial:,}")

# ── Tiendas de baja cobertura ────────────────────────────
# Marcar tiendas con < UMBRAL_MESES_MIN meses de datos
UMBRAL_MESES_MIN = 6

meses_por_tienda = (
    df.withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
      .groupBy("store_id")
      .agg(F.countDistinct("anio_mes").alias("n_meses"))
)

tiendas_baja = (
    meses_por_tienda
    .filter(F.col("n_meses") < UMBRAL_MESES_MIN)
    .select("store_id")
)

df = df.join(
    tiendas_baja.withColumn("is_low_coverage_store", F.lit(True)),
    on="store_id",
    how="left"
)
df = df.withColumn(
    "is_low_coverage_store",
    F.coalesce(F.col("is_low_coverage_store"), F.lit(False))
)

n_low_cov = df.filter(F.col("is_low_coverage_store")).count()
n_tiendas_low = df.filter(F.col("is_low_coverage_store")).select(F.countDistinct("store_id")).collect()[0][0]
n_tiendas_total = df.select(F.countDistinct("store_id")).collect()[0][0]
print(f"\nTiendas de baja cobertura (<{UMBRAL_MESES_MIN} meses): {n_tiendas_low} de {n_tiendas_total}")
print(f"  Filas marcadas: {n_low_cov:,}")
print(f"\nNinguna fila fue eliminada. Usar is_partial_day e is_low_coverage_store para filtrar downstream.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Enriquecimiento de dimensiones temporales
# MAGIC
# MAGIC Combina `fecha` + `begin_time` para crear un timestamp de transacción (`transaction_ts`).
# MAGIC Extrae hora, día de la semana, día del mes, mes y año para análisis de estacionalidad, picos horarios y patrones por día de semana.
# MAGIC
# MAGIC El formato de `begin_time` es `"h:mm AM/PM"` (ej. `"10:00 AM"`).

# COMMAND ----------

# DBTITLE 1,8. Dimensiones temporales
# ──────────────────────────────────────────────────────────
# 8. Dimensiones temporales
# ──────────────────────────────────────────────────────────

# Combinar fecha + begin_time → timestamp
df = df.withColumn(
    "transaction_ts",
    F.to_timestamp(
        F.concat_ws(" ", F.col("fecha").cast("string"), F.col("begin_time")),
        "yyyy-MM-dd h:mm a"
    )
)

# Extraer componentes temporales
df = (df
    .withColumn("hora", F.hour("transaction_ts"))
    .withColumn("dia_semana", F.dayofweek("transaction_ts"))   # 1=domingo, 7=sábado
    .withColumn("dia_mes", F.dayofmonth("transaction_ts"))
    .withColumn("mes", F.month("transaction_ts"))
    .withColumn("anio", F.year("transaction_ts"))
    .withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
)

n_ts_nulls = df.filter(F.col("transaction_ts").isNull()).count()
print(f"Timestamps creados. Nulos en transaction_ts: {n_ts_nulls:,}")
print("Columnas temporales añadidas: hora, dia_semana, dia_mes, mes, anio, anio_mes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Escritura y resumen
# MAGIC
# MAGIC Escribe la tabla limpia a `tacobueno.discounts.ventas_clean` (formato Delta) e imprime un resumen comparativo antes/después de toda la limpieza.

# COMMAND ----------

# DBTITLE 1,9. Escritura y resumen
# ──────────────────────────────────────────────────────────
# 9. Escritura y resumen
# ──────────────────────────────────────────────────────────

n_final = df.count()
n_cols_final = len(df.columns)

# Escribir tabla limpia
(df.write.format("delta")
   .mode("overwrite")
   .option("overwriteSchema", "true")
   .saveAsTable(T_CLEAN))

spark.sql(f"""COMMENT ON TABLE {T_CLEAN} IS
 'Limpia y tipada. 1 fila = 1 línea de menú. Derivada de ventas_bronze tras:
  drop de columnas nulas/constantes, dedup solo filas con precio o cantidad cero (preserva total), renombrado de menu_item nulo,
  clasificación row_type, estandarización de categóricos,
  bandera de días parciales y tiendas de baja cobertura (sin eliminar filas), enriquecimiento temporal.
  Ver notebook 02_Data_cleaning para el pipeline completo.'""")

# Resumen comparativo
print("=" * 60)
print("  RESUMEN DE LIMPIEZA")
print("=" * 60)
print(f"  Filas iniciales (bronze):   {n_rows_initial:>15,}")
print(f"  Filas tras dedup:           {n_after_dedup:>15,}")
print(f"  Filas tras rename menu:     {n_after_menu:>15,}  ({n_renamed:,} renombradas)")
print(f"  Filas finales (clean):      {n_final:>15,}")
print(f"  Columnas iniciales:         {n_cols_initial:>15}")
print(f"  Columnas finales:           {n_cols_final:>15}")
print(f"  Reducción de filas:         {(1 - n_final/n_rows_initial)*100:>14.1f}%")
print("=" * 60)
print(f"  Tabla escrita: {T_CLEAN}")