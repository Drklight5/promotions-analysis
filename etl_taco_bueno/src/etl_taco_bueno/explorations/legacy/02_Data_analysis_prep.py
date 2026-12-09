# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Preparacion para analisis
# MAGIC
# MAGIC Carga la tabla silver (`tacobueno.discounts.ventas_clean`) y crea vistas y banderas listas para análisis de:
# MAGIC
# MAGIC 1. **Ventas** — revenue, volumens y segmentacion por canal
# MAGIC 2. **Promociones** — items con descuento, LTO y price_adjustment
# MAGIC 3. **Precios** — cambios de precio por producto y tienda
# MAGIC 4. **Canibalizacion** — comparar ventas de productos promovidos vs no promovidos
# MAGIC 5. **Estacionalidad** — patrones por mes, dia de semana y hora
# MAGIC 6. **Lift** — baseline vs treatment period
# MAGIC
# MAGIC **Este notebook no hace analisis.** Solo prepara los datos y documenta ejemplos de como filtrarlos.

# COMMAND ----------

# DBTITLE 1,Setup
# ============ SETUP ============
from pyspark.sql import functions as F, Window as W

T_CLEAN = "tacobueno.discounts.ventas_clean"

spark.sql("USE CATALOG tacobueno")
spark.sql("USE SCHEMA tickets")

df = spark.table(T_CLEAN)

print(f"Tabla cargada: {T_CLEAN}")
print(f"  Filas: {df.count():,}")
print(f"  Columnas: {len(df.columns)}")
print(f"  Rango fecha: {df.agg(F.min('fecha'), F.max('fecha')).collect()[0]}")

# COMMAND ----------

# DBTITLE 1,1. Ventas (md)
# MAGIC %md
# MAGIC ## 1. Ventas
# MAGIC
# MAGIC **Filtros clave:**
# MAGIC - `row_type = 'product'` — excluye modificadores, voids, donaciones, etc.
# MAGIC - `is_partial_day = false` — excluye dias con cobertura incompleta
# MAGIC - `is_low_coverage_store = false` — excluye tiendas con < 6 meses de datos
# MAGIC
# MAGIC **Columnas utiles:** `store_id`, `fecha`, `check_number`, `pop`, `menu_item`, `quantity`, `menu_price`, `total`
# MAGIC
# MAGIC **Metrica base:** `revenue = quantity * menu_price`

# COMMAND ----------

# DBTITLE 1,1. Ventas (code)
# ============ 1. VENTAS ============
# Vista de ventas netas: solo productos, sin dias parciales, sin tiendas de baja cobertura
v_sales = (
    df
    .filter(F.col("row_type") == "product")
    .filter(F.col("is_partial_day") == False)
    .filter(F.col("is_low_coverage_store") == False)
    .withColumn("revenue", F.col("quantity") * F.col("menu_price"))
)
v_sales.createOrReplaceTempView("v_sales")

print("Vista v_sales creada (productos, sin dias parciales, sin baja cobertura)")
print(f"  Filas: {v_sales.count():,}")

# --- EJEMPLOS DE USO ---
# Revenue por tienda y mes
# v_sales.groupBy("store_id", "anio_mes").agg(
#     F.sum("revenue").alias("revenue"),
#     F.sum("quantity").alias("units"),
#     F.countDistinct("check_number").alias("tickets")
# ).orderBy("store_id", "anio_mes").show()

# Revenue por canal (pop)
# v_sales.groupBy("pop").agg(
#     F.sum("revenue").alias("revenue"),
#     F.countDistinct("check_number").alias("tickets")
# ).orderBy(F.desc("revenue")).show()

# Top 20 productos por revenue
# v_sales.groupBy("menu_item").agg(
#     F.sum("revenue").alias("revenue"),
#     F.sum("quantity").alias("units")
# ).orderBy(F.desc("revenue")).show(20)

# COMMAND ----------

# DBTITLE 1,2. Promociones (md)
# MAGIC %md
# MAGIC ## 2. Promociones
# MAGIC
# MAGIC **Filtros clave:**
# MAGIC - `item_discount > 0` — descuento explicito en el item
# MAGIC - `total_discount > 0` — descuento a nivel ticket
# MAGIC - `row_type = 'price_adjustment'` — precio negativo (descuento oculto no rastreado por item_discount)
# MAGIC - `report_group` contiene "LTO" o "Promo" — grupos de productos con promocion
# MAGIC
# MAGIC **Bandera:** `is_promo = (item_discount > 0) OR (row_type = 'price_adjustment') OR report_group LIKE '%Promo%' OR report_group LIKE '%LTO%'`

# COMMAND ----------

# DBTITLE 1,2. Promociones (code)
# ============ 2. PROMOCIONES ============
# Vista de items con promocion/descuento
v_promo = (
    df
    .filter(F.col("row_type").isin("product", "price_adjustment"))
    .withColumn("is_promo",
        (F.col("item_discount") > 0) |
        (F.col("row_type") == "price_adjustment") |
        (F.col("report_group").like("%Promo%")) |
        (F.col("report_group").like("%LTO%"))
    )
    .withColumn("revenue", F.col("quantity") * F.col("menu_price"))
    .withColumn("discount_value",
        F.col("item_discount") +
        F.when(F.col("row_type") == "price_adjustment", F.abs(F.col("menu_price") * F.col("quantity"))).otherwise(0)
    )
)
v_promo.createOrReplaceTempView("v_promo")

n_promo = v_promo.filter(F.col("is_promo")).count()
print(f"Vista v_promo creada")
print(f"  Filas con promo: {n_promo:,}")

# --- EJEMPLOS DE USO ---
# Descuentos por mes y tipo
# v_promo.filter(F.col("is_promo")).groupBy("anio_mes", "row_type").agg(
#     F.sum("discount_value").alias("discount_total"),
#     F.count("*").alias("items_promo")
# ).orderBy("anio_mes").show()

# Promos por report_group
# v_promo.filter(F.col("is_promo")).groupBy("report_group").agg(
#     F.sum("discount_value").alias("discount"),
#     F.sum("revenue").alias("revenue")
# ).orderBy(F.desc("discount")).show()

# Items con price_adjustment (descuento oculto)
# v_promo.filter(F.col("row_type") == "price_adjustment").select(
#     "fecha", "store_id", "menu_item", "menu_price", "quantity", "pop"
# ).limit(20).show()

# COMMAND ----------

# DBTITLE 1,3. Precios (md)
# MAGIC %md
# MAGIC ## 3. Precios
# MAGIC
# MAGIC **Filtros clave:**
# MAGIC - `row_type = 'product'` — solo productos con precio positivo
# MAGIC - `menu_price > 0` — excluir precios cero
# MAGIC
# MAGIC **Analisis:** detectar cambios de precio por producto y tienda a lo largo del tiempo.
# MAGIC Usar `Window` con `lag()` para comparar el precio actual con el anterior.

# COMMAND ----------

# DBTITLE 1,3. Precios (code)
# ============ 3. PRECIOS ============
# Vista de precios por producto/tienda/fecha (sin duplicados de precio)
v_pricing = (
    df
    .filter((F.col("row_type") == "product") & (F.col("menu_price") > 0))
    .groupBy("store_id", "menu_item", "fecha")
    .agg(
        F.first("menu_price").alias("price"),
        F.sum("quantity").alias("units_sold"),
        F.sum(F.col("quantity") * F.col("menu_price")).alias("revenue")
    )
)

# Detectar cambios de precio
w_price = W.partitionBy("store_id", "menu_item").orderBy("fecha")
v_pricing = v_pricing.withColumn("prev_price", F.lag("price").over(w_price))
v_pricing = v_pricing.withColumn("price_changed", F.col("price") != F.col("prev_price"))
v_pricing.createOrReplaceTempView("v_pricing")

n_changes = v_pricing.filter(F.col("price_changed")).count()
print(f"Vista v_pricing creada")
print(f"  Cambios de precio detectados: {n_changes:,}")

# --- EJEMPLOS DE USO ---
# Historial de precio de un producto en una tienda
# v_pricing.filter((F.col("menu_item") == "Beef BOB") & (F.col("store_id") == "6905"))\
#     .orderBy("fecha").select("fecha", "price", "prev_price", "price_changed", "units_sold").show(30)

# Productos con mas cambios de precio
# v_pricing.filter(F.col("price_changed")).groupBy("menu_item")\
#     .agg(F.count("*").alias("n_changes")).orderBy(F.desc("n_changes")).show(20)

# Precio promedio por mes y producto
# v_pricing.groupBy("anio_mes", "menu_item").agg(
#     F.avg("price").alias("avg_price"),
#     F.sum("units_sold").alias("units")
# ).orderBy("menu_item", "anio_mes").show(20)

# COMMAND ----------

# DBTITLE 1,4. Canibalizacion (md)
# MAGIC %md
# MAGIC ## 4. Canibalizacion
# MAGIC
# MAGIC **Concepto:** cuando una promocion en un producto A reduce las ventas de un producto B sustituto.
# MAGIC
# MAGIC **Estrategia:**
# MAGIC 1. Identificar productos promovidos (con `is_promo = true`)
# MAGIC 2. Identificar productos sustitutos (misma categoria en `report_group`)
# MAGIC 3. Comparar ventas de sustitutos durante vs despues de la promo
# MAGIC
# MAGIC **Filtros:**
# MAGIC - `row_type = 'product'` — solo ventas reales
# MAGIC - `is_partial_day = false` — excluir dias parciales
# MAGIC - Comparar periodos: durante promo vs sin promo

# COMMAND ----------

# DBTITLE 1,4. Canibalizacion (code)
# ============ 4. CANIBALIZACION ============
# Vista para analisis de canibalizacion: ventas por producto, tienda, fecha con flag de promo
v_cannibalization = (
    df
    .filter(F.col("row_type") == "product")
    .filter(F.col("is_partial_day") == False)
    .withColumn("is_promo",
        (F.col("item_discount") > 0) |
        (F.col("report_group").like("%Promo%")) |
        (F.col("report_group").like("%LTO%"))
    )
    .withColumn("revenue", F.col("quantity") * F.col("menu_price"))
)

# Marcar dias con promo activa por tienda
promo_days = (
    v_cannibalization
    .filter(F.col("is_promo"))
    .groupBy("store_id", "fecha")
    .agg(F.count("*").alias("promo_items"))
)

v_cannibalization = v_cannibalization.join(
    promo_days.withColumn("has_promo_today", F.lit(True)),
    on=["store_id", "fecha"], how="left"
).withColumn("has_promo_today", F.coalesce(F.col("has_promo_today"), F.lit(False)))

v_cannibalization.createOrReplaceTempView("v_cannibalization")

print(f"Vista v_cannibalization creada")
print(f"  Dias con promo: {promo_days.count():,}")

# --- EJEMPLOS DE USO ---
# Ventas de un producto en dias CON promo vs SIN promo
# v_cannibalization.filter(F.col("menu_item") == "Beef BOB").groupBy("has_promo_today").agg(
#     F.avg("revenue").alias("avg_revenue"),
#     F.avg("quantity").alias("avg_units"),
#     F.count("*").alias("n_rows")
# ).show()

# Productos cuya venta baja en dias con promo (posible canibalizacion)
# v_cannibalization.groupBy("menu_item", "has_promo_today").agg(
#     F.sum("quantity").alias("units")
# ).groupBy("menu_item").pivot("has_promo_today").agg(F.first("units")).show(20)

# Sustitutos por report_group: comparar ventas en dias con promo de otro grupo
# v_cannibalization.groupBy("report_group", "has_promo_today").agg(
#     F.sum("revenue").alias("revenue"),
#     F.sum("quantity").alias("units")
# ).orderBy("report_group", "has_promo_today").show()

# COMMAND ----------

# DBTITLE 1,5. Estacionalidad (md)
# MAGIC %md
# MAGIC ## 5. Estacionalidad
# MAGIC
# MAGIC **Filtros clave:**
# MAGIC - `is_partial_day = false` — excluir dias incompletos (sesgan promedios diarios)
# MAGIC - `is_low_coverage_store = false` — excluir tiendas con poco historial (no tienen patron estacional)
# MAGIC - `row_type = 'product'` — solo ventas reales
# MAGIC
# MAGIC **Dimensiones temporales:** `mes`, `dia_semana`, `hora`, `anio_mes`
# MAGIC
# MAGIC **Nota:** antes de nov-2025 solo existian 3 canales (Inside, To Go, "3"). Despues se agregaron Drive Thru, Dine-In, etc. No comparar canales antes/despues de nov-2025 sin considerar esto.

# COMMAND ----------

# DBTITLE 1,5. Estacionalidad (code)
# ============ 5. ESTACIONALIDAD ============
# Vista limpia para estacionalidad: productos, sin dias parciales, sin baja cobertura
v_seasonality = (
    df
    .filter(F.col("row_type") == "product")
    .filter(F.col("is_partial_day") == False)
    .filter(F.col("is_low_coverage_store") == False)
    .withColumn("revenue", F.col("quantity") * F.col("menu_price"))
)
v_seasonality.createOrReplaceTempView("v_seasonality")

print(f"Vista v_seasonality creada")
print(f"  Filas: {v_seasonality.count():,}")

# --- EJEMPLOS DE USO ---
# Ventas por mes (estacionalidad mensual)
# v_seasonality.groupBy("mes").agg(
#     F.sum("revenue").alias("revenue"),
#     F.sum("quantity").alias("units"),
#     F.countDistinct("fecha").alias("days")
# ).orderBy("mes").show()

# Ventas por dia de la semana (1=dom, 7=sab)
# v_seasonality.groupBy("dia_semana").agg(
#     F.avg("revenue").alias("avg_daily_revenue"),
#     F.countDistinct("fecha").alias("n_days")
# ).orderBy("dia_semana").show()

# Ventas por hora del dia (picos horarios)
# v_seasonality.filter(F.col("hora").isNotNull()).groupBy("hora").agg(
#     F.sum("revenue").alias("revenue"),
#     F.sum("quantity").alias("units")
# ).orderBy("hora").show(24)

# Tendencia mensual por canal (considerar cambio de POS en nov-2025)
# v_seasonality.groupBy("anio_mes", "pop").agg(
#     F.sum("revenue").alias("revenue")
# ).orderBy("anio_mes", "pop").show(40)

# COMMAND ----------

# DBTITLE 1,6. Lift (md)
# MAGIC %md
# MAGIC ## 6. Lift
# MAGIC
# MAGIC **Concepto:** medir el incremento en ventas atribuible a una promocion.
# MAGIC
# MAGIC **Estrategia:**
# MAGIC 1. Definir periodo baseline (sin promo) y periodo treatment (con promo)
# MAGIC 2. Calcular metricas promedio en cada periodo
# MAGIC 3. Lift = (treatment - baseline) / baseline
# MAGIC
# MAGIC **Filtros:**
# MAGIC - `is_partial_day = false` — excluir dias incompletos
# MAGIC - `is_low_coverage_store = false` — la tienda debe tener historial suficiente para un baseline
# MAGIC - `row_type = 'product'` — solo ventas reales
# MAGIC
# MAGIC **Requisito:** la tienda debe tener al menos 6 meses de datos para establecer un baseline confiable.

# COMMAND ----------

# DBTITLE 1,6. Lift (code)
# ============ 6. LIFT ============
# Vista para analisis de lift: ventas por producto, tienda, fecha con flag de promo
v_lift = (
    df
    .filter(F.col("row_type").isin("product", "price_adjustment"))
    .filter(F.col("is_partial_day") == False)
    .filter(F.col("is_low_coverage_store") == False)
    .withColumn("revenue", F.col("quantity") * F.col("menu_price"))
    .withColumn("is_promo",
        (F.col("item_discount") > 0) |
        (F.col("row_type") == "price_adjustment") |
        (F.col("report_group").like("%Promo%")) |
        (F.col("report_group").like("%LTO%"))
    )
)

# Agregar por tienda, producto, fecha (una fila por producto por dia)
v_lift_daily = (
    v_lift
    .groupBy("store_id", "menu_item", "fecha", "is_promo")
    .agg(
        F.sum("revenue").alias("daily_revenue"),
        F.sum("quantity").alias("daily_units"),
        F.countDistinct("check_number").alias("daily_tickets")
    )
)
v_lift_daily.createOrReplaceTempView("v_lift_daily")

print(f"Vista v_lift_daily creada")
print(f"  Filas: {v_lift_daily.count():,}")

# --- EJEMPLOS DE USO ---
# Lift de un producto especifico: baseline vs treatment
# v_lift_daily.filter(F.col("menu_item") == "Beef BOB").groupBy("is_promo").agg(
#     F.avg("daily_revenue").alias("avg_daily_revenue"),
#     F.avg("daily_units").alias("avg_daily_units"),
#     F.avg("daily_tickets").alias("avg_daily_tickets"),
#     F.count("*").alias("n_days")
# ).show()

# Lift por producto (top 20 con mayor lift)
# v_lift_daily.groupBy("menu_item", "is_promo").agg(
#     F.avg("daily_revenue").alias("avg_rev")
# ).groupBy("menu_item").pivot("is_promo").agg(F.first("avg_rev"))\
#     .withColumn("lift_pct", (F.col("true") - F.col("false")) / F.col("false") * 100)\
#     .orderBy(F.desc("lift_pct")).show(20)

# Lift por tienda y producto (matriz completa)
# v_lift_daily.groupBy("store_id", "menu_item", "is_promo").agg(
#     F.avg("daily_revenue").alias("avg_rev"),
#     F.avg("daily_units").alias("avg_units")
# ).orderBy("store_id", "menu_item", "is_promo").show(40)

# --- RESUMEN DE VISTAS DISPONIBLES ---
print("\n" + "=" * 60)
print("  VISTAS DISPONIBLES PARA ANALISIS")
print("=" * 60)
print("  v_sales            - Ventas netas (productos, sin dias parciales)")
print("  v_promo            - Items con promo/descuento")
print("  v_pricing          - Precios por producto/tienda/fecha con cambios")
print("  v_cannibalization  - Ventas con flag de dia con promo")
print("  v_seasonality      - Ventas para estacionalidad (limpia)")
print("  v_lift_daily       - Ventas diarias por producto con flag promo")
print("=" * 60)
print("\nUsar estas vistas con spark.sql('SELECT ... FROM v_sales WHERE ...')")
print("o con PySpark: spark.table('v_sales').filter(...).agg(...)")