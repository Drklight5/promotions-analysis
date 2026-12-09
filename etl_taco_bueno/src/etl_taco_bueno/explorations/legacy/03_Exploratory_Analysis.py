# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Exploratory Analysis — ventas_clean
# MAGIC
# MAGIC Summary statistics for numeric columns and unique value inspection for non-numeric columns in `tacobueno.discounts.ventas_clean`.

# COMMAND ----------

# DBTITLE 1,Numeric column statistics
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

df = spark.table("tacobueno.tickets.ventas_clean")

numeric_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
print(f"Numeric columns ({len(numeric_cols)}): {numeric_cols}")

stats_rows = []
for col_name in numeric_cols:
    row = df.agg(
        F.min(col_name).alias("min"),
        F.max(col_name).alias("max"),
        F.mean(col_name).alias("mean"),
        F.stddev(col_name).alias("stddev"),
        F.expr(f"percentile_approx({col_name}, 0.5)").alias("median"),
    ).collect()[0]
    stats_rows.append((
        col_name,
        float(row["min"]) if row["min"] is not None else None,
        float(row["max"]) if row["max"] is not None else None,
        float(row["mean"]) if row["mean"] is not None else None,
        float(row["stddev"]) if row["stddev"] is not None else None,
        float(row["median"]) if row["median"] is not None else None,
    ))

stats_df = spark.createDataFrame(
    stats_rows,
    schema="column string, min double, max double, mean double, stddev double, median double",
)
display(stats_df.orderBy("column"))

# COMMAND ----------

# MAGIC %md
# MAGIC A few data quality observations: menu_price and item_discount have negative values that may need review, quantity has a max of 11,988 (likely an outlier), and ingesta_ts has only 1 distinct value since the table was loaded in a single batch.

# COMMAND ----------

# DBTITLE 1,Non-numeric column unique values
# Non-numeric columns: distinct count + unique values (or sample if too many)
non_numeric_cols = [f.name for f in df.schema.fields if not isinstance(f.dataType, NumericType)]
print(f"Non-numeric columns ({len(non_numeric_cols)}): {non_numeric_cols}\n")

results = []
for col_name in non_numeric_cols:
    distinct_count = df.select(col_name).distinct().count()
    if distinct_count <= 200:
        uniques = [row[col_name] for row in df.select(col_name).distinct().orderBy(col_name).collect()]
        uniques_str = str(uniques)
    else:
        sample = [row[col_name] for row in df.select(col_name).distinct().orderBy(col_name).limit(30).collect()]
        uniques_str = str(sample) + f" ... ({distinct_count} total distinct values, showing first 30)"
    results.append((col_name, distinct_count, uniques_str))
    print(f"{col_name}: {distinct_count} distinct values")

display(spark.createDataFrame(results, schema="column string, distinct_count long, unique_values string"))

# COMMAND ----------

# DBTITLE 1,Views by transaction type header
# MAGIC %md
# MAGIC ## Views by Transaction Type
# MAGIC
# MAGIC Statistics (min, max, mean, skewness, kurtosis) for key numeric columns, and top 20 most sold items, split by `transaction_type` = `Discount` and `Regular Sale`.

# COMMAND ----------

# DBTITLE 1,Stats by transaction type
target_cols = ["quantity", "tax", "total", "total_discount", "item_discount", "menu_price"]

for ttype in ["Discount", "Regular Sale"]:
    sub = df.filter(F.col("transaction_type") == ttype)
    stats_rows = []
    for col_name in target_cols:
        row = sub.agg(
            F.min(col_name).alias("min"),
            F.max(col_name).alias("max"),
            F.mean(col_name).alias("mean"),
            F.skewness(col_name).alias("skew"),
            F.kurtosis(col_name).alias("kurt"),
        ).collect()[0]
        stats_rows.append((
            col_name,
            float(row["min"]) if row["min"] is not None else None,
            float(row["max"]) if row["max"] is not None else None,
            float(row["mean"]) if row["mean"] is not None else None,
            float(row["skew"]) if row["skew"] is not None else None,
            float(row["kurt"]) if row["kurt"] is not None else None,
        ))
    stats_df = spark.createDataFrame(
        stats_rows,
        schema="column string, min double, max double, mean double, skew double, kurt double",
    )
    print(f"\n=== Transaction Type: {ttype} ===")
    display(stats_df.orderBy("column"))

# COMMAND ----------

# MAGIC %md
# MAGIC Both types show extreme skewness and kurtosis, indicating heavy-tailed distributions with significant outliers (especially quantity with a max of 11,988 in Regular Sales).

# COMMAND ----------

# DBTITLE 1,Top 20 items by transaction type
from pyspark.sql.window import Window

top_items = (
    df.filter(F.col("transaction_type").isin("Discount", "Regular Sale"))
    .groupBy("transaction_type", "menu_item")
    .agg(F.sum("quantity").alias("total_quantity"))
    .withColumn("rank", F.row_number().over(
        Window.partitionBy("transaction_type").orderBy(F.col("total_quantity").desc())
    ))
    .filter(F.col("rank") <= 20)
    .orderBy("transaction_type", F.col("rank"))
)

display(top_items)

# COMMAND ----------

# DBTITLE 1,Transaction type x time period header
# MAGIC %md
# MAGIC ## Stats by Transaction Type × Time Period
# MAGIC
# MAGIC Min, max, mean, skewness, and kurtosis for `quantity`, `tax`, `total`, `total_discount`, `item_discount`, `menu_price` — split by `transaction_type` (Discount / Regular Sale) and time period:
# MAGIC - **Period 1**: 2025-01 to 2025-11
# MAGIC - **Period 2**: 2025-12 to end
# MAGIC
# MAGIC Plus top 20 most sold items by `transaction_type` for each period.

# COMMAND ----------

# DBTITLE 1,Stats by transaction type x period
target_cols = ["quantity", "tax", "total", "total_discount", "item_discount", "menu_price"]

for label, period_df in [
    ("Period 1 (2025-01 to 2025-11)", df.filter((F.col("anio_mes") >= "2025-01") & (F.col("anio_mes") <= "2025-11"))),
    ("Period 2 (2025-12 to end)", df.filter(F.col("anio_mes") >= "2025-12")),
]:
    for ttype in ["Discount", "Regular Sale"]:
        sub = period_df.filter(F.col("transaction_type") == ttype)
        stats_rows = []
        for col_name in target_cols:
            row = sub.agg(
                F.min(col_name).alias("min"),
                F.max(col_name).alias("max"),
                F.mean(col_name).alias("mean"),
                F.skewness(col_name).alias("skew"),
                F.kurtosis(col_name).alias("kurt"),
            ).collect()[0]
            stats_rows.append((
                col_name,
                float(row["min"]) if row["min"] is not None else None,
                float(row["max"]) if row["max"] is not None else None,
                float(row["mean"]) if row["mean"] is not None else None,
                float(row["skew"]) if row["skew"] is not None else None,
                float(row["kurt"]) if row["kurt"] is not None else None,
            ))
        stats_df = spark.createDataFrame(
            stats_rows,
            schema="column string, min double, max double, mean double, skew double, kurt double",
        )
        print(f"\n=== {label} — {ttype} ===")
        display(stats_df.orderBy("column"))

# COMMAND ----------

# DBTITLE 1,Top 20 items by transaction type x period
from pyspark.sql.window import Window

for label, period_df in [
    ("Period 1 (2025-01 to 2025-11)", df.filter((F.col("anio_mes") >= "2025-01") & (F.col("anio_mes") <= "2025-11"))),
    ("Period 2 (2025-12 to end)", df.filter(F.col("anio_mes") >= "2025-12")),
]:
    top_items = (
        period_df.filter(F.col("transaction_type").isin("Discount", "Regular Sale"))
        .groupBy("transaction_type", "menu_item")
        .agg(F.sum("quantity").alias("total_quantity"))
        .withColumn("rank", F.row_number().over(
            Window.partitionBy("transaction_type").orderBy(F.col("total_quantity").desc())
        ))
        .filter(F.col("rank") <= 20)
        .orderBy("transaction_type", F.col("rank"))
    )
    print(f"\n=== {label} — Top 20 Items by Transaction Type ===")
    display(top_items)

# COMMAND ----------

# MAGIC %md
# MAGIC # Filters

# COMMAND ----------

# DBTITLE 1,Top stores by transaction type (filtered)
base_filter = (
    (F.col("row_type") == "product")
    & (F.col("menu_price") > 0)
    & (F.col("is_partial_day") == False)
    & (F.col("is_low_coverage_store") == False)
)

dow_names = {1: "Mon", 2: "Tue", 3: "Wed", 4: "Thu", 5: "Fri", 6: "Sat", 7: "Sun"}

for ttype in ["Discount", "Regular Sale"]:
    sub = df.filter(base_filter & (F.col("transaction_type") == ttype))

    # Daily totals per store per date (first aggregate by ticket, then by day)
    ticket_per_day = sub.groupBy("store_id", "fecha", "dia_semana", "check_number").agg(
        F.sum("total").alias("ticket_total")
    )
    daily_totals = ticket_per_day.groupBy("store_id", "fecha", "dia_semana").agg(
        F.sum("ticket_total").alias("daily_total")
    )

    # Total sales per store
    total_sales = sub.groupBy("store_id").agg(
        F.sum("total").alias("total_sales")
    )

    # Avg daily sales (overall)
    avg_daily = daily_totals.groupBy("store_id").agg(
        F.avg("daily_total").alias("avg_daily_sales")
    )

    # Avg per ticket (check_number)
    ticket_totals = sub.groupBy("store_id", "check_number").agg(
        F.sum("total").alias("ticket_total")
    )
    avg_ticket = ticket_totals.groupBy("store_id").agg(
        F.avg("ticket_total").alias("avg_per_ticket")
    )

    # Avg sales per day of week (pivot: one column per weekday)
    dow_pivot = (
        daily_totals.groupBy("store_id", "dia_semana")
        .agg(F.avg("daily_total").alias("avg_dow_sales"))
        .groupBy("store_id")
        .pivot("dia_semana", [1, 2, 3, 4, 5, 6, 7])
        .agg(F.avg("avg_dow_sales"))
    )
    for d in range(1, 8):
        col_name = str(d)
        if col_name in dow_pivot.columns:
            dow_pivot = dow_pivot.withColumnRenamed(col_name, f"avg_{dow_names[d]}")

    result = (
        total_sales
        .join(avg_daily, "store_id")
        .join(avg_ticket, "store_id")
        .join(dow_pivot, "store_id")
        .orderBy(F.col("total_sales").desc())
    )

    print(f"\n=== {ttype} — Top Stores by Total Sales ===")
    print(f"Filters: row_type='product', menu_price>0, is_partial_day=False, is_low_coverage_store=False")
    display(result)

# COMMAND ----------

# DBTITLE 1,Per-ticket stats by transaction type
# Per-ticket statistics (sum total per check_number, then aggregate)
# Cap: ticket_total < 300 to exclude outlier / bulk orders
ticket_filter = (
    (F.col("row_type") == "product")
    & (F.col("menu_price") > 0)
    & (F.col("is_partial_day") == False)
    & (F.col("is_low_coverage_store") == False)
)

rows_out = []
for ttype in ["Discount", "Regular Sale"]:
    ticket_totals = (
        df.filter(ticket_filter & (F.col("transaction_type") == ttype))
        .groupBy("store_id", "fecha", "check_number")
        .agg(F.sum("total").alias("ticket_total"))
        .filter(F.col("ticket_total") < 300)
    )
    row = ticket_totals.agg(
        F.count("ticket_total").alias("num_tickets"),
        F.avg("ticket_total").alias("avg_ticket"),
        F.min("ticket_total").alias("min_ticket"),
        F.max("ticket_total").alias("max_ticket"),
        F.stddev("ticket_total").alias("stddev_ticket"),
        F.skewness("ticket_total").alias("skew_ticket"),
        F.kurtosis("ticket_total").alias("kurt_ticket"),
    ).collect()[0]
    rows_out.append((
        ttype,
        int(row["num_tickets"]) if row["num_tickets"] is not None else None,
        float(row["avg_ticket"]) if row["avg_ticket"] is not None else None,
        float(row["min_ticket"]) if row["min_ticket"] is not None else None,
        float(row["max_ticket"]) if row["max_ticket"] is not None else None,
        float(row["stddev_ticket"]) if row["stddev_ticket"] is not None else None,
        float(row["skew_ticket"]) if row["skew_ticket"] is not None else None,
        float(row["kurt_ticket"]) if row["kurt_ticket"] is not None else None,
    ))

ticket_stats = spark.createDataFrame(
    rows_out,
    schema="transaction_type string, num_tickets long, avg_ticket double, min_ticket double, max_ticket double, stddev_ticket double, skew_ticket double, kurt_ticket double",
)
display(ticket_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC I added a cap to the max tickets, so that it resembles more the averages of the stores
# MAGIC
# MAGIC
# MAGIC The cap removed ~3.1% of Discount tickets and ~7.6% of Regular Sale tickets, but transformed the distributions entirely:
# MAGIC
# MAGIC     Skewness and kurtosis dropped to near-normal levels (1.25 and 1.12 for Discount; 1.74 and 2.71 for Regular Sale) — the extreme heavy tails were driven entirely by the outlier tickets.
# MAGIC     The avg ticket flipped: Discount is now higher than Regular Sale ($72.58 vs $56.95), the opposite of the uncapped result. Those few massive Regular Sale outliers ($300–$561K) were inflating its average by 2×.
# MAGIC     Std dev is now similar between the two types (~$62–63), whereas uncapped they differed by 3.4×. The vast majority of tickets are in a comparable range regardless of transaction type.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Cannibalization analysis header
# MAGIC %md
# MAGIC ## Cannibalization Analysis
# MAGIC
# MAGIC **Promo proxy**: `transaction_type = 'Discount'` AND `item_discount > 0`
# MAGIC **Filters**: `row_type = 'product'`, `is_partial_day = False`
# MAGIC
# MAGIC 1. Identify promo products and their first promotion date.
# MAGIC 2. For each promo product, find other products in the same `report_group` (potential cannibalized products).
# MAGIC 3. Compare avg daily sales (qty & total) of those products **before** vs **after** the promo start date.

# COMMAND ----------

# DBTITLE 1,Cannibalization analysis
# --- Step 1: Identify promo products and their first promo date ---
from pyspark.sql import functions as F

df = spark.table("tacobueno.discounts.ventas_clean")

base = df.filter(
    (F.col("row_type") == "product")
    & (F.col("is_partial_day") == False)
)

promo_products = (
    base.filter(
        (F.col("transaction_type") == "Discount")
        & (F.col("item_discount") > 0)
    )
    .groupBy("menu_item", "report_group")
    .agg(
        F.min("fecha").alias("promo_start"),
        F.sum("quantity").alias("promo_qty"),
        F.sum("item_discount").alias("total_discount_given"),
        F.countDistinct("fecha").alias("promo_days"),
    )
    .orderBy(F.col("promo_qty").desc())
)

print(f"Promo products identified: {promo_products.count()}")
print("\n=== Promo Products (by total promo quantity) ===")
display(promo_products)

# --- Step 2: Daily sales for all products ---
daily_sales = (
    base.groupBy("menu_item", "report_group", "fecha")
    .agg(
        F.sum("quantity").alias("daily_qty"),
        F.sum(F.col("menu_price") * F.col("quantity")).alias("daily_total"),
    )
)

# --- Step 3: Join cannibalized candidates with promo products (same category, different product) ---
cannib_base = (
    daily_sales.alias("d")
    .join(
        promo_products.alias("p"),
        (F.col("d.report_group") == F.col("p.report_group"))
        & (F.col("d.menu_item") != F.col("p.menu_item")),
        "inner",
    )
    .select(
        F.col("p.menu_item").alias("promo_product"),
        F.col("p.report_group").alias("report_group"),
        F.col("p.promo_start").alias("promo_start"),
        F.col("d.menu_item").alias("cannibalized_product"),
        F.col("d.fecha").alias("fecha"),
        F.col("d.daily_qty").alias("daily_qty"),
        F.col("d.daily_total").alias("daily_total"),
    )
    .withColumn("period", F.when(F.col("fecha") < F.col("promo_start"), "pre").otherwise("post"))
)

# --- Step 4: Pre/post aggregation ---
pre = (
    cannib_base.filter(F.col("period") == "pre")
    .groupBy("promo_product", "report_group", "promo_start", "cannibalized_product")
    .agg(
        F.avg("daily_qty").alias("pre_avg_daily_qty"),
        F.avg("daily_total").alias("pre_avg_daily_total"),
        F.count("fecha").alias("pre_days"),
    )
)

post = (
    cannib_base.filter(F.col("period") == "post")
    .groupBy("promo_product", "report_group", "promo_start", "cannibalized_product")
    .agg(
        F.avg("daily_qty").alias("post_avg_daily_qty"),
        F.avg("daily_total").alias("post_avg_daily_total"),
        F.count("fecha").alias("post_days"),
    )
)

cannib_result = (
    pre.join(post, ["promo_product", "report_group", "promo_start", "cannibalized_product"], "inner")
    .withColumn(
        "qty_change_pct",
        F.when(
            F.col("pre_avg_daily_qty") > 0,
            ((F.col("post_avg_daily_qty") - F.col("pre_avg_daily_qty")) / F.col("pre_avg_daily_qty") * 100),
        ).otherwise(None),
    )
    .withColumn(
        "total_change_pct",
        F.when(
            F.col("pre_avg_daily_total") > 0,
            ((F.col("post_avg_daily_total") - F.col("pre_avg_daily_total")) / F.col("pre_avg_daily_total") * 100),
        ).otherwise(None),
    )
    .orderBy(F.col("qty_change_pct").asc())
)

print("\n=== Cannibalization Analysis — Top 50 Most Cannibalized Products ===")
display(cannib_result.limit(50))

# COMMAND ----------

# DBTITLE 1,Cannibalization grouped by menu item
# Cannibalization grouped by cannibalized menu_item (self-contained)
from pyspark.sql import functions as F

df = spark.table("tacobueno.discounts.ventas_clean")

# --- Rebuild cannibalization analysis ---
base = df.filter(
    (F.col("row_type") == "product")
    & (F.col("is_partial_day") == False)
)

promo_products = (
    base.filter(
        (F.col("transaction_type") == "Discount")
        & (F.col("item_discount") > 0)
    )
    .groupBy("menu_item", "report_group")
    .agg(
        F.min("fecha").alias("promo_start"),
        F.sum("quantity").alias("promo_qty"),
        F.sum("item_discount").alias("total_discount_given"),
        F.countDistinct("fecha").alias("promo_days"),
    )
)

daily_sales = (
    base.groupBy("menu_item", "report_group", "fecha")
    .agg(
        F.sum("quantity").alias("daily_qty"),
        F.sum(F.col("menu_price") * F.col("quantity")).alias("daily_total"),
    )
)

cannib_base = (
    daily_sales.alias("d")
    .join(
        promo_products.alias("p"),
        (F.col("d.report_group") == F.col("p.report_group"))
        & (F.col("d.menu_item") != F.col("p.menu_item")),
        "inner",
    )
    .select(
        F.col("p.menu_item").alias("promo_product"),
        F.col("p.report_group").alias("report_group"),
        F.col("p.promo_start").alias("promo_start"),
        F.col("d.menu_item").alias("cannibalized_product"),
        F.col("d.fecha").alias("fecha"),
        F.col("d.daily_qty").alias("daily_qty"),
        F.col("d.daily_total").alias("daily_total"),
    )
    .withColumn("period", F.when(F.col("fecha") < F.col("promo_start"), "pre").otherwise("post"))
)

pre = (
    cannib_base.filter(F.col("period") == "pre")
    .groupBy("promo_product", "report_group", "promo_start", "cannibalized_product")
    .agg(
        F.avg("daily_qty").alias("pre_avg_daily_qty"),
        F.avg("daily_total").alias("pre_avg_daily_total"),
        F.count("fecha").alias("pre_days"),
    )
)

post = (
    cannib_base.filter(F.col("period") == "post")
    .groupBy("promo_product", "report_group", "promo_start", "cannibalized_product")
    .agg(
        F.avg("daily_qty").alias("post_avg_daily_qty"),
        F.avg("daily_total").alias("post_avg_daily_total"),
        F.count("fecha").alias("post_days"),
    )
)

cannib_result = (
    pre.join(post, ["promo_product", "report_group", "promo_start", "cannibalized_product"], "inner")
    .withColumn(
        "qty_change_pct",
        F.when(
            F.col("pre_avg_daily_qty") > 0,
            ((F.col("post_avg_daily_qty") - F.col("pre_avg_daily_qty")) / F.col("pre_avg_daily_qty") * 100),
        ).otherwise(None),
    )
    .withColumn(
        "total_change_pct",
        F.when(
            F.col("pre_avg_daily_total") > 0,
            ((F.col("post_avg_daily_total") - F.col("pre_avg_daily_total")) / F.col("pre_avg_daily_total") * 100),
        ).otherwise(None),
    )
)

# --- Group by cannibalized menu_item ---
grouped_cannib = (
    cannib_result
    .groupBy("cannibalized_product", "report_group")
    .agg(
        F.avg("pre_avg_daily_qty").alias("avg_pre_daily_qty"),
        F.avg("post_avg_daily_qty").alias("avg_post_daily_qty"),
        F.avg("pre_avg_daily_total").alias("avg_pre_daily_total"),
        F.avg("post_avg_daily_total").alias("avg_post_daily_total"),
        F.count("promo_product").alias("num_promo_products"),
        F.min("qty_change_pct").alias("worst_qty_change_pct"),
        F.avg("qty_change_pct").alias("avg_qty_change_pct"),
    )
    .withColumn(
        "overall_qty_change_pct",
        F.when(
            F.col("avg_pre_daily_qty") > 0,
            ((F.col("avg_post_daily_qty") - F.col("avg_pre_daily_qty")) / F.col("avg_pre_daily_qty") * 100),
        ).otherwise(None),
    )
    .orderBy(F.col("avg_qty_change_pct").asc())
)

print("=== Cannibalization Grouped by Menu Item ===")
display(grouped_cannib)

# COMMAND ----------

# MAGIC %md
# MAGIC The cannibalization analysis using the combination approach (transaction_type = 'Discount' AND item_discount > 0) is already complete and executed in Cell 17: Cannibalization
# MAGIC
# MAGIC 610 promo products were identified. The (M) LTO/Promo category showed the strongest cannibalization — Brisket/Tamale items launched Nov–Dec 2025 cut Frito Burrito, Frito Chili Pie, and Frito Nacho Salad sales by ~99%. The unknown report_group produced noisier, less reliable pairings.

# COMMAND ----------

# DBTITLE 1,Top 15 promo vs non-promo header
# MAGIC %md
# MAGIC ## Top 15 Products — Promo vs Non-Promo Sales Over Time
# MAGIC
# MAGIC **is_promo** = `(item_discount > 0) OR (row_type = 'price_adjustment') OR report_group LIKE '%Promo%' OR report_group LIKE '%LTO%'`
# MAGIC
# MAGIC Two time-series charts showing daily sales for the 15 most-sold products, split by promo status.

# COMMAND ----------

# DBTITLE 1,Top 15 promo vs non-promo charts
from pyspark.sql import functions as F
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

df = spark.table("tacobueno.discounts.ventas_clean")

top_5 = [
    "Party Burrito", "Bean Burrito", "Beef Crispy Taco",
    "Party Taco", "Regular Chips and Queso", 
]

# Add is_promo flag and aggregate weekly sales
sales_data = (
    df.filter(
        F.col("menu_item").isin(top_5)
        & F.col("row_type").isin("product", "price_adjustment")
        & (F.col("fecha") >= "2025-01-01")
        & (F.col("fecha") <= "2025-12-31")
    )
    .withColumn(
        "is_promo",
        (F.col("item_discount") > 0)
        | (F.col("row_type") == "price_adjustment")
        | F.col("report_group").like("%Promo%")
        | F.col("report_group").like("%LTO%"),
    )
    .withColumn("week_start", F.date_trunc("week", F.col("fecha")))
    .groupBy("menu_item", "week_start", "is_promo")
    .agg(F.sum("quantity").alias("weekly_qty"))
    .orderBy("week_start")
)

pdf = sales_data.toPandas()
pdf = pdf.sort_values(["week_start", "menu_item"])

# Plot two charts
fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(18, 12), sharex=True)
cmap = plt.cm.tab20
colors = [cmap(i / 5) for i in range(5)]

for i, product in enumerate(top_5):
    non_promo = pdf[(pdf["menu_item"] == product) & (pdf["is_promo"] == False)]
    if not non_promo.empty:
        avg_np = non_promo["weekly_qty"].mean()
        ax1.plot(non_promo["week_start"], non_promo["weekly_qty"], label=f"{product} (avg: {avg_np:,.0f}/wk)", color=colors[i], alpha=0.8, linewidth=1)

    promo = pdf[(pdf["menu_item"] == product) & (pdf["is_promo"] == True)]
    if not promo.empty:
        avg_p = promo["weekly_qty"].mean()
        ax2.plot(promo["week_start"], promo["weekly_qty"], label=f"{product} (avg: {avg_p:,.0f}/wk)", color=colors[i], alpha=0.8, linewidth=1)

ax1.set_title("Non-Promo Sales Over Time (Top 5 Products)", fontsize=14)
ax1.set_ylabel("Weekly Quantity Sold")
ax1.legend(bbox_to_anchor=(1.02, 1), loc="upper left", fontsize=8)
ax1.grid(True, alpha=0.3)
ax1.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
ax1.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=0))
ax1.xaxis.set_minor_locator(mdates.DayLocator())

ax2.set_title("Promo Sales Over Time (Top 5 Products)", fontsize=14)
ax2.set_ylabel("Weekly Quantity Sold")
ax2.set_xlabel("Date")
ax2.legend(bbox_to_anchor=(1.02, 1), loc="upper left", fontsize=8)
ax2.grid(True, alpha=0.3)
ax2.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
ax2.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=0))
ax2.xaxis.set_minor_locator(mdates.DayLocator())
fig.autofmt_xdate(rotation=90)

plt.tight_layout()
plt.show()