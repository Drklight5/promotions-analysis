# Databricks notebook source
from pyspark.sql import functions as F
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

df = spark.table("tacobueno.discounts.ventas_clean")

top_6 = [
    "Party Burrito", "Bean Burrito", "Beef Crispy Taco", "Party Taco",
    "Beef Muchaco", "Beef Soft Taco"
]

# Add is_promo flag and aggregate weekly sales
sales_data = (
    df.filter(
        F.col("menu_item").isin(top_6)
        & F.col("row_type").isin("product", "price_adjustment")
        & (F.col("fecha") >= "2025-01-01")
        & (F.col("fecha") <= "2026-12-31")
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
colors = [cmap(i / 6) for i in range(6)]

for i, product in enumerate(top_6):
    non_promo = pdf[(pdf["menu_item"] == product) & (pdf["is_promo"] == False)]
    if not non_promo.empty:
        avg_np = non_promo["weekly_qty"].mean()
        ax1.plot(non_promo["week_start"], non_promo["weekly_qty"], label=f"{product} (avg: {avg_np:,.0f}/wk)", color=colors[i], alpha=0.8, linewidth=1)
"""
    promo = pdf[(pdf["menu_item"] == product) & (pdf["is_promo"] == True)]
    if not promo.empty:
        avg_p = promo["weekly_qty"].mean()
        ax2.plot(promo["week_start"], promo["weekly_qty"], label=f"{product} (avg: {avg_p:,.0f}/wk)", color=colors[i], alpha=0.8, linewidth=1)
"""
ax1.set_title("Non-Promo Sales Over Time (Top 6 Products)", fontsize=14)
ax1.set_ylabel("Weekly Quantity Sold")
ax1.legend(bbox_to_anchor=(1.02, 1), loc="upper left", fontsize=8)
ax1.grid(True, alpha=0.3)
ax1.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
ax1.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=0))
ax1.xaxis.set_minor_locator(mdates.DayLocator())
"""
ax2.set_title("Promo Sales Over Time (Top 15 Products)", fontsize=14)
ax2.set_ylabel("Weekly Quantity Sold")
ax2.set_xlabel("Date")
ax2.legend(bbox_to_anchor=(1.02, 1), loc="upper left", fontsize=8)
ax2.grid(True, alpha=0.3)
ax2.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
ax2.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=0))
ax2.xaxis.set_minor_locator(mdates.DayLocator())
fig.autofmt_xdate(rotation=90)
"""
plt.tight_layout()
plt.show()