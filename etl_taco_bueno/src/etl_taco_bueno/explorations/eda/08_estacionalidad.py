# Databricks notebook source
# DBTITLE 1,Title and approach
# MAGIC %md
# MAGIC # Seasonality Analysis
# MAGIC
# MAGIC **Question:** what seasonal patterns exist in sales, by month and by day of week?
# MAGIC
# MAGIC **Key methodological point:** raw monthly revenue is misleading here — reporting coverage varies (e.g. Dec 2025 has only 22 reporting days vs 31 in Oct 2025). All monthly analysis is therefore normalized to **revenue per store-day** (`venta_neta / distinct store-day combinations`), which isolates demand from coverage.
# MAGIC
# MAGIC **Sources:** `tacobueno.gold.mv_tienda_dia_canal`, `tacobueno.gold.mv_promo_resumen_mes` (exclusion rule applied). Window: Jan 22, 2025 – Sep 2026 (Jan 2025 is a partial month, 6 days).

# COMMAND ----------

# DBTITLE 1,Monthly normalized demand SQL
# MAGIC %sql
# MAGIC -- Monthly demand normalized per store-day, indexed to the 21-month average
# MAGIC SELECT anio_mes, stores, days, store_days,
# MAGIC        round(rev_per_store_day, 0) AS rev_per_store_day,
# MAGIC        index_vs_avg
# MAGIC FROM (
# MAGIC   SELECT anio_mes,
# MAGIC          count(DISTINCT store_id) AS stores,
# MAGIC          count(DISTINCT fecha) AS days,
# MAGIC          count(DISTINCT concat(store_id, '-', fecha)) AS store_days,
# MAGIC          sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha)) AS rev_per_store_day,
# MAGIC          100 * sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))
# MAGIC                / avg(sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))) OVER () AS index_vs_avg
# MAGIC   FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC   GROUP BY anio_mes
# MAGIC )
# MAGIC ORDER BY anio_mes

# COMMAND ----------

# DBTITLE 1,Chart: monthly normalized demand
import matplotlib.pyplot as plt

# Chart 1 — Monthly demand per store-day (bars) with seasonality index (line)
df = spark.sql("""
  SELECT anio_mes,
         sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha)) AS rev_per_store_day,
         100 * sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))
               / avg(sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))) OVER () AS index_vs_avg
  FROM tacobueno.gold.mv_tienda_dia_canal
  GROUP BY anio_mes ORDER BY anio_mes
""").toPandas()

dfig, ax1 = plt.subplots(figsize=(13, 5.5))
ax2 = ax1.twinx()
bars = ax1.bar(df["anio_mes"], df["rev_per_store_day"], color="#4e79a7", label="Revenue per store-day ($, left)")
ax1.bar_label(bars, fmt="$%.0f", fontsize=7, padding=2)
ax2.plot(df["anio_mes"], df["index_vs_avg"], color="#e15759", marker="o", linewidth=2,
         label="Seasonality index (100 = avg, right)")
ax2.axhline(100, color="grey", linestyle=":", linewidth=1)

ax1.set_title("Demand seasonality is mild: revenue per store-day varies only 90–106 around the average")
ax1.set_ylabel("Revenue per store-day ($)")
ax2.set_ylabel("Index (100 = 21-month average)")
ax1.tick_params(axis="x", rotation=60, labelsize=8)
h1, l1 = ax1.get_legend_handles_labels()
h2, l2 = ax2.get_legend_handles_labels()
ax1.legend(h1 + h2, l1 + l2, loc="lower left", fontsize=9)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Like-for-like YoY SQL
# MAGIC %sql
# MAGIC -- Like-for-like: same-month revenue per store-day, 2025 vs 2026 (Mar-Sep overlap)
# MAGIC SELECT month_num,
# MAGIC        round(rsd_2025, 0) AS rev_per_store_day_2025,
# MAGIC        round(rsd_2026, 0) AS rev_per_store_day_2026,
# MAGIC        round(100.0 * (rsd_2026 / rsd_2025 - 1), 1) AS like_for_like_pct
# MAGIC FROM (
# MAGIC   SELECT substring(anio_mes, 6, 2) AS month_num,
# MAGIC          max(CASE WHEN substring(anio_mes, 1, 4) = '2025' THEN rsd END) AS rsd_2025,
# MAGIC          max(CASE WHEN substring(anio_mes, 1, 4) = '2026' THEN rsd END) AS rsd_2026
# MAGIC   FROM (
# MAGIC     SELECT anio_mes,
# MAGIC            sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha)) AS rsd
# MAGIC     FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC     WHERE substring(anio_mes, 6, 2) BETWEEN '03' AND '09'
# MAGIC     GROUP BY anio_mes
# MAGIC   )
# MAGIC   GROUP BY substring(anio_mes, 6, 2)
# MAGIC )
# MAGIC ORDER BY month_num

# COMMAND ----------

# DBTITLE 1,Day-of-week profile SQL
# MAGIC %sql
# MAGIC -- Day-of-week load and profile (P3 window): 1=Sunday ... 7=Saturday
# MAGIC SELECT dow_spark AS dow,
# MAGIC        count(DISTINCT fecha) AS occurrences,
# MAGIC        round(sum(venta_neta) / count(DISTINCT fecha), 0) AS avg_rev_per_dow_day,
# MAGIC        round(sum(tickets) / count(DISTINCT fecha), 0) AS avg_tickets_per_dow_day,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2) AS avg_ticket,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1) AS promo_ticket_pct
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE periodo_prov = 'P3'
# MAGIC GROUP BY dow_spark
# MAGIC ORDER BY dow_spark

# COMMAND ----------

# DBTITLE 1,Chart: day-of-week profile
import matplotlib.pyplot as plt

# Chart 2 — Day-of-week profile (P3): revenue per day (bars, labeled) + average ticket (line)
df = spark.sql("""
  SELECT dow_spark AS dow,
         sum(venta_neta) / count(DISTINCT fecha) AS avg_rev_per_dow_day,
         sum(venta_neta) / sum(tickets) AS avg_ticket
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE periodo_prov = 'P3'
  GROUP BY dow_spark ORDER BY dow_spark
""").toPandas()
labels = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
df["day"] = df["dow"].map(lambda d: labels[d - 1])

fig, ax1 = plt.subplots(figsize=(10, 5.5))
ax2 = ax1.twinx()
bars = ax1.bar(df["day"], df["avg_rev_per_dow_day"], color="#4e79a7", label="Avg revenue per day ($, left)")
ax1.bar_label(bars, fmt="$%.0fK", fontsize=9, padding=2,
              labels=[f"${v/1000:.0f}K" for v in df["avg_rev_per_dow_day"]])
ax2.plot(df["day"], df["avg_ticket"], color="#e15759", marker="o", linewidth=2.5,
         label="Average ticket ($, right)")

ax1.set_title("P3 weekly rhythm: Friday is the peak; Saturday has the lowest traffic but the biggest tickets")
ax1.set_ylabel("Avg revenue per day ($)")
ax2.set_ylabel("Average ticket ($)")
h1, l1 = ax1.get_legend_handles_labels()
h2, l2 = ax2.get_legend_handles_labels()
ax1.legend(h1 + h2, l1 + l2, loc="lower left", fontsize=9)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Seasonality findings
# MAGIC %md
# MAGIC ## Findings — seasonality
# MAGIC
# MAGIC **1. Demand seasonality is MILD.** Normalized per store-day, monthly revenue varies only **90–106** around the 21-month average. The strongest stretch is **spring (Apr–May 2025, index 105–106)**; the weakest is **late winter (Jan–Feb, 90–92)**. The raw December 2025 revenue "dip" (−17%) is a **coverage artifact** (only 22 reporting days), not a demand drop — normalized, December is index 103.
# MAGIC
# MAGIC **2. Like-for-like demand is flat-to-declining.** Same-month revenue per store-day, 2026 vs 2025: Mar −1.9%, Apr −3.7%, May −7.7%, Jun −4.1%, Jul −3.2%, Aug +1.2%, Sep −0.9%. Total revenue growth in 2026 comes from **more stores reporting (108→115)**, not from higher per-store demand — so promo-driven revenue gains in P3 are largely offsetting a soft like-for-like base.
# MAGIC
# MAGIC **3. The weekly rhythm is the strongest seasonality.** Friday is the peak day (**$360K/day, 26.5K tickets**); Saturday has the **lowest traffic (19.2K tickets, −27% vs Friday)** but the **highest average ticket ($15.09)** — weekend visitors spend more per visit. Monday carries 14.2% promo share (the heavy-discount day from the allocation analysis) despite mid-level traffic.
# MAGIC
# MAGIC ### Implications for promo planning
# MAGIC
# MAGIC - Schedule deep promotions for **Thu–Fri**, when traffic converts discounts into volume most efficiently; use **Sat–Sun** for premium/attach offers rather than discounts (high-ticket, lower-traffic audience).
# MAGIC - **Jan–Feb is the natural window** for aggressive promo pushes (demand trough) — but monitor cannibalization, since the dose-response effect (notebook 05) will bite hardest when the base is soft.
# MAGIC - Because like-for-like demand is flat, **new-store openings and channel expansion (delivery) matter more than calendar timing** for growth.
# MAGIC
# MAGIC ### Limitations
# MAGIC
# MAGIC - Only 21 months — each calendar month appears at most twice, so month-of-year effects can't be separated from year-specific events (channel recategorization started Nov–Dec 2025).
# MAGIC - No hour-of-day data, so intra-day seasonality (lunch vs dinner) is not measurable from the gold layer.

# COMMAND ----------

# DBTITLE 1,High-demand months header
# MAGIC %md
# MAGIC ## High-demand month groups (seasonality index > 98)
# MAGIC
# MAGIC Months with a seasonality index at or below 98 (Feb 2025 = 92.1, Jan 2026 = 90.4, May 2026 = 97.7) are excluded, and the remaining months are grouped by calendar month to build a cleaned seasonal profile.

# COMMAND ----------

# DBTITLE 1,High-demand calendar months SQL
# MAGIC %sql
# MAGIC -- Monthly index with high/low flag, then calendar-month profile of high-demand months only (index > 98)
# MAGIC WITH monthly AS (
# MAGIC   SELECT anio_mes,
# MAGIC          substring(anio_mes, 6, 2) AS month_num,
# MAGIC          sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha)) AS rev_per_store_day,
# MAGIC          sum(venta_neta) / sum(tickets) AS avg_ticket,
# MAGIC          100.0 * sum(tickets_promo) / sum(tickets) AS promo_ticket_pct,
# MAGIC          sum(venta_neta) / sum(monto_desc_total) AS sales_per_discount_dollar,
# MAGIC          100 * sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))
# MAGIC                / avg(sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))) OVER () AS index_vs_avg
# MAGIC   FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC   GROUP BY anio_mes
# MAGIC )
# MAGIC SELECT month_num,
# MAGIC        count(*) AS n_months_high,
# MAGIC        round(avg(rev_per_store_day), 0) AS rev_per_store_day,
# MAGIC        round(avg(index_vs_avg), 0) AS avg_index,
# MAGIC        round(avg(avg_ticket), 2) AS avg_ticket,
# MAGIC        round(avg(promo_ticket_pct), 1) AS promo_ticket_pct,
# MAGIC        round(avg(sales_per_discount_dollar), 1) AS sales_per_discount_dollar
# MAGIC FROM monthly
# MAGIC WHERE index_vs_avg > 98
# MAGIC GROUP BY month_num
# MAGIC ORDER BY month_num

# COMMAND ----------

# DBTITLE 1,Chart: high-demand month groups
import matplotlib.pyplot as plt

# Chart 3 — Calendar-month profile using only high-demand months (index > 98), values labeled
sql = """
WITH monthly AS (
  SELECT anio_mes,
         substring(anio_mes, 6, 2) AS month_num,
         sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha)) AS rev_per_store_day,
         100 * sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))
               / avg(sum(venta_neta) / count(DISTINCT concat(store_id, '-', fecha))) OVER () AS index_vs_avg
  FROM tacobueno.gold.mv_tienda_dia_canal
  GROUP BY anio_mes
)
SELECT month_num,
       count(*) AS n_months_high,
       avg(rev_per_store_day) AS rev_per_store_day,
       avg(index_vs_avg) AS avg_index
FROM monthly
WHERE index_vs_avg > 98
GROUP BY month_num
"""
df = spark.sql(sql).toPandas().sort_values("month_num")
month_names = {"01": "Jan", "02": "Feb", "03": "Mar", "04": "Apr", "05": "May", "06": "Jun",
               "07": "Jul", "08": "Aug", "09": "Sep", "10": "Oct", "11": "Nov", "12": "Dec"}
df["month"] = df["month_num"].map(month_names)

dfig, ax = plt.subplots(figsize=(11, 5.5))
bars = ax.bar(df["month"], df["rev_per_store_day"], color="#4e79a7")
labels = [f"${v:.0f}\n(idx {i:.0f}, {n} mo)" for v, i, n in zip(df["rev_per_store_day"], df["avg_index"], df["n_months_high"])]
ax.bar_label(bars, labels=labels, fontsize=8, padding=2)

ax.set_title("Calendar-month demand profile — high-demand months only (seasonality index > 98)\nLabel: revenue per store-day, index, months included")
ax.set_ylabel("Revenue per store-day ($)")
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,High-demand profile reading
# MAGIC %md
# MAGIC ### Reading the high-demand profile
# MAGIC
# MAGIC - **Excluded months (index ≤ 98):** only 3 of 21 — Feb 2025 (92), Jan 2026 (90), May 2026 (98). Notably, **May 2026 is a May below the bar** — the like-for-like decline (-7.6% vs May 2025) pushed it out of the high-season group, while May 2025 was the strongest month of the series (106).
# MAGIC - **No month is dropped for both years** — the weak months differ by year (Feb 2025 vs Jan 2026), so the cleaned profile keeps every calendar month represented and the "low season" is a January–February phenomenon, not a broad winter trough.
# MAGIC - **With the noise removed, the calendar ranking is: May (3,005) > Dec (2,935) > Apr (2,933) > Mar (2,901)** at the top; the softest surviving months are Feb (2,801) and Aug (2,815). The spread between best and worst surviving month is only ~7%, confirming again that within-year demand variation is modest — promo timing should lean on the **weekly rhythm (Thu–Fri)** more than the monthly calendar.

# COMMAND ----------

