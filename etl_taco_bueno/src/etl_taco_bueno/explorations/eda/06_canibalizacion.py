# Databricks notebook source
# DBTITLE 1,Title and context
# MAGIC %md
# MAGIC # Cannibalization Analysis — Salón Channel
# MAGIC
# MAGIC **Business question:** are promotions in the dine-in (salón) channel generating incremental revenue, or cannibalizing full-price sales?
# MAGIC
# MAGIC **The signal:** from Dec 2025 to Sep 2026, salón promo ticket share climbed 12.4% → 22.7% and discount depth 2.9% → 7.2% off list, while the salón average ticket fell ~13% ($15.09 → $13.15) — and the chain's overall average ticket **rose** over the same window, ruling out a chain-wide price/menu effect.
# MAGIC
# MAGIC **Sources:** `tacobueno.gold.mv_tienda_dia_canal` (salón metrics), `tacobueno.gold.mv_promo_resumen_mes` (chain control).

# COMMAND ----------

# DBTITLE 1,Salon monthly metrics
# MAGIC %sql
# MAGIC -- Salón monthly: avg ticket vs promo intensity (promo ticket share and discount depth off list)
# MAGIC SELECT anio_mes                                                AS month,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2)                     AS avg_ticket,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1)         AS promo_ticket_pct,
# MAGIC        round(100.0 * sum(monto_desc_total) / sum(ventas_lista), 2) AS discount_off_list_pct,
# MAGIC        sum(tickets)                                                AS tickets
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE canal_grupo = 'salon'
# MAGIC GROUP BY anio_mes
# MAGIC ORDER BY anio_mes

# COMMAND ----------

# DBTITLE 1,Chart: cannibalization scissors
import matplotlib.pyplot as plt

# Chart 1 — "Scissors": salón avg ticket (left axis, with chain control) vs promo intensity (right axis)
salon = spark.sql("""
  SELECT anio_mes                                        AS month,
         sum(venta_neta) / sum(tickets)                    AS avg_ticket,
         100.0 * sum(tickets_promo) / sum(tickets)          AS promo_ticket_pct,
         100.0 * sum(monto_desc_total) / sum(ventas_lista) AS discount_off_list_pct
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE canal_grupo = 'salon'
  GROUP BY anio_mes ORDER BY anio_mes
""").toPandas()

chain = spark.sql("""
  SELECT anio_mes AS month, venta_neta / tickets AS avg_ticket
  FROM tacobueno.gold.mv_promo_resumen_mes
  ORDER BY anio_mes
""").toPandas()

fig, ax1 = plt.subplots(figsize=(13, 5.5))
ax2 = ax1.twinx()

ax1.plot(salon["month"], salon["avg_ticket"], color="#4e79a7", marker="o", linewidth=2.5,
         label="Salón avg ticket (USD, left)")
ax1.plot(chain["month"], chain["avg_ticket"], color="#76a7af", linestyle="--", linewidth=1.8,
         label="Chain avg ticket (USD, left, control)")
ax2.plot(salon["month"], salon["promo_ticket_pct"], color="#e15759", marker="s", linewidth=2.2,
         label="Salón promo tickets (%, right)")
ax2.plot(salon["month"], salon["discount_off_list_pct"], color="#f28e2b", marker="^", linewidth=2.0,
         label="Salón discount off list (%, right)")

ax1.set_title("Cannibalization in salón: avg ticket falls as promo intensity climbs (chain ticket rises)")
ax1.set_xlabel("Month")
ax1.set_ylabel("Average ticket (USD)")
ax2.set_ylabel("Promo intensity (%)")
ax1.tick_params(axis="x", rotation=90)
h1, l1 = ax1.get_legend_handles_labels()
h2, l2 = ax2.get_legend_handles_labels()
ax1.legend(h1 + h2, l1 + l2, loc="upper right", fontsize=8.5)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Chart: dose-response scatter
import matplotlib.pyplot as plt
import numpy as np

# Chart 2 — Dose-response: salón avg ticket vs discount depth, with fitted trend.
# Each point is one month; the negative slope is the cannibalization rate.
salon = spark.sql("""
  SELECT anio_mes                             AS month,
         sum(venta_neta) / sum(tickets)        AS avg_ticket,
         100.0 * sum(monto_desc_total) / sum(ventas_lista) AS discount_off_list_pct
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE canal_grupo = 'salon'
  GROUP BY anio_mes ORDER BY anio_mes
""").toPandas()

x = salon["discount_off_list_pct"].astype(float)
y = salon["avg_ticket"].astype(float)
r = np.corrcoef(x, y)[0, 1]
m, b = np.polyfit(x, y, 1)

fig, ax = plt.subplots(figsize=(8.5, 5.5))
ax.scatter(x, y, s=70, color="#4e79a7", alpha=0.8, edgecolor="white")
xs = np.linspace(x.min(), x.max(), 50)
ax.plot(xs, m * xs + b, color="#e15759", linewidth=2.2, linestyle="--",
        label=f"Trend: {m:.2f} USD per +1pp discount")

for _, row in salon.iterrows():
    if row["month"] in ("2025-05", "2025-12", "2026-01", "2026-09"):
        ax.annotate(row["month"], (row["discount_off_list_pct"], row["avg_ticket"]),
                    textcoords="offset points", xytext=(6, 4), fontsize=8)

ax.set_title(f"Salón: average ticket vs discount depth (r = {r:.2f})")
ax.set_xlabel("Discount off list price (%)")
ax.set_ylabel("Average ticket (USD)")
ax.legend(fontsize=9)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Channel numbers section header
# MAGIC %md
# MAGIC ## Promo intensity by channel — concrete numbers
# MAGIC
# MAGIC Grouped by promo period, with values labeled on every bar. Salón stands out: highest promo ticket share (20.9% in P3), deepest discounts (6.1% off list) and the biggest ticket drop. `digital_propio` is the most promo-dependent channel in P3 (37.8%); `delivery_terceros` runs promo-free.

# COMMAND ----------

# DBTITLE 1,Channel by period metrics
# MAGIC %sql
# MAGIC -- Promo intensity and ticket value by channel and promo period ('desconocido' excluded)
# MAGIC SELECT canal_grupo                                              AS channel,
# MAGIC        periodo_prov                                             AS period,
# MAGIC        sum(tickets)                                            AS tickets,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2)               AS avg_ticket,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1)   AS promo_ticket_pct,
# MAGIC        round(100.0 * sum(monto_desc_total) / sum(ventas_lista), 2) AS discount_off_list_pct
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE canal_grupo <> 'desconocido'
# MAGIC GROUP BY canal_grupo, periodo_prov
# MAGIC ORDER BY canal_grupo, min(fecha)

# COMMAND ----------

# DBTITLE 1,Chart: channel numbers with labels
import matplotlib.pyplot as plt

# Chart 3 — Promo intensity by channel and period, with concrete values labeled on every bar
df = spark.sql("""
  SELECT canal_grupo                                              AS channel,
         periodo_prov                                             AS period,
         sum(venta_neta) / sum(tickets)                           AS avg_ticket,
         100.0 * sum(tickets_promo) / sum(tickets)               AS promo_ticket_pct,
         100.0 * sum(monto_desc_total) / sum(ventas_lista)       AS discount_off_list_pct
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE canal_grupo <> 'desconocido'
  GROUP BY canal_grupo, periodo_prov
""").toPandas()

period_order = ["P1_lanzamiento", "P1_estable", "P2", "P3"]
metrics = [
    ("promo_ticket_pct",     "Promo ticket share (%)",      "%.1f"),
    ("discount_off_list_pct", "Discount off list (%)",      "%.2f"),
    ("avg_ticket",           "Average ticket (USD)",       "%.2f"),
]

fig, axes = plt.subplots(1, 3, figsize=(17, 5.5))
for ax, (col, title, fmt) in zip(axes, metrics):
    piv = df.pivot_table(index="channel", columns="period", values=col)
    piv = piv[[c for c in period_order if c in piv.columns]]
    piv.plot.bar(ax=ax, width=0.85, legend=False)
    ax.set_title(title)
    ax.set_xlabel("")
    ax.set_ylabel("")
    ax.tick_params(axis="x", rotation=30)
    for container in ax.containers:
        ax.bar_label(container, fmt=fmt, fontsize=7, padding=2)

handles, labels = axes[0].get_legend_handles_labels()
fig.legend(handles, labels, title="Period", loc="lower center", ncol=4, fontsize=9)
fig.suptitle("Promo intensity by channel and period (values labeled)", fontsize=13)
plt.tight_layout(rect=[0, 0.07, 1, 1])
plt.show()

# COMMAND ----------

# DBTITLE 1,Reading the graphs
# MAGIC %md
# MAGIC ## Reading the graphs
# MAGIC
# MAGIC - **Scissors chart:** the blue salón ticket line and the red/orange promo-intensity lines cross in opposite directions from Dec 2025 onward, while the dashed chain control line keeps rising — the ticket decline is salón-specific and moves with promotional intensity, not with chain-wide pricing.
# MAGIC - **Dose-response chart:** each point is a month; the trend slope is the cannibalization rate (USD of average ticket lost per additional percentage point of discount off list). The strong negative correlation confirms the direction of the effect.
# MAGIC
# MAGIC **Caveat:** this is correlational evidence at monthly aggregate level; a store-level difference-in-differences (high-promo vs low-promo stores) is the recommended next step to establish causality.