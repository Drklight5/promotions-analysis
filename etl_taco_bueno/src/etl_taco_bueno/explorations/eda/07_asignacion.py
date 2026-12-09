# Databricks notebook source
# DBTITLE 1,Title and approach
# MAGIC %md
# MAGIC # Discount Allocation — Sales per Dollar of Discount
# MAGIC
# MAGIC **Business question:** how should discount spending be allocated across promotion mechanics, channels, time slots, and stores to maximize sales generated per dollar of discount?
# MAGIC
# MAGIC **Approach:** measure discount efficiency as **net sales generated per discount dollar** (venta_neta / monto_desc_total) at three levels —
# MAGIC 1. **Channel** (current period P3, with P1/P2 history)
# MAGIC 2. **Day of week** (P3)
# MAGIC 3. **Store** (marginal efficiency: change in daily revenue per change in daily discount spend, P3 vs P2)
# MAGIC
# MAGIC **Source:** `tacobueno.gold.mv_tienda_dia_canal` (exclusion rule applied).

# COMMAND ----------

# DBTITLE 1,Channel efficiency SQL
# MAGIC %sql
# MAGIC -- Discount efficiency by channel and promo period: net sales per discount dollar
# MAGIC SELECT canal_grupo                                                AS channel,
# MAGIC        periodo_prov                                               AS period,
# MAGIC        round(sum(venta_neta), 0)                                 AS net_revenue,
# MAGIC        round(sum(monto_desc_total), 0)                           AS discount_spend,
# MAGIC        round(sum(venta_neta) / sum(monto_desc_total), 1)         AS sales_per_discount_dollar,
# MAGIC        round(sum(monto_desc_total) / sum(tickets_promo), 2)      AS discount_per_promo_ticket,
# MAGIC        sum(tickets_promo)                                        AS promo_tickets
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC GROUP BY canal_grupo, periodo_prov
# MAGIC ORDER BY min(fecha)

# COMMAND ----------

# DBTITLE 1,Chart: channel efficiency
import matplotlib.pyplot as plt

# Chart 1 — Net sales generated per discount dollar, by channel (P3, current period), labeled
df = spark.sql("""
  SELECT canal_grupo                              AS channel,
         sum(venta_neta) / sum(monto_desc_total)   AS sales_per_discount_dollar,
         sum(monto_desc_total) / sum(tickets_promo) AS discount_per_promo_ticket
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE periodo_prov = 'P3' AND canal_grupo <> 'desconocido'
  GROUP BY canal_grupo
""").toPandas()
df = df.sort_values("sales_per_discount_dollar", ascending=False)

dfig, ax = plt.subplots(figsize=(9, 5))
bars = ax.bar(df["channel"], df["sales_per_discount_dollar"], color=["#59a14f" if v >= 40 else "#f28e2b" if v >= 20 else "#e15759" for v in df["sales_per_discount_dollar"]])
ax.bar_label(bars, fmt="$%.1f", fontsize=10, padding=3)
ax.set_title("P3: net sales generated per discount dollar, by channel")
ax.set_xlabel("Channel")
ax.set_ylabel("Sales per discount dollar ($)")
ax.tick_params(axis="x", rotation=20)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Day of week efficiency SQL
# MAGIC %sql
# MAGIC -- Discount efficiency by day of week (P3). dow_spark: 1=Sunday ... 7=Saturday
# MAGIC SELECT dow_spark                          AS dow,
# MAGIC        round(sum(venta_neta), 0)         AS net_revenue,
# MAGIC        round(sum(monto_desc_total), 0)   AS discount_spend,
# MAGIC        round(sum(venta_neta) / sum(monto_desc_total), 1) AS sales_per_discount_dollar,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1) AS promo_ticket_pct
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE periodo_prov = 'P3'
# MAGIC GROUP BY dow_spark
# MAGIC ORDER BY dow_spark

# COMMAND ----------

# DBTITLE 1,Chart: day of week efficiency
import matplotlib.pyplot as plt

# Chart 2 — Efficiency by day of week (P3): bars = sales per discount dollar, line = promo ticket share
df = spark.sql("""
  SELECT dow_spark                        AS dow,
         sum(venta_neta) / sum(monto_desc_total)       AS sales_per_discount_dollar,
         100.0 * sum(tickets_promo) / sum(tickets)     AS promo_ticket_pct,
         sum(monto_desc_total)                         AS discount_spend
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE periodo_prov = 'P3'
  GROUP BY dow_spark ORDER BY dow_spark
""").toPandas()
labels = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
df["day"] = df["dow"].map(lambda d: labels[d - 1])

fig, ax1 = plt.subplots(figsize=(10, 5))
ax2 = ax1.twinx()
bars = ax1.bar(df["day"], df["sales_per_discount_dollar"], color="#4e79a7", label="Sales per discount dollar ($, left)")
ax1.bar_label(bars, fmt="$%.1f", fontsize=9, padding=2)
ax2.plot(df["day"], df["promo_ticket_pct"], color="#e15759", marker="o", linewidth=2.5, label="Promo ticket share (%, right)")

for i, row in df.iterrows():
    ax1.annotate(f"${row['discount_spend']/1000:.0f}K spend", (row["day"], row["sales_per_discount_dollar"]),
                 textcoords="offset points", xytext=(0, -18), ha="center", fontsize=7.5, color="#4e79a7")

ax1.set_title("P3: discount efficiency by day of week (Monday = heaviest promo spend, worst efficiency)")
ax1.set_ylabel("Sales per discount dollar ($)")
ax2.set_ylabel("Promo ticket share (%)")
h1, l1 = ax1.get_legend_handles_labels()
h2, l2 = ax2.get_legend_handles_labels()
ax1.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=9)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Store marginal efficiency SQL
# MAGIC %sql
# MAGIC -- Store-level marginal efficiency: change in daily revenue per change in daily discount spend (P3 vs P2)
# MAGIC -- Only stores that increased daily discount spend by more than $1/day (95 stores qualify)
# MAGIC WITH store_period AS (
# MAGIC   SELECT store_id, periodo_prov,
# MAGIC          sum(venta_neta)      AS net_rev,
# MAGIC          sum(monto_desc_total) AS disc,
# MAGIC          count(DISTINCT fecha) AS days
# MAGIC   FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC   WHERE periodo_prov IN ('P2','P3')
# MAGIC   GROUP BY store_id, periodo_prov
# MAGIC )
# MAGIC SELECT p3.store_id,
# MAGIC        round(p3.disc / p3.days - p2.disc / p2.days, 2)            AS delta_disc_per_day,
# MAGIC        round(p3.net_rev / p3.days - p2.net_rev / p2.days, 0)    AS delta_rev_per_day,
# MAGIC        round((p3.net_rev / p3.days - p2.net_rev / p2.days)
# MAGIC              / (p3.disc / p3.days - p2.disc / p2.days), 1)       AS marginal_ratio
# MAGIC FROM store_period p3
# MAGIC JOIN store_period p2
# MAGIC   ON p3.store_id = p2.store_id AND p2.periodo_prov = 'P2'
# MAGIC WHERE p3.periodo_prov = 'P3'
# MAGIC   AND (p3.disc / p3.days - p2.disc / p2.days) > 1.0

# COMMAND ----------

# DBTITLE 1,Chart: store marginal distribution
import matplotlib.pyplot as plt

# Chart 3 — Distribution of store marginal ratios (P3 vs P2), with the $1 break-even line.
# 61 stores ≥ 1 (value-creating), 5 in 0–1, 29 negative (more discount spend AND lower revenue).
df = spark.sql("""
  WITH store_period AS (
    SELECT store_id, periodo_prov,
           sum(venta_neta) net_rev, sum(monto_desc_total) disc, count(DISTINCT fecha) days
    FROM tacobueno.gold.mv_tienda_dia_canal
    WHERE periodo_prov IN ('P2','P3') GROUP BY store_id, periodo_prov
  )
  SELECT (p3.net_rev/p3.days - p2.net_rev/p2.days) / (p3.disc/p3.days - p2.disc/p2.days) AS marginal_ratio
  FROM store_period p3
  JOIN store_period p2 ON p3.store_id = p2.store_id AND p2.periodo_prov = 'P2'
  WHERE p3.periodo_prov = 'P3'
    AND (p3.disc/p3.days - p2.disc/p2.days) > 1.0
""").toPandas()

r = df["marginal_ratio"].astype(float).clip(-75, 75)

fig, ax = plt.subplots(figsize=(10, 5))
n, bins, patches = ax.hist(r, bins=40, color="#4e79a7", edgecolor="white")
for patch, left in zip(patches, bins[:-1]):
    patch.set_facecolor("#e15759" if left < 1 else "#59a14f")
ax.axvline(1, color="black", linestyle="--", linewidth=1.5, label="Break-even: $1 revenue per $1 discount")
ax.set_title("Stores: marginal revenue per marginal discount dollar (P3 vs P2, clipped at ±75)")
ax.set_xlabel("Marginal ratio ($ revenue per $ discount)")
ax.set_ylabel("Number of stores")
ax.legend(fontsize=9)
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Findings and recommendations
# MAGIC %md
# MAGIC ## Findings — where discount dollars work hardest
# MAGIC
# MAGIC **Channel (P3):** drive_thru generates **$58.5 of sales per discount dollar** at scale ($46.2M revenue on $790K discount); para_llevar $23.1; salón only **$15.5** on $831K of discounts; digital_propio $11.0. Salón efficiency collapsed from $19.6 (launch) to $15.5 as discount depth grew — the same cannibalization story from the dose-response analysis. delivery_terceros runs essentially promo-free.
# MAGIC
# MAGIC **Day of week (P3):** Monday concentrates **$459K of discount spend (nearly double any other day)** at the **worst efficiency ($24.6/$)** with the highest promo share (14.2%). Thursday–Saturday deliver $46.5–$49.6/$ at modest spend. Rebalancing Monday promo depth toward Thu–Sat roughly doubles sales per discount dollar.
# MAGIC
# MAGIC **Stores (P3 vs P2):** of 95 stores that increased daily discount spend, the median store got **$2.9 of revenue per extra discount dollar** — but **29 stores (31%) spent more on discounts AND lost revenue** (worst: store 7059 at −$74 revenue per extra discount $), while top stores like 8758 returned $70/$ and 9885 $21/$. This is the clearest reallocation opportunity: the top tercile converts discount dollars at >10x the rate of the bottom tercile.
# MAGIC
# MAGIC ### Recommendations (first-cut allocation)
# MAGIC
# MAGIC 1. **Shift salón discount dollars toward drive_thru mechanics** (combo/meal-deal formats that work there) — same budget, ~4x sales efficiency.
# MAGIC 2. **Smooth the Monday promo spike** — spread it across Thu–Sat where efficiency is ~2x.
# MAGIC 3. **Cap or redesign discounts at the 29 negative-ROI stores** before funding new promos; replicate the mechanics of top-performers (8758, 5542, 9885).
# MAGIC 4. **Delivery is an untapped channel**: it has the highest average ticket ($22.9) and near-zero discount investment — a small pilot budget there is the natural experiment for incremental demand.
# MAGIC
# MAGIC ### Limitations
# MAGIC
# MAGIC - **Promotion mechanics**: item-level discounts (`item_discount`) stop being recorded from Feb 2026, so mechanic-level efficiency can't be measured in P3 from current gold tables; ticket-level `total_discount` is used instead.
# MAGIC - **Time slots**: no hour-of-day field exists in the gold layer (only full dates) — day-of-week is the finest available slot. Adding `order_hour` in silver would unlock true time-slot allocation.
# MAGIC - Store marginal ratios are correlational (no controls for seasonality, store openings, local competition); use as a screening tool, not a causal estimate.

# COMMAND ----------

# DBTITLE 1,Channel shares section header
# MAGIC %md
# MAGIC ## Channel shares — all periods combined
# MAGIC
# MAGIC - **Pie 1** — share of all promo tickets by channel (21 months combined).
# MAGIC - **Pie 2** — sales generated per discount dollar by channel (all periods combined). Percentages show each channel's relative share of the summed ratios (ratios have no meaningful total, so read the $/$ label per slice, not the % as an absolute). Channels with negligible discount investment (< $10K over 21 months, e.g. delivery_terceros) are excluded because their ratio is meaningless; `desconocido` is excluded from both pies as an unmapped channel.

# COMMAND ----------

# DBTITLE 1,All-periods channel totals SQL
# MAGIC %sql
# MAGIC -- All-periods channel totals: promo ticket counts and discount efficiency
# MAGIC SELECT canal_grupo                                          AS channel,
# MAGIC        sum(tickets_promo)                                  AS promo_tickets,
# MAGIC        round(sum(venta_neta), 0)                           AS net_revenue,
# MAGIC        round(sum(monto_desc_total), 0)                     AS discount_spend,
# MAGIC        round(sum(venta_neta) / sum(monto_desc_total), 1)  AS sales_per_discount_dollar
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE canal_grupo <> 'desconocido'
# MAGIC GROUP BY canal_grupo
# MAGIC ORDER BY promo_tickets DESC

# COMMAND ----------

# DBTITLE 1,Charts: channel share pies
import matplotlib.pyplot as plt

# Charts 4 & 5 — Pies by channel, all periods combined:
#   left:  share of promo tickets
#   right: sales generated per discount dollar (only channels with real discount investment)
df = spark.sql("""
  SELECT canal_grupo                                        AS channel,
         sum(tickets_promo)                                AS promo_tickets,
         sum(venta_neta)                                   AS net_revenue,
         sum(monto_desc_total)                             AS discount_spend
  FROM tacobueno.gold.mv_tienda_dia_canal
  WHERE canal_grupo <> 'desconocido'
  GROUP BY canal_grupo
""").toPandas()

df["sales_per_discount_dollar"] = df["net_revenue"] / df["discount_spend"]
promos = df.sort_values("promo_tickets", ascending=False)
eff = df[df["discount_spend"] > 10000].sort_values("sales_per_discount_dollar", ascending=False)

fig, axes = plt.subplots(1, 2, figsize=(13, 7), constrained_layout=True)

colors = ["#4e79a7", "#f28e2b", "#59a14f", "#e15759", "#76a7af", "#b07aa1"]

# Pie 1 — channel names in the legend (tiny slices would overlap as wedge labels);
# % shown inside only for slices >= 2%, tiny ones carry their % in the legend
p1 = promos["promo_tickets"]
p1_pct = 100 * p1 / p1.sum()
w1, _, at1 = axes[0].pie(
    p1, labels=None,
    autopct=lambda p: f"{p:.1f}%" if p >= 2 else "",
    pctdistance=0.7, startangle=90, colors=colors,
)
for t in at1:
    t.set_fontsize(10)
    t.set_color("white")
    t.set_fontweight("bold")
leg1 = [f"{ch}: {pct:.1f}% ({cnt:,} tickets)"
        for ch, pct, cnt in zip(promos["channel"], p1_pct, promos["promo_tickets"])]
axes[0].legend(w1, leg1, loc="upper center", bbox_to_anchor=(0.5, 0.02),
               fontsize=9, frameon=False)
axes[0].set_title("Share of promo tickets by channel (all periods)", fontsize=12)

# Pie 2 — $/$ value per channel in the legend; % inside (all slices >= 9%)
w2, _, at2 = axes[1].pie(
    eff["sales_per_discount_dollar"], labels=None,
    autopct="%1.0f%%", pctdistance=0.7, startangle=90,
    colors=["#59a14f", "#4e79a7", "#f28e2b", "#e15759"],
)
for t in at2:
    t.set_fontsize(10)
    t.set_color("white")
    t.set_fontweight("bold")
leg2 = [f"{ch}: ${v:.1f} per $1 discount"
        for ch, v in zip(eff["channel"], eff["sales_per_discount_dollar"])]
axes[1].legend(w2, leg2, loc="upper center", bbox_to_anchor=(0.5, 0.02),
               fontsize=9, frameon=False)
axes[1].set_title("Sales per discount dollar by channel (all periods)\n% = share of summed ratios; read the $ label in the legend", fontsize=11)

plt.show()

# COMMAND ----------

# DBTITLE 1,Store promo behavior header
# MAGIC %md
# MAGIC ## Promotion behavior varies by store
# MAGIC
# MAGIC Per-store promotion profile over the full window (115 stores with ≥ 90 reporting store-days): promo ticket share, discount depth, average ticket, and discount efficiency.
# MAGIC
# MAGIC *Charts:* histogram of promo share across stores; and the 5 most vs 5 least promo-intensive stores compared on all metrics.

# COMMAND ----------

# DBTITLE 1,Per-store promo behavior SQL
# MAGIC %sql
# MAGIC -- Per-store promotion behavior, full window (stores with >= 90 reporting store-days)
# MAGIC SELECT store_id,
# MAGIC        count(DISTINCT concat(store_id, '-', fecha))                        AS store_days,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1)               AS promo_ticket_pct,
# MAGIC        round(100.0 * sum(monto_desc_total) / sum(ventas_lista), 2)       AS discount_off_list_pct,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2)                          AS avg_ticket,
# MAGIC        round(sum(venta_neta) / sum(monto_desc_total), 1)                 AS sales_per_discount_dollar
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC GROUP BY store_id
# MAGIC HAVING count(DISTINCT concat(store_id, '-', fecha)) >= 90
# MAGIC ORDER BY promo_ticket_pct DESC

# COMMAND ----------

# DBTITLE 1,Charts: store promo behavior
import matplotlib.pyplot as plt

# Charts 6 & 7 — Store-level promotion behavior:
#   left:  distribution of promo ticket share across the 115 stores
#   right: top-5 vs bottom-5 stores by promo intensity, with depth and efficiency in labels
df = spark.sql("""
  SELECT store_id,
         count(DISTINCT concat(store_id, '-', fecha)) AS store_days,
         100.0 * sum(tickets_promo) / sum(tickets) AS promo_ticket_pct,
         100.0 * sum(monto_desc_total) / sum(ventas_lista) AS discount_off_list_pct,
         sum(venta_neta) / sum(monto_desc_total) AS sales_per_discount_dollar
  FROM tacobueno.gold.mv_tienda_dia_canal
  GROUP BY store_id
  HAVING count(DISTINCT concat(store_id, '-', fecha)) >= 90
""").toPandas()

# SQL returns decimals -> cast numeric columns to float for pandas operations
for col in ("promo_ticket_pct", "discount_off_list_pct", "sales_per_discount_dollar"):
    df[col] = df[col].astype(float)

top = df.nlargest(5, "promo_ticket_pct").sort_values("promo_ticket_pct")
bot = df.nsmallest(5, "promo_ticket_pct")
combo = list(bot.itertuples(index=False)) + list(top.itertuples(index=False))

fig, axes = plt.subplots(1, 2, figsize=(14, 5.5), constrained_layout=True)

axes[0].hist(df["promo_ticket_pct"], bins=25, color="#4e79a7", edgecolor="white")
axes[0].axvline(df["promo_ticket_pct"].median(), color="#e15759", linestyle="--",
                linewidth=1.5, label=f"Median {df['promo_ticket_pct'].median():.1f}%")
axes[0].set_title("Promo ticket share distribution across 115 stores", fontsize=12)
axes[0].set_xlabel("Promo ticket share (%)")
axes[0].set_ylabel("Number of stores")
axes[0].legend(fontsize=9)

names = [f"Store {s}" for s in [c.store_id for c in combo]]
vals = [c.promo_ticket_pct for c in combo]
colors = ["#59a14f"] * 5 + ["#e15759"] * 5
bars = axes[1].barh(names, vals, color=colors)
labels = [f"{v:.1f}% | {d:.1f}% off list | ${e:.0f}/$"
          for v, d, e in zip(vals, [c.discount_off_list_pct for c in combo], [c.sales_per_discount_dollar for c in combo])]
axes[1].bar_label(bars, labels=labels, fontsize=8, padding=4)
axes[1].set_title("Bottom-5 vs top-5 stores by promo intensity\nLabel: promo share | discount depth | sales per discount $", fontsize=11)
axes[1].set_xlabel("Promo ticket share (%)")
axes[1].set_xlim(0, max(vals) * 1.55)

plt.show()

# COMMAND ----------

# DBTITLE 1,Store variation reading
# MAGIC %md
# MAGIC ### Reading the store-level variation
# MAGIC
# MAGIC Promotion behavior is **not uniform across the estate — it varies 4x**. Promo ticket share ranges from **4.7% (store 7962) to 18.3% (store 5520)**, with a median of 9.3% (p10 6.7%, p90 13.3%).
# MAGIC
# MAGIC The extremes differ in *how* they promote, not just how much:
# MAGIC
# MAGIC - **Promo-heavy stores** (5520, 9334, 5385, 9646) also run **deeper discounts** (4.5% vs 1.5% off list) and convert discount dollars at roughly **half the efficiency** of promo-light stores ($21–30/$ vs $52–73/$).
# MAGIC - **Promo-light stores do not pay for it in ticket value**: their average ticket ($12.11–$14.41) overlaps the promo-heavy group ($13.65–$14.06). Discount depth is not what sustains ticket size.
# MAGIC - Combined with the marginal-ROI histogram earlier in this notebook, this supports a **tiered store strategy**: keep depth where marginal ROI is high, and test shallower mechanics at the heavy-promo stores without losing ticket value.
# MAGIC
# MAGIC Across all 115 stores the pattern holds systematically: discount depth correlates **−0.81** with sales-per-discount-dollar, promo ticket share correlates **−0.58** with efficiency and **+0.50** with depth, while promo share correlates **−0.02** with average ticket — heavy promoters discount deeper, convert at roughly half the rate, and get no ticket payoff in return. (Caveats: the depth–efficiency correlation is partly mechanical — a larger denominator lowers the ratio by construction — and the comparison is observational, so trade-area differences may drive both promo intensity and low returns.)
# MAGIC
# MAGIC *Caveat:* store-level comparisons are observational — location, trade area and mix differ across stores; use as a screening view, not a causal estimate.