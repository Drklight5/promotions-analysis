# Databricks notebook source
# DBTITLE 1,Title and context
# MAGIC %md
# MAGIC # Promo Lift Analysis — Analytical Approach & Key Findings
# MAGIC
# MAGIC **Business question:** Which promotions actually generate incremental revenue versus simply cannibalizing full-price sales — and does the effect differ by channel and store?
# MAGIC
# MAGIC **Data sources (gold layer, exclusion rule already applied):**
# MAGIC - `tacobueno.gold.mv_tienda_dia_canal` — 1 row per store × day × channel (119 stores, Jan 2025 – Sep 2026)
# MAGIC - `tacobueno.gold.mv_promo_resumen_mes` — monthly promo summary (21 months)
# MAGIC
# MAGIC **Approach:** compare traffic (tickets/day), spend per customer (avg ticket) and promo intensity (% promo tickets, discount depth vs. list) across the four defined promo periods (P1_lanzamiento, P1_estable, P2, P3), by channel and store.

# COMMAND ----------

# DBTITLE 1,Monthly promo trend
# MAGIC %sql
# MAGIC -- Monthly promo participation and discount trend (21 months)
# MAGIC SELECT anio_mes,
# MAGIC        tickets,
# MAGIC        tickets_promo,
# MAGIC        pct_promo,                          -- % of tickets with promo (0-100 scale)
# MAGIC        round(venta_neta, 0)         AS venta_neta,
# MAGIC        round(monto_desc_total, 0)   AS monto_desc,
# MAGIC        round(desc_por_ticket_promo, 2) AS desc_por_ticket_promo
# MAGIC FROM tacobueno.gold.mv_promo_resumen_mes
# MAGIC ORDER BY anio_mes

# COMMAND ----------

# DBTITLE 1,Period comparison
# MAGIC %sql
# MAGIC -- KPI comparison across promo periods: traffic, avg ticket, promo share, discount depth
# MAGIC SELECT periodo_prov,
# MAGIC        count(DISTINCT fecha)                                  AS dias,
# MAGIC        round(sum(tickets) / count(DISTINCT fecha), 0)         AS tickets_por_dia,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2)               AS ticket_promedio,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1)   AS pct_tickets_promo,
# MAGIC        round(100.0 * sum(monto_desc_total) / sum(ventas_lista), 2) AS pct_desc_sobre_lista,
# MAGIC        round(sum(venta_neta) / sum(n_items), 2)               AS precio_prom_item
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC GROUP BY periodo_prov
# MAGIC ORDER BY min(fecha)

# COMMAND ----------

# DBTITLE 1,Channel by period
# MAGIC %sql
# MAGIC -- Promo ticket share by channel and period ('desconocido' excluded from channel analysis)
# MAGIC SELECT canal_grupo, periodo_prov,
# MAGIC        sum(tickets)                                          AS tickets,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2)               AS ticket_promedio,
# MAGIC        round(100.0 * sum(tickets_promo) / sum(tickets), 1)   AS pct_promo,
# MAGIC        round(100.0 * sum(monto_desc_total) / sum(ventas_lista), 2) AS pct_desc_lista
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC WHERE canal_grupo <> 'desconocido'
# MAGIC GROUP BY canal_grupo, periodo_prov
# MAGIC ORDER BY canal_grupo, min(fecha)

# COMMAND ----------

# DBTITLE 1,Monthly channel mix
# MAGIC %sql
# MAGIC -- Monthly channel mix (watch the para_llevar -> drive_thru flip Dec 2025-Jan 2026;
# MAGIC -- likely POS recategorization, verify before behavioral conclusions)
# MAGIC SELECT anio_mes, canal_grupo,
# MAGIC        sum(tickets)                            AS tickets,
# MAGIC        round(sum(venta_neta) / sum(tickets), 2) AS ticket_promedio
# MAGIC FROM tacobueno.gold.mv_tienda_dia_canal
# MAGIC GROUP BY anio_mes, canal_grupo
# MAGIC ORDER BY anio_mes, canal_grupo

# COMMAND ----------

# DBTITLE 1,Key findings, caveats, next steps
# MAGIC %md
# MAGIC ## Key findings
# MAGIC
# MAGIC - **Promos bought traffic, not spend.** Launch period: 17% promo tickets, 5.1% off list, peak traffic (~25K tickets/day) but lowest avg ticket ($12.46). P2: traffic −6.5%, ticket up to $13.30; P3 ticket $13.50.
# MAGIC - **Salón margin erosion.** Promo share 12.4% → 20.9% (P1_estable → P3), discount depth 2.7% → 6.1% off list, avg ticket fell 17% ($15.64 → $13.02) — cannibalization signal in dine-in.
# MAGIC - **digital_propio depends on promos** (37.8% promo tickets, 8.4% off list in P3); **delivery_terceros runs almost promo-free** (0.03–0.06% off list).
# MAGIC - **Promo intensity climbing again:** 21.3% (Jan 2025) → 6.8% (Dec 2025) → 10.5% (Sep 2026), but at shallower discounts per promo ticket (~$3.30 vs ~$4.20).
# MAGIC
# MAGIC ## Caveats
# MAGIC
# MAGIC - Channel-mix flip Dec 2025–Jan 2026 (para_llevar ~500K/mo → ~50K; drive_thru 0 → ~480K) likely reflects POS recategorization — pending verification.
# MAGIC - `item_discount` is 0 from Feb 2026 onward; post-Feb promo identification relies on ticket-level `total_discount`.
# MAGIC
# MAGIC ## Next steps
# MAGIC
# MAGIC - Store-level difference-in-differences: compare high-promo vs low-promo stores within the same period.
# MAGIC - Quantify incremental revenue per promo period against a store-level baseline.