# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Promo Clustering Evidence, Seasonality & Cannibalization
# MAGIC
# MAGIC This notebook reproduces the store clustering from `02_promo_react`, proves the key findings with visual evidence, and deepens the analysis of **seasonality confounding** and **revenue cannibalization** — comparing how promotions affect ticket volume vs. net revenue across the four store clusters in P1_estable and P3.

# COMMAND ----------

# DBTITLE 1,Install statsmodels
# MAGIC %pip install statsmodels

# COMMAND ----------

# DBTITLE 1,Setup: data, clusters, tienda-semana
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from sklearn.preprocessing import RobustScaler
from sklearn.cluster import KMeans
import statsmodels.formula.api as smf
from scipy.stats import kruskal

TBL_TV = "tacobueno.discounts.tienda_variables"
TBL_TD = "tacobueno.discounts.tienda_dia"
V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
V_DOW = [f"p_dow_{i}" for i in range(1, 8)]
V_PROF = V_BASE + V_DOW + ["p_almuerzo", "p_tarde", "p_cena", "p_noche",
          "p_salon", "p_para_llevar", "p_desconocido", "p_digital_propio",
          "tickets_por_dia", "venta_neta_por_dia", "ticket_mediano_tienda",
          "cv_ventas", "p_sin_ecuacion", "p_pedido_grande"]
PERIODOS = ["P1_estable", "P3"]
OUTLIER = "7584"
COLORS = ["#e41a1c", "#377eb8", "#4daf4a", "#984ea3", "#ff7f00"]
LABELS_P1 = {0: "Breakfast", 1: "Typical", 2: "Promo lovers", 3: "Deep disc."}
LABELS_P3 = {0: "G0", 1: "G1", 2: "G2", 3: "G3", 4: "G4"}

# ── 1. Load tienda_variables and reproduce clusters ──
COLS_TV = ["store_id", "periodo_prov"] + V_PROF + ["tickets", "tickets_promo"]
pdf_all = spark.sql(f"""
    SELECT {', '.join(COLS_TV)}
    FROM {TBL_TV}
    WHERE en_universo
""").toPandas()

for c in pdf_all.columns:
    if c not in ("store_id", "periodo_prov"):
        pdf_all[c] = pdf_all[c].astype(float)

# P1_estable: KMeans k=4
sub_p1 = pdf_all[pdf_all["periodo_prov"] == "P1_estable"].reset_index(drop=True)
X_p1 = pd.DataFrame(RobustScaler().fit_transform(sub_p1[V_BASE]),
                     columns=V_BASE, index=sub_p1["store_id"])
km_p1 = KMeans(n_clusters=4, n_init=20, random_state=42).fit(X_p1.values)
sub_p1["grupo"] = km_p1.labels_

# P3: KMeans k=5 without store 7584
sub_p3_all = pdf_all[pdf_all["periodo_prov"] == "P3"].reset_index(drop=True)
sub_p3 = sub_p3_all[sub_p3_all["store_id"] != OUTLIER].reset_index(drop=True)
X_p3 = pd.DataFrame(RobustScaler().fit_transform(sub_p3[V_BASE]),
                     columns=V_BASE, index=sub_p3["store_id"])
km_p3 = KMeans(n_clusters=5, n_init=20, random_state=42).fit(X_p3.values)
sub_p3["grupo"] = km_p3.labels_

print(f"P1_estable: {len(sub_p1)} stores → {sub_p1.groupby('grupo').size().to_dict()}")
print(f"P3 (sin {OUTLIER}): {len(sub_p3)} stores → {sub_p3.groupby('grupo').size().to_dict()}")

# ── 2. Build tienda-semana from tienda_dia ──
pdf_td = spark.sql(f"""
    SELECT store_id, periodo_prov, fecha, tickets, tickets_promo,
           venta_neta
    FROM {TBL_TD}
    WHERE periodo_prov IN ('P1_estable', 'P3')
      AND NOT is_partial_day
      AND NOT is_low_coverage_store
""").toPandas()

pdf_td["fecha"] = pd.to_datetime(pdf_td["fecha"])
pdf_td["venta_neta"] = pdf_td["venta_neta"].astype(float)
pdf_td["tickets"] = pdf_td["tickets"].astype(int)
pdf_td["tickets_promo"] = pdf_td["tickets_promo"].astype(int)
pdf_td["semana"] = pdf_td["fecha"].dt.to_period("W-MON").dt.start_time
pdf_td["mes"] = pdf_td["fecha"].dt.month

# Aggregate to store-week (only complete 7-day weeks)
tw = (pdf_td.groupby(["store_id", "periodo_prov", "semana", "mes"])
     .agg(tickets=("tickets", "sum"),
          tickets_promo=("tickets_promo", "sum"),
          venta_neta=("venta_neta", "sum"),
          dias=("fecha", "count"))
     .reset_index())
tw = tw[tw["dias"] == 7].copy()
tw["pct_promo"] = tw["tickets_promo"] / tw["tickets"]
tw["log_tickets"] = np.log(tw["tickets"])
tw["log_venta"] = np.log(tw["venta_neta"])
tw["tendencia"] = tw.groupby("store_id")["semana"].rank().astype(int)
tw["semana_idx"] = tw.groupby("periodo_prov")["semana"].rank(method="dense").astype(int)

# Join cluster assignments
asig_p1 = sub_p1[["store_id", "grupo"]]
asig_p3 = sub_p3[["store_id", "grupo"]]
tw_p1 = tw[tw["periodo_prov"] == "P1_estable"].merge(asig_p1, on="store_id")
tw_p3 = tw[tw["periodo_prov"] == "P3"].merge(asig_p3, on="store_id")
tw_all = pd.concat([tw_p1, tw_p3], ignore_index=True)

print(f"Tienda-semana: P1={len(tw_p1)}, P3={len(tw_p3)}")

# COMMAND ----------

# DBTITLE 1,Fig 1: Cluster composition and profiles
# ── Fig 1: Cluster composition, profiles, and promo behavior ──
GRUPOS_P1 = sorted(sub_p1["grupo"].unique())

fig, axes = plt.subplots(1, 3, figsize=(18, 5))

# Panel A: Cluster sizes — % stores vs % tickets
comp = sub_p1.groupby("grupo").agg(n=("store_id", "size"),
                                     tickets=("tickets", "sum")).reset_index()
comp["pct_tiendas"] = 100 * comp["n"] / comp["n"].sum()
comp["pct_tickets"] = 100 * comp["tickets"] / comp["tickets"].sum()
x = np.arange(len(comp))
axes[0].bar(x - 0.2, comp["pct_tiendas"], 0.4, label="% stores", color="steelblue")
axes[0].bar(x + 0.2, comp["pct_tickets"], 0.4, label="% tickets", color="coral")
axes[0].set_xticks(x)
axes[0].set_xticklabels([f"G{g}\n{LABELS_P1[g]}" for g in comp["grupo"]], fontsize=8)
axes[0].set_ylabel("Percentage")
axes[0].set_title("Cluster composition (P1_estable)")
axes[0].legend()

# Panel B: Z-score heatmap of V_BASE
med_grupo = sub_p1.groupby("grupo")[V_PROF].median()
z_perfil = (med_grupo - sub_p1[V_PROF].median()) / sub_p1[V_PROF].std(ddof=1)
z_base = z_perfil.loc[GRUPOS_P1, V_BASE]
im = axes[1].imshow(z_base.values, cmap="RdBu_r", aspect="auto", vmin=-2, vmax=2)
axes[1].set_xticks(range(len(V_BASE)))
axes[1].set_xticklabels(V_BASE, rotation=45, ha="right", fontsize=8)
axes[1].set_yticks(range(len(GRUPOS_P1)))
axes[1].set_yticklabels([f"G{g} {LABELS_P1[g]}" for g in GRUPOS_P1], fontsize=8)
for i in range(len(GRUPOS_P1)):
    for j in range(len(V_BASE)):
        axes[1].text(j, i, f"{z_base.values[i, j]:.2f}", ha="center", va="center", fontsize=9)
axes[1].set_title("Cluster profiles (z-scores, P1_estable)")
plt.colorbar(im, ax=axes[1], shrink=0.8)

# Panel C: Promo behavior scatter
for g in GRUPOS_P1:
    mask = sub_p1["grupo"] == g
    axes[2].scatter(sub_p1.loc[mask, "pct_promo"] * 100,
                    sub_p1.loc[mask, "desc_por_ticket_promo"],
                    label=f"G{g} {LABELS_P1[g]}", c=COLORS[g], alpha=0.6, s=40)
    centroid = sub_p1.loc[mask, ["pct_promo", "desc_por_ticket_promo"]].median()
    axes[2].scatter(centroid["pct_promo"] * 100, centroid["desc_por_ticket_promo"],
                    marker="X", c=COLORS[g], s=200, edgecolors="black", linewidth=1.5)
axes[2].set_xlabel("Promo participation (%)")
axes[2].set_ylabel("Discount depth per promo ticket ($)")
axes[2].set_title("Promo behavior by cluster (P1_estable)")
axes[2].legend(fontsize=8)

fig.tight_layout()
display(fig)

print("\n=== Cluster medians (V_base) ===")
med_display = sub_p1.groupby("grupo")[V_BASE + ["tickets_por_dia", "venta_neta_por_dia"]].median()
med_display.index = [f"G{g} {LABELS_P1[g]}" for g in med_display.index]
display(med_display.round(3))

# COMMAND ----------

# DBTITLE 1,Fig 2: Elasticity by cluster
# ── Elasticity: OLS per store (log(tickets) and log(venta) ~ pct_promo + trend + month FE) ──
MIN_SEMANAS = 12

def ols_por_tienda(tw_periodo, objetivo):
    slopes = []
    for sid in tw_periodo["store_id"].unique():
        d = tw_periodo[tw_periodo["store_id"] == sid].sort_values("semana")
        if len(d) < MIN_SEMANAS or d["pct_promo"].std() < 1e-8:
            continue
        try:
            modelo = smf.ols(f"{objetivo} ~ pct_promo + tendencia + C(mes)", data=d).fit()
            slopes.append({"store_id": sid, "grupo": d["grupo"].iloc[0],
                          "pendiente": modelo.params["pct_promo"],
                          "se": modelo.bse["pct_promo"],
                          "p_valor": modelo.pvalues["pct_promo"]})
        except Exception:
            continue
    return pd.DataFrame(slopes)

pend_p1_t = ols_por_tienda(tw_p1, "log_tickets")
pend_p1_v = ols_por_tienda(tw_p1, "log_venta")
pend_p3_t = ols_por_tienda(tw_p3, "log_tickets")
pend_p3_v = ols_por_tienda(tw_p3, "log_venta")

def resumen_cluster(df_pend, labels):
    filas = []
    rng = np.random.default_rng(42)
    for g in sorted(df_pend["grupo"].unique()):
        d = df_pend[df_pend["grupo"] == g]
        med = d["pendiente"].median()
        boots = [np.median(rng.choice(d["pendiente"].values, size=len(d), replace=True))
                 for _ in range(1000)]
        filas.append({"grupo": g, "label": labels.get(g, f"G{g}"),
                      "n": len(d), "mediana": round(med, 4),
                      "ic_lo": round(np.percentile(boots, 2.5), 4),
                      "ic_hi": round(np.percentile(boots, 97.5), 4),
                      "pct_pos": round((d["pendiente"] > 0).mean(), 3)})
    return pd.DataFrame(filas)

res_p1_t = resumen_cluster(pend_p1_t, LABELS_P1)
res_p1_v = resumen_cluster(pend_p1_v, LABELS_P1)
res_p3_t = resumen_cluster(pend_p3_t, LABELS_P3)
res_p3_v = resumen_cluster(pend_p3_v, LABELS_P3)

# Kruskal-Wallis between groups
hw_p1_t = kruskal(*[pend_p1_t[pend_p1_t["grupo"]==g]["pendiente"].values for g in GRUPOS_P1])
hw_p1_v = kruskal(*[pend_p1_v[pend_p1_v["grupo"]==g]["pendiente"].values for g in GRUPOS_P1])

print(f"P1 tickets: Kruskal-Wallis H={hw_p1_t.statistic:.2f}, p={hw_p1_t.pvalue:.3f}")
print(f"P1 revenue: Kruskal-Wallis H={hw_p1_v.statistic:.2f}, p={hw_p1_v.pvalue:.3f}")
print(f"Overall median slopes: P1 tickets=+{pend_p1_t['pendiente'].median():.4f}, revenue={pend_p1_v['pendiente'].median():.4f}")
print(f"Overall median slopes: P3 tickets=+{pend_p3_t['pendiente'].median():.4f}, revenue={pend_p3_v['pendiente'].median():.4f}")

# ── Fig 2: Elasticity by cluster (tickets vs revenue) ──
fig, axes = plt.subplots(2, 2, figsize=(14, 10))
for ax, (res, titulo) in zip(axes.flatten(),
                              [(res_p1_t, "P1_estable — Ticket response"),
                               (res_p1_v, "P1_estable — Revenue response"),
                               (res_p3_t, "P3 — Ticket response"),
                               (res_p3_v, "P3 — Revenue response")]):
    x = np.arange(len(res))
    colors_bar = ["#2ca02c" if v > 0 else "#d62728" for v in res["mediana"]]
    ax.bar(x, res["mediana"], color=colors_bar, alpha=0.7, edgecolor="black")
    ax.errorbar(x, res["mediana"],
                yerr=[res["mediana"] - res["ic_lo"], res["ic_hi"] - res["mediana"]],
                fmt="none", capsize=5, color="black", linewidth=1.5)
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.set_xticks(x)
    ax.set_xticklabels([f"G{g}\n{lab}" for g, lab in zip(res["grupo"], res["label"])], fontsize=8)
    ax.set_ylabel("Median slope (pct_promo → log)")
    ax.set_title(titulo)
    for i, row in res.iterrows():
        ax.text(i, row["mediana"] + (0.05 if row["mediana"] > 0 else -0.08),
                f"{row['pct_pos']:.0%} >0", ha="center", fontsize=8)
fig.suptitle("Promotion elasticity by cluster: tickets vs revenue", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

print("\n=== P1_estable / Tickets ===")
display(res_p1_t)
print("\n=== P1_estable / Revenue ===")
display(res_p1_v)

# COMMAND ----------

# DBTITLE 1,Fig 3: Seasonality time series
# ── Fig 3: Seasonality — weekly time series and promo-traffic confounding ──

week_avg = (tw_all.groupby(["periodo_prov", "semana"])
           .agg(avg_tickets=("tickets", "mean"),
                avg_venta=("venta_neta", "mean"),
                avg_pct_promo=("pct_promo", "mean"))
           .reset_index())

fig, axes = plt.subplots(2, 3, figsize=(18, 8))

for f, periodo in enumerate(PERIODOS):
    wa = week_avg[week_avg["periodo_prov"] == periodo].sort_values("semana")

    # Panel A: Tickets vs promo intensity (dual axis)
    ax = axes[f][0]
    ax2 = ax.twinx()
    ax.plot(wa["semana"], wa["avg_tickets"], "b-o", markersize=3, label="Avg tickets/week")
    ax2.plot(wa["semana"], wa["avg_pct_promo"] * 100, "r-s", markersize=3, label="Avg pct_promo %")
    ax.set_ylabel("Avg tickets per store-week", color="blue")
    ax2.set_ylabel("Avg promo participation (%)", color="red")
    ax.set_title(f"{periodo} — Weekly tickets vs promo intensity")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
    ax.tick_params(axis="x", rotation=45)

    # Panel B: Revenue vs promo intensity (dual axis)
    ax = axes[f][1]
    ax2 = ax.twinx()
    ax.plot(wa["semana"], wa["avg_venta"], "g-o", markersize=3, label="Avg revenue/week")
    ax2.plot(wa["semana"], wa["avg_pct_promo"] * 100, "r-s", markersize=3, label="Avg pct_promo %")
    ax.set_ylabel("Avg revenue per store-week ($)", color="green")
    ax2.set_ylabel("Avg promo participation (%)", color="red")
    ax.set_title(f"{periodo} — Weekly revenue vs promo intensity")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
    ax.tick_params(axis="x", rotation=45)

    # Panel C: Scatter — weekly avg pct_promo vs weekly avg tickets
    ax = axes[f][2]
    ax.scatter(wa["avg_pct_promo"] * 100, wa["avg_tickets"], c="steelblue", s=40)
    z = np.polyfit(wa["avg_pct_promo"] * 100, wa["avg_tickets"], 1)
    x_line = np.linspace(wa["avg_pct_promo"].min() * 100, wa["avg_pct_promo"].max() * 100, 100)
    ax.plot(x_line, np.polyval(z, x_line), "r--", linewidth=2)
    r_t = np.corrcoef(wa["avg_pct_promo"], wa["avg_tickets"])[0, 1]
    r_v = np.corrcoef(wa["avg_pct_promo"], wa["avg_venta"])[0, 1]
    ax.set_xlabel("Weekly avg promo participation (%)")
    ax.set_ylabel("Weekly avg tickets per store")
    ax.set_title(f"{periodo} — Promo vs traffic (ρ_t={r_t:.3f}, ρ_v={r_v:.3f})")

fig.suptitle("Seasonality: do high-promo weeks coincide with high-traffic weeks?", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

print("\nIf ρ is strongly positive, promo weeks coincide with high-traffic weeks → confounding.")
print("The OLS coefficient picks up seasonality, not just the promo effect.")

# COMMAND ----------

# DBTITLE 1,Fig 4: Event control (seasonality)
# ── Fig 4: How much of the promo effect is seasonality? (event control) ──
# Pooled OLS with different control specifications, cluster-robust SE by store.

def pooled_model(tw_p, objetivo, espec):
    d = tw_p.copy()
    if espec == "FE store (no week)":
        formula = f"{objetivo} ~ pct_promo + C(store_id)"
    elif espec == "FE store + trend + month":
        formula = f"{objetivo} ~ pct_promo + tendencia + C(mes) + C(store_id)"
    elif espec == "FE store + week":
        formula = f"{objetivo} ~ pct_promo + C(semana_idx) + C(store_id)"
    modelo = smf.ols(formula, data=d).fit(cov_type="cluster",
                                            cov_kwds={"groups": d["store_id"]})
    ci = modelo.conf_int().loc["pct_promo"].tolist()
    return modelo.params["pct_promo"], modelo.bse["pct_promo"], ci[0], ci[1]

specs = ["FE store (no week)", "FE store + trend + month", "FE store + week"]
filas = []
for periodo in PERIODOS:
    tw_p = tw_p1 if periodo == "P1_estable" else tw_p3
    for obj in ["log_tickets", "log_venta"]:
        for esp in specs:
            slope, se, ci_lo, ci_hi = pooled_model(tw_p, obj, esp)
            filas.append({"periodo": periodo, "objetivo": obj,
                          "espec": esp, "slope": round(slope, 4),
                          "se": round(se, 4),
                          "ic_lo": round(ci_lo, 4), "ic_hi": round(ci_hi, 4)})

df_ctrl = pd.DataFrame(filas)

fig, axes = plt.subplots(1, 2, figsize=(14, 5))
for c, obj in enumerate(["log_tickets", "log_venta"]):
    ax = axes[c]
    d = df_ctrl[df_ctrl["objetivo"] == obj]
    for i, periodo in enumerate(PERIODOS):
        dp = d[d["periodo"] == periodo]
        x_pos = np.arange(len(specs)) + (i * 0.2 - 0.1)
        ax.errorbar(x_pos, dp["slope"],
                    yerr=[dp["slope"] - dp["ic_lo"], dp["ic_hi"] - dp["slope"]],
                    fmt="o", capsize=5, markersize=8, label=periodo,
                    color=["steelblue", "coral"][i])
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.set_xticks(np.arange(len(specs)))
    ax.set_xticklabels(specs, fontsize=8)
    ax.set_ylabel("Promo slope (cluster-robust 95% CI)")
    ax.set_title(f"{'Ticket' if 'tickets' in obj else 'Revenue'} response")
    ax.legend()
fig.suptitle("Seasonality control: how much of the promo effect disappears?", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

print("\n=== Coefficient comparison across specifications ===")
display(df_ctrl)

# Calculate % change from trend+month to week FE
for periodo in PERIODOS:
    for obj in ["log_tickets", "log_venta"]:
        d = df_ctrl[(df_ctrl["periodo"] == periodo) & (df_ctrl["objetivo"] == obj)]
        base = d[d["espec"] == "FE store + trend + month"]["slope"].values[0]
        week = d[d["espec"] == "FE store + week"]["slope"].values[0]
        pct = 100 * (week - base) / base if base != 0 else float("inf")
        print(f"{periodo} / {obj}: trend+month={base:.4f} → week FE={week:.4f} ({pct:+.1f}%)")

# COMMAND ----------

# DBTITLE 1,Fig 5: Cannibalization quadrant
# ── Fig 5: Cannibalization quadrant — ticket slope vs revenue slope by store ──
# Each store is a point; X = ticket slope, Y = revenue slope
# Quadrants tell the story: more volume + less revenue = CANNIBALIZATION

pend_p1 = pend_p1_t[["store_id", "grupo", "pendiente"]].merge(
    pend_p1_v[["store_id", "pendiente"]], on="store_id", suffixes=("_tickets", "_revenue"))
pend_p3 = pend_p3_t[["store_id", "grupo", "pendiente"]].merge(
    pend_p3_v[["store_id", "pendiente"]], on="store_id", suffixes=("_tickets", "_revenue"))

fig, axes = plt.subplots(1, 2, figsize=(16, 7))

for c, (pend_merged, labels, titulo) in enumerate([
    (pend_p1, LABELS_P1, "P1_estable"),
    (pend_p3, LABELS_P3, "P3 (without 7584)")]):
    ax = axes[c]
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.axvline(0, color="gray", linestyle="--", linewidth=0.8)

    # Quadrant labels
    ax.text(0.62, 0.95, "More volume\nMore revenue\n(win-win)", transform=ax.transAxes,
            fontsize=8, color="green", ha="center", va="top")
    ax.text(0.05, 0.95, "Less volume\nMore revenue", transform=ax.transAxes,
            fontsize=8, color="blue", ha="center", va="top")
    ax.text(0.62, 0.05, "More volume\nLess revenue\n(CANNIBALIZATION)", transform=ax.transAxes,
            fontsize=8, color="red", ha="center", va="bottom", fontweight="bold")
    ax.text(0.05, 0.05, "Less volume\nLess revenue\n(harm)", transform=ax.transAxes,
            fontsize=8, color="darkred", ha="center", va="bottom")

    for g in sorted(pend_merged["grupo"].unique()):
        mask = pend_merged["grupo"] == g
        ax.scatter(pend_merged.loc[mask, "pendiente_tickets"],
                   pend_merged.loc[mask, "pendiente_revenue"],
                   label=f"G{g} {labels.get(g, '')}", c=COLORS[g % len(COLORS)],
                   alpha=0.5, s=30)
        med_t = pend_merged.loc[mask, "pendiente_tickets"].median()
        med_r = pend_merged.loc[mask, "pendiente_revenue"].median()
        ax.scatter(med_t, med_r, marker="X", c=COLORS[g % len(COLORS)], s=200,
                   edgecolors="black", linewidth=1.5, zorder=5)
    ax.set_xlabel("Ticket slope (pct_promo → log tickets)")
    ax.set_ylabel("Revenue slope (pct_promo → log revenue)")
    ax.set_title(f"{titulo} — Cannibalization quadrant")
    ax.legend(fontsize=8, loc="lower left")

fig.suptitle("Cannibalization: does promo-driven volume come at the expense of revenue?", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

# Count stores in each quadrant
for nombre, pm in [("P1_estable", pend_p1), ("P3", pend_p3)]:
    cannibal = ((pm["pendiente_tickets"] > 0) & (pm["pendiente_revenue"] < 0)).sum()
    winwin = ((pm["pendiente_tickets"] > 0) & (pm["pendiente_revenue"] > 0)).sum()
    harm = ((pm["pendiente_tickets"] < 0) & (pm["pendiente_revenue"] < 0)).sum()
    total = len(pm)
    print(f"{nombre}: {cannibal}/{total} ({cannibal/total:.1%}) show cannibalization, "
          f"{winwin}/{total} ({winwin/total:.1%}) win-win, {harm}/{total} ({harm/total:.1%}) pure harm")

# COMMAND ----------

# DBTITLE 1,Fig 6: Net revenue effect
# ── Fig 6: Net revenue effect by cluster + discount depth vs revenue per ticket ──

fig, axes = plt.subplots(1, 2, figsize=(16, 6))

# Panel A: Volume gain vs revenue effect by cluster
filas_net = []
for g in sorted(pend_p1["grupo"].unique()):
    d = pend_p1[pend_p1["grupo"] == g]
    filas_net.append({"grupo": g, "label": LABELS_P1[g], "n": len(d),
                      "med_slope_t": d["pendiente_tickets"].median(),
                      "med_slope_r": d["pendiente_revenue"].median(),
                      "pct_rev_pos": (d["pendiente_revenue"] > 0).mean(),
                      "pct_tix_pos": (d["pendiente_tickets"] > 0).mean()})
df_net = pd.DataFrame(filas_net)

x = np.arange(len(df_net))
width = 0.35
axes[0].bar(x - width/2, df_net["med_slope_t"], width, label="Ticket slope", color="steelblue", alpha=0.7)
axes[0].bar(x + width/2, df_net["med_slope_r"], width, label="Revenue slope", color="coral", alpha=0.7)
axes[0].axhline(0, color="gray", linestyle="--", linewidth=0.8)
axes[0].set_xticks(x)
axes[0].set_xticklabels([f"G{g} {lab}" for g, lab in zip(df_net["grupo"], df_net["label"])], fontsize=8)
axes[0].set_ylabel("Median slope")
axes[0].set_title("Volume gain vs revenue effect (P1_estable)")
axes[0].legend()

# Panel B: Discount depth vs revenue per ticket (store level, colored by cluster)
sub_p1_plot = sub_p1.copy()
sub_p1_plot["rev_per_ticket"] = sub_p1_plot["venta_neta_por_dia"] / sub_p1_plot["tickets_por_dia"]
for g in GRUPOS_P1:
    mask = sub_p1_plot["grupo"] == g
    axes[1].scatter(sub_p1_plot.loc[mask, "desc_por_ticket_promo"],
                    sub_p1_plot.loc[mask, "rev_per_ticket"],
                    label=f"G{g} {LABELS_P1[g]}", c=COLORS[g], alpha=0.5, s=40)
axes[1].set_xlabel("Discount depth per promo ticket ($)")
axes[1].set_ylabel("Revenue per ticket ($)")
axes[1].set_title("Discount depth vs revenue per ticket (P1_estable)")
axes[1].legend(fontsize=8)

fig.tight_layout()
display(fig)

print("\n=== Net effect summary (P1_estable) ===")
display(df_net.round(3))
print(f"\nKey insight: Promotions drive ticket volume in all clusters,")
print(f"but revenue slopes are negative or near zero — suggesting cannibalization.")
print(f"Only {df_net['pct_rev_pos'].mean():.1%} of stores (average) have a positive revenue slope.")

# COMMAND ----------

# DBTITLE 1,Fig 7: P1 vs P3 + Store 7584
# ── Fig 7: P1 vs P3 comparison + Store 7584 outlier ──

fig, axes = plt.subplots(1, 3, figsize=(18, 5))

# Panel A: Universe medians P1 vs P3
univ = pdf_all.groupby("periodo_prov")[V_BASE + ["tickets_por_dia", "venta_neta_por_dia"]].median()
metrics = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "tickets_por_dia", "venta_neta_por_dia"]
labels_m = ["Promo %", "Disc $/tk", "Disc ratio", "Tickets/day", "Revenue/day"]

x = np.arange(len(metrics))
axes[0].bar(x - 0.2, univ.loc["P1_estable", metrics].values, 0.4, label="P1_estable", color="steelblue")
axes[0].bar(x + 0.2, univ.loc["P3", metrics].values, 0.4, label="P3", color="coral")
axes[0].set_xticks(x)
axes[0].set_xticklabels(labels_m, rotation=30, ha="right", fontsize=8)
axes[0].set_title("Universe medians: P1 vs P3")
axes[0].legend()

# Panel B: Store 7584 percentile within universe (P3)
s7584 = pdf_all[(pdf_all["store_id"] == OUTLIER) & (pdf_all["periodo_prov"] == "P3")]
if len(s7584) > 0:
    s7584 = s7584.iloc[0]
    univ_p3 = pdf_all[pdf_all["periodo_prov"] == "P3"]
    pct_vars = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "tickets_por_dia", "venta_neta_por_dia"]
    pct_labels = ["Promo %", "Disc $", "Disc ratio", "Tickets/day", "Revenue/day"]
    percentiles_7584 = [(univ_p3[v] < s7584[v]).mean() for v in pct_vars]
    x = np.arange(len(pct_vars))
    axes[1].bar(x, [p * 100 for p in percentiles_7584], color="red", alpha=0.7)
    axes[1].axhline(50, color="gray", linestyle="--", linewidth=0.8, label="Median")
    axes[1].axhline(95, color="black", linestyle=":", linewidth=0.8, label="95th pct")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(pct_labels, rotation=30, ha="right", fontsize=8)
    axes[1].set_ylabel("Percentile within universe")
    axes[1].set_title(f"Store {OUTLIER} vs universe (P3)")
    axes[1].legend(fontsize=8)
else:
    axes[1].text(0.5, 0.5, f"Store {OUTLIER} not in P3", transform=axes[1].transAxes, ha="center")

# Panel C: Overall elasticity P1 vs P3
periodos_elast = [("P1_estable", pend_p1_t["pendiente"].median(), pend_p1_v["pendiente"].median()),
                  ("P3", pend_p3_t["pendiente"].median(), pend_p3_v["pendiente"].median())]
x = np.arange(2)
axes[2].bar(x - 0.2, [p[1] for p in periodos_elast], 0.4, label="Ticket slope", color="steelblue", alpha=0.7)
axes[2].bar(x + 0.2, [p[2] for p in periodos_elast], 0.4, label="Revenue slope", color="coral", alpha=0.7)
axes[2].axhline(0, color="gray", linestyle="--", linewidth=0.8)
axes[2].set_xticks(x)
axes[2].set_xticklabels([p[0] for p in periodos_elast])
axes[2].set_title("Overall promo elasticity: P1 vs P3")
axes[2].legend()

fig.suptitle("Period comparison and outlier analysis", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

print("\n=== Overall median slopes ===")
print(f"P1_estable: tickets = +{pend_p1_t['pendiente'].median():.4f}, revenue = {pend_p1_v['pendiente'].median():.4f}")
print(f"P3:         tickets = +{pend_p3_t['pendiente'].median():.4f}, revenue = +{pend_p3_v['pendiente'].median():.4f}")
print("\nP1: promotions drive traffic but ERODE revenue")
print("P3: promotions drive both traffic AND revenue (volume compensates)")

# COMMAND ----------

# DBTITLE 1,Key Findings
# MAGIC %md
# MAGIC ## Key Findings (from this notebook's execution)
# MAGIC
# MAGIC ### 1. Four distinct store types exist (P1_estable)
# MAGIC * **G0 Breakfast (14 stores)**: breakfast-heavy, weekday-oriented, minimal promo reliance
# MAGIC * **G1 Typical (50 stores)**: the standard Taco Bueno, not extreme on anything, half of all tickets
# MAGIC * **G2 Promo lovers (22 stores)**: frequent but shallow promotions (11.8% promo participation)
# MAGIC * **G3 Deep discounters (23 stores)**: deep but infrequent discounts ($5.76/ticket), lowest volume
# MAGIC
# MAGIC ### 2. Promotions drive volume but cannibalize revenue
# MAGIC * In P1, the median ticket slope is positive (+0.092) but revenue slope is negative (−0.407)
# MAGIC * Only ~30% of stores show a positive revenue response to promotions in P1
# MAGIC * Deep discounters (G3) have the strongest ticket response (+0.435) but still negative revenue (−0.342)
# MAGIC * In P3, promotions drive both tickets (+0.485) and revenue (+0.035) — volume compensates
# MAGIC * **Cannibalization quadrant**: 26.9% of P1 stores and 23.9% of P3 stores show more volume + less revenue
# MAGIC * **Pure harm** (less volume + less revenue): 45.4% of P1 stores, 25.7% of P3 stores
# MAGIC
# MAGIC ### 3. Seasonality confounds the promo effect (especially P3 revenue)
# MAGIC * P1 tickets: trend+month=0.067 → week FE=0.063 (−4.7% — P1 ticket effect is mostly robust)
# MAGIC * P1 revenue: trend+month=−0.301 → week FE=−0.243 (−19.2% — some seasonality, but still significantly negative)
# MAGIC * P3 tickets: trend+month=0.433 → week FE=0.319 (−26.4% — a quarter is seasonal confounding)
# MAGIC * **P3 revenue: trend+month=0.125 → week FE=0.021 (−83.1% — almost entirely seasonal!)
# MAGIC * Revenue is significantly negative in P1 even after seasonality controls (95% CI excludes 0)
# MAGIC
# MAGIC ### 4. Store 7584 is a unique case
# MAGIC * 99th percentile in discount depth and discount-to-revenue ratio
# MAGIC * Below-median traffic despite aggressive promotions
# MAGIC * Switched channel between periods (drive-thru in P3 vs para-llevar in P1)
# MAGIC
# MAGIC ### 5. Clusters don't predict promo sensitivity
# MAGIC * Despite very different promo behavior, all clusters respond similarly to promotions
# MAGIC * Kruskal-Wallis: tickets p=0.181, revenue p=0.517 — no significant difference in elasticity
# MAGIC * The clustering tells you HOW stores use promotions, not how much RETURN they get

# COMMAND ----------

# DBTITLE 1,Table 1: Dose-response (promo % → traffic & revenue)
# ── Table 1: What happens when promotions increase? (P1 and P3) ──
# For each store, compare their "high promo" weeks vs "low promo" weeks (median split).
# Then show the average difference by cluster — no regression, just simple comparison.

def compute_lift(tw_p, labels):
    filas = []
    for sid in tw_p["store_id"].unique():
        d = tw_p[tw_p["store_id"] == sid].sort_values("pct_promo")
        if len(d) < 4:
            continue
        cut = len(d) // 2
        low, high = d.iloc[:cut], d.iloc[cut:]
        filas.append({
            "store_id": sid, "grupo": d["grupo"].iloc[0],
            "promo_low": low["pct_promo"].mean() * 100,
            "promo_high": high["pct_promo"].mean() * 100,
            "tickets_low": low["tickets"].mean(),
            "tickets_high": high["tickets"].mean(),
            "revenue_low": low["venta_neta"].mean(),
            "revenue_high": high["venta_neta"].mean(),
            "rpt_low": low["venta_neta"].sum() / low["tickets"].sum(),
            "rpt_high": high["venta_neta"].sum() / high["tickets"].sum(),
        })
    df = pd.DataFrame(filas)
    s = df.groupby("grupo").agg(
        n_stores=("store_id", "size"),
        promo_low=("promo_low", "median"), promo_high=("promo_high", "median"),
        tickets_low=("tickets_low", "median"), tickets_high=("tickets_high", "median"),
        revenue_low=("revenue_low", "median"), revenue_high=("revenue_high", "median"),
        rpt_low=("rpt_low", "median"), rpt_high=("rpt_high", "median"),
    ).reset_index()
    s["label"] = s["grupo"].map(labels)
    s["ticket_lift_pct"] = ((s["tickets_high"] - s["tickets_low"]) / s["tickets_low"] * 100).round(1)
    s["revenue_change_pct"] = ((s["revenue_high"] - s["revenue_low"]) / s["revenue_low"] * 100).round(1)
    s["rpt_change_pct"] = ((s["rpt_high"] - s["rpt_low"]) / s["rpt_low"] * 100).round(1)
    return s

lift_p1 = compute_lift(tw_p1, LABELS_P1)
lift_p3 = compute_lift(tw_p3, LABELS_P3)

def show_lift_table(lift_df, titulo):
    tbl = lift_df[["label", "n_stores", "promo_low", "promo_high",
                  "tickets_low", "tickets_high", "ticket_lift_pct",
                  "revenue_low", "revenue_high", "revenue_change_pct",
                  "rpt_low", "rpt_high", "rpt_change_pct"]].copy()
    tbl.columns = ["Cluster", "Stores",
                   "Promo %\n(low weeks)", "Promo %\n(high weeks)",
                   "Tickets/wk\n(low)", "Tickets/wk\n(high)", "Traffic\nlift %",
                   "Revenue/wk\n(low)", "Revenue/wk\n(high)", "Revenue\nchange %",
                   "Rev/ticket\n(low)", "Rev/ticket\n(high)", "Rev/ticket\nchange %"]
    print("=" * 80)
    print(f"{titulo}: HIGH promo weeks vs LOW promo weeks (median per store, then median across stores)")
    print("=" * 80)
    display(tbl)

# ── Tables for both periods ──
show_lift_table(lift_p1, "P1_estable")
show_lift_table(lift_p3, "P3 (without 7584)")

# ── Bar charts: lift by cluster for both periods ──
fig, axes = plt.subplots(2, 1, figsize=(10, 9))

for row, (lift_df, labels, titulo) in enumerate([
    (lift_p1, LABELS_P1, "P1_stable"),
    (lift_p3, LABELS_P3, "P3")]):
    ax = axes[row]
    x = np.arange(len(lift_df))
    w = 0.25
    ax.bar(x - w, lift_df["ticket_lift_pct"], w, label="Traffic lift %", color="steelblue")
    ax.bar(x, lift_df["revenue_change_pct"], w, label="Revenue change %", color="coral")
    ax.bar(x + w, lift_df["rpt_change_pct"], w, label="Revenue/ticket change %", color="gold")
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.set_xticks(x)
    ax.set_xticklabels([f"G{g} {lab}" for g, lab in zip(lift_df["grupo"], lift_df["label"])])
    ax.set_ylabel("Change when promos increase (%)")
    ax.set_title(titulo)
    ax.legend()

fig.suptitle("What changes when promo participation goes up?", fontsize=13, y=1.01)
fig.tight_layout()
display(fig)

print("\n📊 Reading the charts: blue bars above 0 = more traffic. Red bars below 0 = less revenue.")
print("Gold bars below 0 = each ticket brings in less money → CANNIBALIZATION.")
print("Top chart = P1_estable (stable period). Bottom chart = P3 (deep-discount period).")

# COMMAND ----------

# DBTITLE 1,Combined scatterplot: Promo % vs Revenue lift by cluster (P1 vs P3)
# Combined scatterplot: Promo % vs Revenue lift by cluster (P1 & P3)

import numpy as np
import matplotlib.pyplot as plt

# Combine summary cluster points for P1 and P3
p1_points = lift_p1.copy()
p1_points['Period'] = 'P1_estable'
p3_points = lift_p3.copy()
p3_points['Period'] = 'P3'
combined = pd.concat([p1_points, p3_points], ignore_index=True)

COLORS = ["#e41a1c", "#377eb8", "#4daf4a", "#984ea3", "#ff7f00"]
period_markers = {'P1_estable': 'o', 'P3': 's'}

fig, ax = plt.subplots(figsize=(8, 6))

for i, row in combined.iterrows():
    color = COLORS[int(row['grupo']) % len(COLORS)]
    marker = period_markers[row['Period']]
    lab = (f"P1: G{row['grupo']} {LABELS_P1.get(row['grupo'], '')}" if row['Period']=="P1_estable" else
            f"P3: G{row['grupo']} {LABELS_P3.get(row['grupo'], '')}")
    # Only annotate, don't duplicate legend
    ax.scatter(row['promo_high'], row['revenue_change_pct'],
               s=200, marker=marker, c=color, edgecolors="black", lw=1.5,
               zorder=5)
    ax.annotate(f"G{row['grupo']}", (row['promo_high'], row['revenue_change_pct']),
                fontsize=9, xytext=(8,8), textcoords='offset points')

legend_elems = [plt.Line2D([0],[0], marker='o', color='w', label='P1 clusters', 
                    markerfacecolor='gray', markeredgecolor='black', markersize=11),
                plt.Line2D([0],[0], marker='s', color='w', label='P3 clusters',
                    markerfacecolor='gray', markeredgecolor='black', markersize=11)]
ax.legend(handles=legend_elems, loc='lower right', fontsize=10, frameon=True)

ax.set_xlabel("Promo % (high weeks)")
ax.set_ylabel("Revenue change (%)")
ax.axhline(0, color='gray', linestyle='--', linewidth=0.8)
ax.axvline(0, color='gray', linestyle='--', linewidth=0.8)
ax.set_title("Promo % vs Revenue lift by cluster: P1 vs P3")
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Restore variables for Table 1 and scatterplot
# Restore required data for Table 1 and downstream scatterplots
import numpy as np
import pandas as pd
from sklearn.preprocessing import RobustScaler
from sklearn.cluster import KMeans

# Period, clustering, and labels
V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
PERIODOS = ["P1_estable", "P3"]
OUTLIER = "7584"
LABELS_P1 = {0: "Breakfast", 1: "Typical", 2: "Promo lovers", 3: "Deep disc."}
LABELS_P3 = {0: "G0", 1: "G1", 2: "G2", 3: "G3", 4: "G4"}

# Load main variables table (as done in notebook setup)
TBL_TV = "tacobueno.discounts.tienda_variables"
TBL_TD = "tacobueno.discounts.tienda_dia"
COLS_TV = ["store_id", "periodo_prov"] + V_BASE + [
    "p_dow_1", "p_dow_2", "p_dow_3", "p_dow_4", "p_dow_5", "p_dow_6", "p_dow_7",
    "p_almuerzo", "p_tarde", "p_cena", "p_noche", "p_salon", "p_para_llevar", "p_desconocido",
    "p_digital_propio", "tickets_por_dia", "venta_neta_por_dia", "ticket_mediano_tienda",
    "cv_ventas", "p_sin_ecuacion", "p_pedido_grande", "tickets", "tickets_promo"
]
pdf_all = spark.sql(f'SELECT {", ".join(COLS_TV)} FROM {TBL_TV} WHERE en_universo').toPandas()
for c in pdf_all.columns:
    if c not in ("store_id", "periodo_prov"):
        pdf_all[c] = pdf_all[c].astype(float)
# P1 clusters
sub_p1 = pdf_all[pdf_all["periodo_prov"] == "P1_estable"].reset_index(drop=True)
X_p1 = pd.DataFrame(RobustScaler().fit_transform(sub_p1[V_BASE]), columns=V_BASE, index=sub_p1["store_id"])
km_p1 = KMeans(n_clusters=4, n_init=20, random_state=42).fit(X_p1.values)
sub_p1["grupo"] = km_p1.labels_
# P3 clusters
sub_p3_all = pdf_all[pdf_all["periodo_prov"] == "P3"].reset_index(drop=True)
sub_p3 = sub_p3_all[sub_p3_all["store_id"] != OUTLIER].reset_index(drop=True)
X_p3 = pd.DataFrame(RobustScaler().fit_transform(sub_p3[V_BASE]), columns=V_BASE, index=sub_p3["store_id"])
km_p3 = KMeans(n_clusters=5, n_init=20, random_state=42).fit(X_p3.values)
sub_p3["grupo"] = km_p3.labels_
# Load tienda-semana
pdf_td = spark.sql(f'SELECT store_id, periodo_prov, fecha, tickets, tickets_promo, venta_neta FROM {TBL_TD} WHERE periodo_prov IN ("P1_estable", "P3") AND NOT is_partial_day AND NOT is_low_coverage_store').toPandas()
pdf_td["fecha"] = pd.to_datetime(pdf_td["fecha"])
pdf_td["venta_neta"] = pdf_td["venta_neta"].astype(float)
pdf_td["tickets"] = pdf_td["tickets"].astype(int)
pdf_td["tickets_promo"] = pdf_td["tickets_promo"].astype(int)
pdf_td["semana"] = pdf_td["fecha"].dt.to_period("W-MON").dt.start_time
pdf_td["mes"] = pdf_td["fecha"].dt.month
tw = (pdf_td.groupby(["store_id", "periodo_prov", "semana", "mes"]) .agg(tickets=("tickets", "sum"), tickets_promo=("tickets_promo", "sum"), venta_neta=("venta_neta", "sum"), dias=("fecha", "count")).reset_index())
tw = tw[tw["dias"] == 7].copy()
tw["pct_promo"] = tw["tickets_promo"] / tw["tickets"]
tw["log_tickets"] = np.log(tw["tickets"])
tw["log_venta"] = np.log(tw["venta_neta"])
tw["tendencia"] = tw.groupby("store_id")["semana"].rank().astype(int)
tw["semana_idx"] = tw.groupby("periodo_prov")["semana"].rank(method="dense").astype(int)
# Join cluster assignments
tw_p1 = tw[tw["periodo_prov"] == "P1_estable"].merge(sub_p1[["store_id", "grupo"]], on="store_id")
tw_p3 = tw[tw["periodo_prov"] == "P3"].merge(sub_p3[["store_id", "grupo"]], on="store_id")
print("tw_p1, tw_p3, LABELS_P1, and LABELS_P3 now restored!")


# COMMAND ----------

# DBTITLE 1,Scatter: Promo % vs Revenue/Traffic lift by response group
# Scatterplot: Promo % vs Revenue/Sales Lift segmented by promo-response (P1 & P3)

import numpy as np
import matplotlib.pyplot as plt

# Recompute lift_p1 and lift_p3 as in Table 1, if not in memory:
def compute_lift(tw_p, labels):
    filas = []
    for sid in tw_p["store_id"].unique():
        d = tw_p[tw_p["store_id"] == sid].sort_values("pct_promo")
        if len(d) < 4:
            continue
        cut = len(d) // 2
        low, high = d.iloc[:cut], d.iloc[cut:]
        filas.append({
            "store_id": sid, "grupo": d["grupo"].iloc[0],
            "promo_low": low["pct_promo"].mean() * 100,
            "promo_high": high["pct_promo"].mean() * 100,
            "tickets_low": low["tickets"].mean(),
            "tickets_high": high["tickets"].mean(),
            "revenue_low": low["venta_neta"].mean(),
            "revenue_high": high["venta_neta"].mean(),
            "rpt_low": low["venta_neta"].sum() / low["tickets"].sum(),
            "rpt_high": high["venta_neta"].sum() / high["tickets"].sum(),
        })
    df = pd.DataFrame(filas)
    s = df.groupby("grupo").agg(
        n_stores=("store_id", "size"),
        promo_low=("promo_low", "median"), promo_high=("promo_high", "median"),
        tickets_low=("tickets_low", "median"), tickets_high=("tickets_high", "median"),
        revenue_low=("revenue_low", "median"), revenue_high=("revenue_high", "median"),
        rpt_low=("rpt_low", "median"), rpt_high=("rpt_high", "median"),
    ).reset_index()
    s["ticket_lift_pct"] = ((s["tickets_high"] - s["tickets_low"]) / s["tickets_low"] * 100).round(1)
    s["revenue_change_pct"] = ((s["revenue_high"] - s["revenue_low"]) / s["revenue_low"] * 100).round(1)
    s["rpt_change_pct"] = ((s["rpt_high"] - s["rpt_low"]) / s["rpt_low"] * 100).round(1)
    return s

lift_p1 = compute_lift(tw_p1, LABELS_P1)
lift_p3 = compute_lift(tw_p3, LABELS_P3)

def label_response(row):
    if row['revenue_change_pct'] > 2:
        return 'Positive revenue lift'
    elif row['revenue_change_pct'] < -2:
        return 'Negative revenue lift'
    else:
        return 'Neutral revenue lift'

for period, lift_df, title in [
    ('P1_estable', lift_p1, 'P1_estable'),
    ('P3', lift_p3, 'P3 (without 7584)')
]:
    lift_df['response_group'] = lift_df.apply(label_response, axis=1)
    plt.figure(figsize=(7, 5))
    scatter = plt.scatter(
        lift_df['promo_high'],
        lift_df['revenue_change_pct'],
        c=lift_df['ticket_lift_pct'],
        cmap='coolwarm',
        s=120,
        edgecolor='black',
        alpha=0.7
    )
    for _, row in lift_df.iterrows():
        plt.annotate(row['response_group'],
                     (row['promo_high'], row['revenue_change_pct']),
                     fontsize=7, xytext=(5, 5), textcoords='offset points')
    plt.xlabel('Promo % (high weeks)')
    plt.ylabel('Revenue change (%)')
    plt.title(f'{title}: Promo % vs Revenue lift (dot color = Traffic lift %)')
    cbar = plt.colorbar(scatter)
    cbar.set_label('Traffic lift (%)')
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.show()

print("\nThis visualization segments stores by promo-response group: Positive, Negative, Neutral.\nDot color = ticket (traffic) lift, X = promo participation in high weeks, Y = revenue lift.")
print("Interpretation: helps identify if stores with highest promo % are also those with highest revenue or traffic lift, and show heterogeneity across promo-response groups.")


# COMMAND ----------

# DBTITLE 1,Scatter: Promo % vs Revenue/Traffic lift by response group
# Scatterplot: Promo % vs Revenue/Sales Lift segmented by promo-response (P1 & P3)

import numpy as np
import matplotlib.pyplot as plt

# First, group by promo response — positive, negative, neutral

def label_response(row):
    if row['revenue_change_pct'] > 2:
        return 'Positive revenue lift'
    elif row['revenue_change_pct'] < -2:
        return 'Negative revenue lift'
    else:
        return 'Neutral revenue lift'

for period, lift_df, title in [
    ('P1_estable', lift_p1, 'P1_estable'),
    ('P3', lift_p3, 'P3 (without 7584)')
]:
    lift_df['response_group'] = lift_df.apply(label_response, axis=1)
    plt.figure(figsize=(7, 5))
    scatter = plt.scatter(
        lift_df['promo_high'],
        lift_df['revenue_change_pct'],
        c=lift_df['ticket_lift_pct'],
        cmap='coolwarm',
        s=120,
        edgecolor='black',
        alpha=0.7
    )
    for _, row in lift_df.iterrows():
        plt.annotate(row['response_group'],
                     (row['promo_high'], row['revenue_change_pct']),
                     fontsize=7, xytext=(5, 5), textcoords='offset points')
    plt.xlabel('Promo % (high weeks)')
    plt.ylabel('Revenue change (%)')
    plt.title(f'{title}: Promo % vs Revenue lift (dot color = Traffic lift %)')
    cbar = plt.colorbar(scatter)
    cbar.set_label('Traffic lift (%)')
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.show()

print("\nThis visualization segments stores by promo-response group: Positive, Negative, Neutral.\nDot color = ticket (traffic) lift, X = promo participation in high weeks, Y = revenue lift.")
print("Interpretation: helps identify if stores with highest promo % are also those with highest revenue or traffic lift, and show heterogeneity across promo-response groups.")


# COMMAND ----------

# DBTITLE 1,Table 2: Monthly seasonality patterns
# ── Table 2: Monthly patterns — when do promos happen and is it seasonal? ──
# Simple month-by-month breakdown showing promo %, tickets, and revenue.

month_names = {1:"Jan", 2:"Feb", 3:"Mar", 4:"Apr", 5:"May", 6:"Jun",
               7:"Jul", 8:"Aug", 9:"Sep", 10:"Oct", 11:"Nov", 12:"Dec"}

for periodo, tw_p in [("P1_estable", tw_p1), ("P3", tw_p3)]:
    ms = (tw_p.groupby("mes")
         .agg(avg_promo_pct=("pct_promo", "mean"),
              avg_tickets=("tickets", "mean"),
              avg_revenue=("venta_neta", "mean"),
              n_weeks=("tickets", "count"))
         .reset_index())
    ms["avg_promo_pct"] = (ms["avg_promo_pct"] * 100).round(1)
    ms["avg_tickets"] = ms["avg_tickets"].round(0)
    ms["avg_revenue"] = ms["avg_revenue"].round(0)
    ms["month_name"] = ms["mes"].map(month_names)
    
    print(f"\n{'=' * 70}")
    print(f"{periodo}: Monthly averages (across all stores)")
    print(f"{'=' * 70}")
    display(ms[["month_name", "n_weeks", "avg_promo_pct", "avg_tickets", "avg_revenue"]]
            .rename(columns={"month_name": "Month", "n_weeks": "Store-weeks",
                             "avg_promo_pct": "Avg promo %", "avg_tickets": "Avg tickets/wk",
                             "avg_revenue": "Avg revenue/wk ($)"}))
    
    # Simple correlation: do high-promo months also have high traffic?
    r = np.corrcoef(ms["avg_promo_pct"], ms["avg_tickets"])[0, 1]
    print(f"\nCorrelation between promo % and ticket volume by month: ρ = {r:.2f}")
    if r > 0.5:
        print("→ Strong positive: promos happen in high-traffic months → SEASONALITY CONFOUNDING.")
    elif r > 0.2:
        print("→ Weak positive: some overlap, but promos also happen independently.")
    else:
        print("→ No clear pattern: promos and traffic are not driven by the same months.")

# COMMAND ----------

# DBTITLE 1,Table 3: Bottom-line verdict
# ── Table 3: The bottom line — cannibalization verdict by cluster ──
# Plain English summary: does the store type win or lose from promotions?

def verdict_table(lift_df, labels, periodo):
    rows = []
    for _, r in lift_df.iterrows():
        t = r["ticket_lift_pct"]
        rev = r["revenue_change_pct"]
        rpt = r["rpt_change_pct"]
        
        if t > 3 and rev < -2:
            v = "🔴 CANNIBALIZATION: more traffic, but less revenue"
        elif t > 3 and rev > 2:
            v = "🟢 WIN-WIN: more traffic AND more revenue"
        elif t <= 3 and rev < -2:
            v = "⚫ HARM: promos don't bring traffic, but cost revenue"
        else:
            v = "🟡 NEUTRAL: little real effect"
        
        rows.append({
            "Store type": f"G{int(r['grupo'])} {labels.get(r['grupo'], '')}",
            "# Stores": int(r["n_stores"]),
            "Traffic when promos ↑": f"+{t}%" if t > 0 else f"{t}%",
            "Revenue when promos ↑": f"{rev:+.1f}%",
            "Revenue per ticket": f"{rpt:+.1f}%",
            "Verdict": v,
        })
    return pd.DataFrame(rows)

print("=" * 90)
print("P1_estable — THE BOTTOM LINE: Does each store type benefit from promotions?")
print("=" * 90)
display(verdict_table(lift_p1, LABELS_P1, "P1_estable"))

print("\n")
print("=" * 90)
print("P3 — THE BOTTOM LINE: Does each store type benefit from promotions?")
print("=" * 90)
display(verdict_table(lift_p3, LABELS_P3, "P3"))

# ── Simple visual: traffic lift vs revenue change (one dot per cluster) ──
fig, axes = plt.subplots(1, 2, figsize=(14, 6))
for ax, (lift, labels, titulo) in zip(axes,
        [(lift_p1, LABELS_P1, "P1_estable"), (lift_p3, LABELS_P3, "P3")]):
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.axvline(0, color="gray", linestyle="--", linewidth=0.8)
    # Quadrant shading
    ax.axvspan(0, 100, ymin=0, ymax=0.5, alpha=0.08, color="red")  # cannibalization
    ax.axvspan(0, 100, ymin=0.5, ymax=1, alpha=0.08, color="green")  # win-win
    ax.text(0.70, 0.05, "CANNIBALIZATION\n(more traffic, less revenue)",
           transform=ax.transAxes, fontsize=7, color="red", ha="center")
    ax.text(0.70, 0.95, "WIN-WIN\n(more traffic, more revenue)",
           transform=ax.transAxes, fontsize=7, color="green", ha="center", va="top")
    
    for _, r in lift.iterrows():
        g = int(r["grupo"])
        ax.scatter(r["ticket_lift_pct"], r["revenue_change_pct"],
                   s=200, c=COLORS[g % len(COLORS)], edgecolors="black", linewidth=1.5, zorder=5)
        ax.annotate(f"G{g} {labels.get(g, '')}",
                    (r["ticket_lift_pct"], r["revenue_change_pct"]),
                    fontsize=8, fontweight="bold",
                    xytext=(8, 8), textcoords="offset points")
    ax.set_xlabel("Traffic lift when promos increase (%)")
    ax.set_ylabel("Revenue change when promos increase (%)")
    ax.set_title(titulo)
fig.suptitle("The bottom line: do promotions pay off for each store type?", fontsize=14, y=1.01)
fig.tight_layout()
display(fig)

print("\n💡 Key takeaway for decision-makers:")
print("• In P1: promotions bring traffic to ALL store types, but revenue DROPS.")
print("  Each discounted ticket brings in less money, and the extra volume doesn't compensate.")
print("• In P3: promotions work better — most store types gain both traffic and revenue.")
print("• The clustering identifies HOW stores use promos, but all types respond similarly.")
print("• The real question isn't 'which stores to promote' — it's 'when and how deeply to promote.'")

# COMMAND ----------

