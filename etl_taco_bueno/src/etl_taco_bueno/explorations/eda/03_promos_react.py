# Databricks notebook source
# DBTITLE 1,Instalar statsmodels
# MAGIC %pip install statsmodels

# COMMAND ----------

# MAGIC %md
# MAGIC #Reacciones diferentes a promociones
# MAGIC Identificar quiénes reaccionan distinto a las promociones, en dos dimensiones: tiendas (con un cluster) y canales de venta (pop). Ambos usan la misma métrica de reacción: la diferencia de ticket o de volumen entre tickets con y sin promoción.
# MAGIC
# MAGIC Metricas de reacción:
# MAGIC
# MAGIC - Promedio del ticket
# MAGIC - Cantidad de ventas
# MAGIC - Flujo de tienda
# MAGIC - Porcentaje de promociones entre tiendas

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare data

# COMMAND ----------

# DBTITLE 1,Config y CTE base
# ─────────────────────────────────────────────────────────────
# Configuración: tablas y CTE base sobre tickets_base
#  - excluir:          flag_inconsistente = 1 OR (flag_total_cero = 1 AND sin_ecuacion)
#  - periodo_prov:     P1_lanzamiento / P1_estable / P2 / P3
#  - franja:          sin_hora, desayuno, almuerzo, tarde, cena, noche
#  - formato_nuevo:   len_check_number >= 14
#  - sin_ec_residual: sin_ecuacion AND NOT excluir
# ─────────────────────────────────────────────────────────────
tbl_base = "tacobueno.discounts.tickets_base"
tbl_td   = "tacobueno.discounts.tienda_dia"
tbl_tdc  = "tacobueno.discounts.tienda_dia_canal"
tbl_tv   = "tacobueno.discounts.tienda_variables"

base_cte = f"""
WITH base0 AS (
    SELECT
        *,
        (flag_inconsistente = 1 OR (flag_total_cero = 1 AND sin_ecuacion)) AS excluir,
        CASE
            WHEN fecha < DATE '2025-04-01'                                 THEN 'P1_lanzamiento'
            WHEN fecha BETWEEN DATE '2025-04-01' AND DATE '2025-10-31'    THEN 'P1_estable'
            WHEN fecha BETWEEN DATE '2025-11-01' AND DATE '2026-01-31'    THEN 'P2'
            WHEN fecha >= DATE '2026-02-01'                               THEN 'P3'
        END AS periodo_prov,
        CASE
            WHEN hora = 0                 THEN 'sin_hora'
            WHEN hora BETWEEN 5 AND 10    THEN 'desayuno'
            WHEN hora BETWEEN 11 AND 13   THEN 'almuerzo'
            WHEN hora BETWEEN 14 AND 16   THEN 'tarde'
            WHEN hora BETWEEN 17 AND 20   THEN 'cena'
            ELSE 'noche'                  -- 21 a 23 y 1 a 4
        END AS franja,
        (len_check_number >= 14) AS formato_nuevo
    FROM {tbl_base}
),
base AS (
    SELECT
        *,
        (sin_ecuacion AND NOT excluir) AS sin_ec_residual
    FROM base0
)
"""

print("=== Sanity check CTE base: tickets totales y excluidos ===")
df0 = spark.sql(f"""
    {base_cte}
    SELECT COUNT(*)                                  AS tickets_totales,
           SUM(CASE WHEN excluir THEN 1 ELSE 0 END)   AS excluidos,
           ROUND(100.0 * SUM(CASE WHEN excluir THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_excluidos
    FROM base
""")
display(df0)

# COMMAND ----------

# DBTITLE 1,PARTE 1: tienda_dia
# ─────────────────────────────────────────────────────────────
# PARTE 1. tienda_dia: una fila por store_id + fecha
# Solo los tickets con excluir = false cuentan en las métricas.
# ─────────────────────────────────────────────────────────────
print(f"=== PARTE 1. Creando {tbl_td} (una fila por store_id y fecha) ===")
spark.sql(f"""
    CREATE OR REPLACE TABLE {tbl_td}
    USING DELTA AS
    {base_cte},
    agg AS (
        SELECT
            store_id,
            fecha,
            anio_mes,
            periodo_prov,
            MAX(dow_spark)                  AS dow_spark,
            BOOL_OR(is_partial_day)         AS is_partial_day,
            BOOL_OR(is_low_coverage_store)  AS is_low_coverage_store,
            -- conteos
            SUM(CASE WHEN NOT excluir THEN 1 ELSE 0 END)                     AS tickets,
            SUM(CASE WHEN excluir THEN 1 ELSE 0 END)                          AS tickets_excluidos,
            SUM(CASE WHEN NOT excluir AND tiene_promo THEN 1 ELSE 0 END)     AS tickets_promo,
            SUM(CASE WHEN NOT excluir AND promo_td THEN 1 ELSE 0 END)       AS tickets_promo_td,
            SUM(CASE WHEN NOT excluir AND promo_adj THEN 1 ELSE 0 END)      AS tickets_promo_adj,
            SUM(CASE WHEN sin_ec_residual THEN 1 ELSE 0 END)                AS t_sin_ecuacion,
            SUM(CASE WHEN NOT excluir AND formato_nuevo THEN 1 ELSE 0 END)  AS t_formato_nuevo,
            -- montos
            COALESCE(SUM(CASE WHEN NOT excluir THEN sub_prod END), 0)          AS ventas_lista,
            COALESCE(SUM(CASE WHEN NOT excluir THEN venta_neta_prod END), 0) AS venta_neta,
            COALESCE(SUM(CASE WHEN NOT excluir THEN n_items END), 0)          AS n_items,
            COALESCE(SUM(CASE WHEN NOT excluir THEN monto_desc_total END), 0) AS monto_desc_total,
            percentile_approx(CASE WHEN NOT excluir THEN venta_neta_prod END, 0.5) AS ticket_mediano,
            -- tickets por canal_grupo
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'drive_thru'          THEN 1 ELSE 0 END) AS t_drive_thru,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'para_llevar'        THEN 1 ELSE 0 END) AS t_para_llevar,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'salon'               THEN 1 ELSE 0 END) AS t_salon,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'digital_propio'      THEN 1 ELSE 0 END) AS t_digital_propio,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'delivery_terceros'   THEN 1 ELSE 0 END) AS t_delivery_terceros,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'desconocido'         THEN 1 ELSE 0 END) AS t_desconocido,
            SUM(CASE WHEN NOT excluir AND canal_grupo = 'otro'                THEN 1 ELSE 0 END) AS t_otro,
            -- tickets por franja
            SUM(CASE WHEN NOT excluir AND franja = 'desayuno'  THEN 1 ELSE 0 END) AS t_desayuno,
            SUM(CASE WHEN NOT excluir AND franja = 'almuerzo'  THEN 1 ELSE 0 END) AS t_almuerzo,
            SUM(CASE WHEN NOT excluir AND franja = 'tarde'     THEN 1 ELSE 0 END) AS t_tarde,
            SUM(CASE WHEN NOT excluir AND franja = 'cena'      THEN 1 ELSE 0 END) AS t_cena,
            SUM(CASE WHEN NOT excluir AND franja = 'noche'     THEN 1 ELSE 0 END) AS t_noche,
            SUM(CASE WHEN NOT excluir AND franja = 'sin_hora'  THEN 1 ELSE 0 END) AS t_sin_hora,
            -- pedidos grandes y total cero (dentro de los no excluidos)
            SUM(CASE WHEN NOT excluir AND max_qty >= 10        THEN 1 ELSE 0 END) AS t_pedido_grande,
            SUM(CASE WHEN NOT excluir AND flag_total_cero = 1  THEN 1 ELSE 0 END) AS t_total_cero
        FROM base
        GROUP BY store_id, fecha, anio_mes, periodo_prov
    )
    SELECT
        store_id, fecha, anio_mes, periodo_prov,
        dow_spark, is_partial_day, is_low_coverage_store,
        tickets, tickets_excluidos,
        tickets_promo, tickets_promo_td, tickets_promo_adj,
        CASE WHEN tickets > 0 THEN ROUND(tickets_promo / tickets, 4) END       AS pct_promo,
        CASE WHEN tickets > 0 THEN ROUND(t_formato_nuevo / tickets, 4) END    AS pct_formato_nuevo,
        t_sin_ecuacion, t_formato_nuevo,
        ventas_lista, venta_neta, n_items, monto_desc_total, ticket_mediano,
        t_drive_thru, t_para_llevar, t_salon, t_digital_propio, t_delivery_terceros, t_desconocido, t_otro,
        t_desayuno, t_almuerzo, t_tarde, t_cena, t_noche, t_sin_hora,
        t_pedido_grande, t_total_cero
    FROM agg
""")

print("=== PARTE 1. Filas creadas ===")
display(spark.sql(f"SELECT COUNT(*) AS filas, COUNT(DISTINCT store_id) AS tiendas FROM {tbl_td}"))

# COMMAND ----------

# DBTITLE 1,PARTE 2: tienda_dia_canal
# ─────────────────────────────────────────────────────────────
# PARTE 2. tienda_dia_canal: una fila por store_id + fecha + canal_grupo
# Misma regla de excluir: solo tickets con excluir = false.
# ─────────────────────────────────────────────────────────────
print(f"=== PARTE 2. Creando {tbl_tdc} (una fila por store_id, fecha y canal_grupo) ===")
spark.sql(f"""
    CREATE OR REPLACE TABLE {tbl_tdc}
    USING DELTA AS
    {base_cte},
    agg AS (
        SELECT
            store_id,
            fecha,
            canal_grupo,
            anio_mes,
            periodo_prov,
            MAX(dow_spark)                 AS dow_spark,
            SUM(CASE WHEN NOT excluir THEN 1 ELSE 0 END)                     AS tickets,
            SUM(CASE WHEN NOT excluir AND tiene_promo THEN 1 ELSE 0 END)     AS tickets_promo,
            SUM(CASE WHEN sin_ec_residual THEN 1 ELSE 0 END)                 AS t_sin_ecuacion,
            COALESCE(SUM(CASE WHEN NOT excluir THEN sub_prod END), 0)          AS ventas_lista,
            COALESCE(SUM(CASE WHEN NOT excluir THEN venta_neta_prod END), 0) AS venta_neta,
            COALESCE(SUM(CASE WHEN NOT excluir THEN n_items END), 0)          AS n_items,
            COALESCE(SUM(CASE WHEN NOT excluir THEN monto_desc_total END), 0) AS monto_desc_total,
            percentile_approx(CASE WHEN NOT excluir THEN venta_neta_prod END, 0.5) AS ticket_mediano
        FROM base
        GROUP BY store_id, fecha, canal_grupo, anio_mes, periodo_prov
    )
    SELECT * FROM agg
""")

print("=== PARTE 2. Filas creadas ===")
display(spark.sql(f"SELECT COUNT(*) AS filas, COUNT(DISTINCT store_id) AS tiendas FROM {tbl_tdc}"))

# COMMAND ----------

# DBTITLE 1,V1: reconciliación
# ─────────────────────────────────────────────────────────────
# V1. Reconciliación por anio_mes:
#  - SUM(tickets) + SUM(tickets_excluidos) de tienda_dia vs conteo de tickets_base
#  - SUM(tickets) de tienda_dia vs SUM(tickets) de tienda_dia_canal
#  Las diferencias deben ser 0.
# ─────────────────────────────────────────────────────────────
print("=== V1. Reconciliación: tickets_base vs tienda_dia vs tienda_dia_canal ===")
df_v1 = spark.sql(f"""
    WITH tb AS (
        SELECT anio_mes, COUNT(*) AS tickets_base
        FROM {tbl_base}
        GROUP BY anio_mes
    ),
    td AS (
        SELECT anio_mes,
               SUM(tickets)           AS tickets_td,
               SUM(tickets_excluidos) AS excluidos_td
        FROM {tbl_td}
        GROUP BY anio_mes
    ),
    tdc AS (
        SELECT anio_mes, SUM(tickets) AS tickets_tdc
        FROM {tbl_tdc}
        GROUP BY anio_mes
    )
    SELECT
        tb.anio_mes,
        tb.tickets_base,
        td.tickets_td + td.excluidos_td  AS td_total,
        tb.tickets_base - (td.tickets_td + td.excluidos_td) AS dif_vs_base,
        td.tickets_td,
        tdc.tickets_tdc,
        td.tickets_td - tdc.tickets_tdc  AS dif_vs_canal
    FROM tb
    LEFT JOIN td  ON tb.anio_mes = td.anio_mes
    LEFT JOIN tdc ON tb.anio_mes = tdc.anio_mes
    ORDER BY tb.anio_mes
""")
display(df_v1)

# COMMAND ----------

# DBTITLE 1,V2: excluidos por mes
# ─────────────────────────────────────────────────────────────
# V2. Tickets excluidos por anio_mes: total, porcentaje sobre el total,
# y desglose por causa (flag_inconsistente vs total cero con sin_ecuacion).
# ─────────────────────────────────────────────────────────────
print("=== V2. Excluidos por anio_mes: total, pct y causas ===")
df_v2 = spark.sql(f"""
    {base_cte}
    SELECT
        anio_mes,
        COUNT(*)                                                                AS tickets_totales,
        SUM(CASE WHEN excluir THEN 1 ELSE 0 END)                               AS excluidos,
        ROUND(100.0 * SUM(CASE WHEN excluir THEN 1 ELSE 0 END) / COUNT(*), 3)  AS pct_excluidos,
        SUM(CASE WHEN flag_inconsistente = 1 THEN 1 ELSE 0 END)                AS por_inconsistente,
        SUM(CASE WHEN flag_total_cero = 1 AND sin_ecuacion THEN 1 ELSE 0 END)  AS por_total_cero_ec,
        SUM(CASE WHEN flag_inconsistente = 1 AND flag_total_cero = 1 AND sin_ecuacion THEN 1 ELSE 0 END) AS ambos
    FROM base
    GROUP BY anio_mes
    ORDER BY anio_mes
""")
display(df_v2)

# COMMAND ----------

# DBTITLE 1,V3: cobertura por periodo
# ─────────────────────────────────────────────────────────────
# V3. Por periodo_prov: filas, tiendas distintas, días calendario del periodo
# y percentiles 0, 5, 10, 25, 50, 75 y 100 de días con datos por tienda.
# ─────────────────────────────────────────────────────────────
print("=== V3. Cobertura por periodo_prov ===")
df_v3 = spark.sql(f"""
    WITH ps AS (
        SELECT periodo_prov, store_id, COUNT(*) AS dias_con_datos
        FROM {tbl_td}
        GROUP BY periodo_prov, store_id
    ),
    cal AS (
        SELECT periodo_prov,
               COUNT(*)                             AS filas,
               COUNT(DISTINCT store_id)             AS tiendas,
               DATEDIFF(MAX(fecha), MIN(fecha)) + 1 AS dias_calendario
        FROM {tbl_td}
        GROUP BY periodo_prov
    )
    SELECT
        cal.periodo_prov, cal.filas, cal.tiendas, cal.dias_calendario,
        percentile_approx(ps.dias_con_datos, 0.00, 1000) AS p0,
        percentile_approx(ps.dias_con_datos, 0.05, 1000) AS p5,
        percentile_approx(ps.dias_con_datos, 0.10, 1000) AS p10,
        percentile_approx(ps.dias_con_datos, 0.25, 1000) AS p25,
        percentile_approx(ps.dias_con_datos, 0.50, 1000) AS p50,
        percentile_approx(ps.dias_con_datos, 0.75, 1000) AS p75,
        percentile_approx(ps.dias_con_datos, 1.00, 1000) AS p100
    FROM cal
    JOIN ps ON cal.periodo_prov = ps.periodo_prov
    GROUP BY cal.periodo_prov, cal.filas, cal.tiendas, cal.dias_calendario
    ORDER BY CASE cal.periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_v3)

# COMMAND ----------

# DBTITLE 1,V4: promo por tienda
# ─────────────────────────────────────────────────────────────
# V4. Por periodo_prov: percentiles 0, 5, 10, 25, 50, 75 y 100 de
# tickets_promo totales por tienda, y de pct_promo por tienda
# (tickets_promo totales / tickets totales de la tienda en el periodo).
# ─────────────────────────────────────────────────────────────
print("=== V4. Promo por tienda y periodo_prov ===")
df_v4 = spark.sql(f"""
    WITH sp AS (
        SELECT periodo_prov, store_id,
               SUM(tickets_promo) AS tickets_promo_tot,
               SUM(tickets)       AS tickets_tot
        FROM {tbl_td}
        GROUP BY periodo_prov, store_id
    ),
    spr AS (
        SELECT *,
               CASE WHEN tickets_tot > 0 THEN tickets_promo_tot / tickets_tot END AS pct_promo
        FROM sp
    )
    SELECT
        periodo_prov,
        COUNT(*) AS tiendas,
        percentile_approx(tickets_promo_tot, 0.00, 1000) AS tp_p0,
        percentile_approx(tickets_promo_tot, 0.05, 1000) AS tp_p5,
        percentile_approx(tickets_promo_tot, 0.10, 1000) AS tp_p10,
        percentile_approx(tickets_promo_tot, 0.25, 1000) AS tp_p25,
        percentile_approx(tickets_promo_tot, 0.50, 1000) AS tp_p50,
        percentile_approx(tickets_promo_tot, 0.75, 1000) AS tp_p75,
        percentile_approx(tickets_promo_tot, 1.00, 1000) AS tp_p100,
        percentile_approx(pct_promo, 0.00, 1000) AS pct_p0,
        percentile_approx(pct_promo, 0.05, 1000) AS pct_p5,
        percentile_approx(pct_promo, 0.10, 1000) AS pct_p10,
        percentile_approx(pct_promo, 0.25, 1000) AS pct_p25,
        percentile_approx(pct_promo, 0.50, 1000) AS pct_p50,
        percentile_approx(pct_promo, 0.75, 1000) AS pct_p75,
        percentile_approx(pct_promo, 1.00, 1000) AS pct_p100
    FROM spr
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_v4)

# COMMAND ----------

# DBTITLE 1,V5: percentiles tienda-día
# ─────────────────────────────────────────────────────────────
# V5. Por periodo_prov: percentiles 1, 25, 50, 75 y 99 de tickets y de
# venta_neta por tienda-día, y % de tickets con franja = 'sin_hora'.
# ─────────────────────────────────────────────────────────────
print("=== V5. Percentiles de tickets y venta_neta por tienda-día ===")
df_v5 = spark.sql(f"""
    SELECT
        periodo_prov,
        percentile_approx(tickets,   0.01, 1000) AS t_p1,
        percentile_approx(tickets,   0.25, 1000) AS t_p25,
        percentile_approx(tickets,   0.50, 1000) AS t_p50,
        percentile_approx(tickets,   0.75, 1000) AS t_p75,
        percentile_approx(tickets,   0.99, 1000) AS t_p99,
        percentile_approx(venta_neta, 0.01, 1000) AS vn_p1,
        percentile_approx(venta_neta, 0.25, 1000) AS vn_p25,
        percentile_approx(venta_neta, 0.50, 1000) AS vn_p50,
        percentile_approx(venta_neta, 0.75, 1000) AS vn_p75,
        percentile_approx(venta_neta, 0.99, 1000) AS vn_p99,
        ROUND(100.0 * SUM(t_sin_hora) / SUM(tickets), 3) AS pct_sin_hora
    FROM {tbl_td}
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_v5)

# COMMAND ----------

# DBTITLE 1,V6: matriz de umbrales
# ─────────────────────────────────────────────────────────────
# V6. Por periodo_prov: tiendas que cumplen cada combinación de umbrales
#  - días con datos >= 30, 60, 90 (excluyendo is_partial_day e is_low_coverage_store)
#  - tickets_promo totales >= 50, 100, 300
# ─────────────────────────────────────────────────────────────
print("=== V6. Matriz de umbrales por periodo_prov ===")
df_v6 = spark.sql(f"""
    WITH sp AS (
        SELECT periodo_prov, store_id,
               COUNT(*)           AS dias_utiles,
               SUM(tickets_promo) AS tickets_promo_tot
        FROM {tbl_td}
        WHERE NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY periodo_prov, store_id
    )
    SELECT
        periodo_prov,
        SUM(CASE WHEN dias_utiles >= 30 AND tickets_promo_tot >= 50  THEN 1 ELSE 0 END) AS d30_tp50,
        SUM(CASE WHEN dias_utiles >= 30 AND tickets_promo_tot >= 100 THEN 1 ELSE 0 END) AS d30_tp100,
        SUM(CASE WHEN dias_utiles >= 30 AND tickets_promo_tot >= 300 THEN 1 ELSE 0 END) AS d30_tp300,
        SUM(CASE WHEN dias_utiles >= 60 AND tickets_promo_tot >= 50  THEN 1 ELSE 0 END) AS d60_tp50,
        SUM(CASE WHEN dias_utiles >= 60 AND tickets_promo_tot >= 100 THEN 1 ELSE 0 END) AS d60_tp100,
        SUM(CASE WHEN dias_utiles >= 60 AND tickets_promo_tot >= 300 THEN 1 ELSE 0 END) AS d60_tp300,
        SUM(CASE WHEN dias_utiles >= 90 AND tickets_promo_tot >= 50  THEN 1 ELSE 0 END) AS d90_tp50,
        SUM(CASE WHEN dias_utiles >= 90 AND tickets_promo_tot >= 100 THEN 1 ELSE 0 END) AS d90_tp100,
        SUM(CASE WHEN dias_utiles >= 90 AND tickets_promo_tot >= 300 THEN 1 ELSE 0 END) AS d90_tp300
    FROM sp
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_v6)

# COMMAND ----------

# DBTITLE 1,V7: tienda-días mixtos (resumen)
# ─────────────────────────────────────────────────────────────
# V7. Por periodo_prov: tienda-días con pct_formato_nuevo entre 0.05 y 0.95
# (días mixtos: conviven ambos formatos de check_number).
# ─────────────────────────────────────────────────────────────
print("=== V7a. Tienda-días mixtos por periodo_prov ===")
df_v7a = spark.sql(f"""
    SELECT
        periodo_prov,
        COUNT(*) AS tienda_dias_mixtos
    FROM {tbl_td}
    WHERE pct_formato_nuevo BETWEEN 0.05 AND 0.95
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_v7a)

# COMMAND ----------

# DBTITLE 1,V7: tiendas con >3 días mixtos
# ─────────────────────────────────────────────────────────────
# V7 (detalle). Tiendas con más de 3 tienda-días mixtos, con su primera
# y última fecha mixta.
# ─────────────────────────────────────────────────────────────
print("=== V7b. Tiendas con más de 3 tienda-días mixtos ===")
df_v7b = spark.sql(f"""
    SELECT
        periodo_prov,
        store_id,
        COUNT(*)  AS dias_mixtos,
        MIN(fecha) AS primera_fecha_mixta,
        MAX(fecha) AS ultima_fecha_mixta
    FROM {tbl_td}
    WHERE pct_formato_nuevo BETWEEN 0.05 AND 0.95
    GROUP BY periodo_prov, store_id
    HAVING COUNT(*) > 3
    ORDER BY periodo_prov, dias_mixtos DESC, store_id
""")
display(df_v7b)

# COMMAND ----------

# DBTITLE 1,Sección: universo de tiendas
# MAGIC %md
# MAGIC ## Selección del universo de tiendas
# MAGIC
# MAGIC Sobre `tienda_dia` y `tienda_dia_canal` (solo lectura): definir el universo válido por periodo (P1_estable y P3) con el umbral base de 90 días completos y 300 tickets promo, revisar sensibilidad del universo, dispersión de variables candidatas y viabilidad de la franja horaria.
# MAGIC
# MAGIC **Día con datos completos**: `is_partial_day = false AND is_low_coverage_store = false`.

# COMMAND ----------

# DBTITLE 1,U1: no cumplen umbral base
# ─────────────────────────────────────────────────────────────
# 1. Por tienda y periodo (P1_estable y P3), sobre días completos:
#    días completos, tickets, tickets_promo, pct_promo, fecha min/max
#    con datos y t_sin_ecuacion. Se listan las que NO cumplen
#    días >= 90 AND tickets_promo >= 300, con el valor que les falla.
# ─────────────────────────────────────────────────────────────
print("=== 1. Tiendas que NO cumplen 90 días / 300 tickets promo (P1_estable y P3) ===")
df_u1 = spark.sql(f"""
    WITH sp AS (
        SELECT
            store_id,
            periodo_prov,
            COUNT(*)            AS dias_completos,
            SUM(tickets)        AS tickets,
            SUM(tickets_promo)  AS tickets_promo,
            SUM(t_sin_ecuacion)  AS t_sin_ecuacion
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    fechas AS (
        -- fecha min/max con datos (cualquier fila, no solo días completos)
        SELECT store_id, periodo_prov, MIN(fecha) AS fecha_min, MAX(fecha) AS fecha_max
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
        GROUP BY store_id, periodo_prov
    )
    SELECT
        sp.store_id,
        sp.periodo_prov,
        sp.dias_completos,
        sp.tickets,
        sp.tickets_promo,
        ROUND(sp.tickets_promo / sp.tickets, 4)       AS pct_promo,
        sp.t_sin_ecuacion,
        ROUND(sp.t_sin_ecuacion / sp.tickets, 4)       AS pct_sin_ecuacion,
        f.fecha_min,
        f.fecha_max,
        CASE WHEN sp.dias_completos < 90 AND sp.tickets_promo < 300 THEN 'dias_y_tickets_promo'
             WHEN sp.dias_completos < 90                           THEN 'dias'
             ELSE 'tickets_promo' END                            AS falla
    FROM sp
    JOIN fechas f USING (store_id, periodo_prov)
    WHERE NOT (sp.dias_completos >= 90 AND sp.tickets_promo >= 300)
    ORDER BY sp.periodo_prov, sp.store_id
""")
display(df_u1)

# COMMAND ----------

# DBTITLE 1,U2: grupos de cumplimiento
# ─────────────────────────────────────────────────────────────
# 2. Tiendas presentes en ambos periodos (P1_estable y P3):
#    grupos según el umbral base (90 días / 300 promo):
#    cumplen en ambos, solo en P1_estable, solo en P3, en ninguno.
# ─────────────────────────────────────────────────────────────
print("=== 2. Grupos de cumplimiento del umbral base ===")
df_u2a = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)           AS dias_completos,
               SUM(tickets_promo) AS tickets_promo
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    flags AS (
        SELECT store_id,
               MAX(CASE WHEN periodo_prov = 'P1_estable' THEN dias_completos END) AS dias_p1,
               MAX(CASE WHEN periodo_prov = 'P1_estable' THEN tickets_promo   END) AS tp_p1,
               MAX(CASE WHEN periodo_prov = 'P3'        THEN dias_completos END) AS dias_p3,
               MAX(CASE WHEN periodo_prov = 'P3'        THEN tickets_promo   END) AS tp_p3
        FROM sp
        GROUP BY store_id
    ),
    f2 AS (
        SELECT *,
               COALESCE(dias_p1 >= 90 AND tp_p1 >= 300, false) AS cumple_p1,
               COALESCE(dias_p3 >= 90 AND tp_p3 >= 300, false) AS cumple_p3
        FROM flags
    )
    SELECT
        COUNT(*)                                                              AS tiendas_vistas,
        SUM(CASE WHEN dias_p1 IS NOT NULL AND dias_p3 IS NOT NULL THEN 1 ELSE 0 END) AS presentes_en_ambos,
        SUM(CASE WHEN cumple_p1 AND cumple_p3                   THEN 1 ELSE 0 END) AS cumplen_en_ambos,
        SUM(CASE WHEN cumple_p1 AND NOT cumple_p3               THEN 1 ELSE 0 END) AS solo_cumplen_P1_estable,
        SUM(CASE WHEN cumple_p3 AND NOT cumple_p1               THEN 1 ELSE 0 END) AS solo_cumplen_P3,
        SUM(CASE WHEN NOT cumple_p1 AND NOT cumple_p3           THEN 1 ELSE 0 END) AS no_cumplen_ninguno
    FROM f2
""")
display(df_u2a)

print("=== 2b. Detalle de tiendas fuera del grupo 'ambos' ===")
df_u2b = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)            AS dias_completos,
               SUM(tickets_promo) AS tickets_promo
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    f2 AS (
        SELECT store_id,
               MAX(CASE WHEN periodo_prov = 'P1_estable' THEN dias_completos END) AS dias_p1,
               MAX(CASE WHEN periodo_prov = 'P1_estable' THEN tickets_promo   END) AS tp_p1,
               MAX(CASE WHEN periodo_prov = 'P3'        THEN dias_completos END) AS dias_p3,
               MAX(CASE WHEN periodo_prov = 'P3'        THEN tickets_promo   END) AS tp_p3
        FROM sp
        GROUP BY store_id
    ),
    f3 AS (
        SELECT *,
               COALESCE(dias_p1 >= 90 AND tp_p1 >= 300, false) AS cumple_p1,
               COALESCE(dias_p3 >= 90 AND tp_p3 >= 300, false) AS cumple_p3
        FROM f2
    )
    SELECT
        store_id, dias_p1, tp_p1, dias_p3, tp_p3,
        CASE WHEN cumple_p1 AND cumple_p3     THEN 'ambos'
             WHEN cumple_p1                   THEN 'solo_P1_estable'
             WHEN cumple_p3                   THEN 'solo_P3'
             ELSE 'ninguno' END AS grupo
    FROM f3
    WHERE NOT (cumple_p1 AND cumple_p3)
    ORDER BY grupo, store_id
""")
display(df_u2b)

# COMMAND ----------

# DBTITLE 1,U3: historial mensual
# ─────────────────────────────────────────────────────────────
# 3. Para las tiendas que no cumplen el umbral base: por mes entre su
#    primera y última fecha, días con datos (y días completos), para ver
#    si abrieron tarde, cerraron o tienen huecos.
# ─────────────────────────────────────────────────────────────
print("=== 3. Historial mensual de las tiendas que no cumplen ===")
df_u3 = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)            AS dias_completos,
               SUM(tickets_promo) AS tickets_promo
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    fallan AS (
        SELECT store_id,
               ARRAY_JOIN(SORT_ARRAY(COLLECT_LIST(periodo_prov)), ' + ') AS periodos_falla
        FROM sp
        WHERE NOT (dias_completos >= 90 AND tickets_promo >= 300)
        GROUP BY store_id
    ),
    meses AS (
        SELECT DISTINCT anio_mes FROM {tbl_td}
    ),
    rango AS (
        SELECT store_id, MIN(anio_mes) AS mes_ini, MAX(anio_mes) AS mes_fin
        FROM {tbl_td}
        GROUP BY store_id
    ),
    grid AS (
        SELECT r.store_id, m.anio_mes
        FROM rango r
        JOIN meses m ON m.anio_mes BETWEEN r.mes_ini AND r.mes_fin
    ),
    hist AS (
        SELECT store_id, anio_mes,
               COUNT(*) AS dias_con_datos,
               SUM(CASE WHEN NOT is_partial_day AND NOT is_low_coverage_store THEN 1 ELSE 0 END) AS dias_completos
        FROM {tbl_td}
        GROUP BY store_id, anio_mes
    )
    SELECT
        g.store_id,
        f.periodos_falla,
        g.anio_mes,
        DATEDIFF(LAST_DAY(TO_DATE(CONCAT(g.anio_mes, '-01'))), TO_DATE(CONCAT(g.anio_mes, '-01'))) + 1 AS dias_del_mes,
        COALESCE(h.dias_con_datos, 0) AS dias_con_datos,
        COALESCE(h.dias_completos, 0) AS dias_completos,
        DATEDIFF(LAST_DAY(TO_DATE(CONCAT(g.anio_mes, '-01'))), TO_DATE(CONCAT(g.anio_mes, '-01'))) + 1 - COALESCE(h.dias_con_datos, 0) AS dias_sin_datos
    FROM grid g
    JOIN fallan f USING (store_id)
    LEFT JOIN hist h USING (store_id, anio_mes)
    ORDER BY g.store_id, g.anio_mes
""")
display(df_u3)

# COMMAND ----------

# DBTITLE 1,U4: sensibilidad de umbrales
# ─────────────────────────────────────────────────────────────
# 4. Sensibilidad del universo por periodo_prov:
#    laxo (60 días / 100 promo), base (90 / 300), estricto (120 / 500).
# ─────────────────────────────────────────────────────────────
print("=== 4. Sensibilidad del universo: laxo / base / estricto ===")
df_u4 = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)            AS dias_completos,
               SUM(tickets_promo) AS tickets_promo
        FROM {tbl_td}
        WHERE NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    )
    SELECT
        periodo_prov,
        SUM(CASE WHEN dias_completos >= 60  AND tickets_promo >= 100 THEN 1 ELSE 0 END) AS laxo_60d_100tp,
        SUM(CASE WHEN dias_completos >= 90  AND tickets_promo >= 300 THEN 1 ELSE 0 END) AS base_90d_300tp,
        SUM(CASE WHEN dias_completos >= 120 AND tickets_promo >= 500 THEN 1 ELSE 0 END) AS estricto_120d_500tp
    FROM sp
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_lanzamiento' THEN 1 WHEN 'P1_estable' THEN 2 WHEN 'P2' THEN 3 ELSE 4 END
""")
display(df_u4)

# COMMAND ----------

# DBTITLE 1,U5: dispersión de variables
# ─────────────────────────────────────────────────────────────
# 5. Dispersión de variables candidatas por tienda y periodo
#    (P1_estable y P3), solo tiendas que cumplen el umbral base:
#    percentiles 0, 5, 25, 50, 75, 95 y 100 de pct_promo, monto_desc_total
#    entre tickets_promo, proporciones de delivery/drive_thru/salon sobre
#    tickets, y proporción de tickets por dow_spark.
# ─────────────────────────────────────────────────────────────
print("=== 5a. Percentiles de variables candidatas (umbral base) ===")
df_u5 = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)                AS dias_completos,
               SUM(tickets)            AS tickets,
               SUM(tickets_promo)      AS tickets_promo,
               SUM(monto_desc_total)   AS monto_desc,
               SUM(t_delivery_terceros) AS t_delivery_terceros,
               SUM(t_drive_thru)        AS t_drive_thru,
               SUM(t_salon)             AS t_salon
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    m AS (
        SELECT *,
               tickets_promo / tickets            AS pct_promo,
               monto_desc / tickets_promo          AS desc_por_ticket_promo,
               t_delivery_terceros / tickets       AS prop_delivery_terceros,
               t_drive_thru / tickets              AS prop_drive_thru,
               t_salon / tickets                   AS prop_salon
        FROM sp
        WHERE dias_completos >= 90 AND tickets_promo >= 300
    ),
    vars AS (
        SELECT periodo_prov, 'pct_promo'                  AS variable, pct_promo              AS valor FROM m
        UNION ALL SELECT periodo_prov, 'desc_por_ticket_promo',      desc_por_ticket_promo     FROM m
        UNION ALL SELECT periodo_prov, 'prop_delivery_terceros',    prop_delivery_terceros    FROM m
        UNION ALL SELECT periodo_prov, 'prop_drive_thru',           prop_drive_thru            FROM m
        UNION ALL SELECT periodo_prov, 'prop_salon',                prop_salon                 FROM m
    )
    SELECT
        periodo_prov,
        variable,
        percentile_approx(valor, 0.00, 1000) AS p0,
        percentile_approx(valor, 0.05, 1000) AS p5,
        percentile_approx(valor, 0.25, 1000) AS p25,
        percentile_approx(valor, 0.50, 1000) AS p50,
        percentile_approx(valor, 0.75, 1000) AS p75,
        percentile_approx(valor, 0.95, 1000) AS p95,
        percentile_approx(valor, 1.00, 1000) AS p100
    FROM vars
    GROUP BY periodo_prov, variable
    ORDER BY periodo_prov, variable
""")
display(df_u5)

print("=== 5b. Proporción de tickets por dow_spark (umbral base) ===")
df_u5b = spark.sql(f"""
    WITH sp AS (
        SELECT store_id, periodo_prov,
               COUNT(*)            AS dias_completos,
               SUM(tickets_promo)  AS tickets_promo
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov
    ),
    cumplen AS (
        SELECT store_id, periodo_prov
        FROM sp
        WHERE dias_completos >= 90 AND tickets_promo >= 300
    ),
    dow AS (
        SELECT store_id, periodo_prov, dow_spark, SUM(tickets) AS t_dow
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY store_id, periodo_prov, dow_spark
    ),
    tot AS (
        SELECT store_id, periodo_prov, SUM(t_dow) AS tickets
        FROM dow
        GROUP BY store_id, periodo_prov
    )
    SELECT
        d.periodo_prov,
        d.dow_spark,
        percentile_approx(d.t_dow / t.tickets, 0.00, 1000) AS p0,
        percentile_approx(d.t_dow / t.tickets, 0.05, 1000) AS p5,
        percentile_approx(d.t_dow / t.tickets, 0.25, 1000) AS p25,
        percentile_approx(d.t_dow / t.tickets, 0.50, 1000) AS p50,
        percentile_approx(d.t_dow / t.tickets, 0.75, 1000) AS p75,
        percentile_approx(d.t_dow / t.tickets, 0.95, 1000) AS p95,
        percentile_approx(d.t_dow / t.tickets, 1.00, 1000) AS p100
    FROM dow d
    JOIN tot t USING (store_id, periodo_prov)
    JOIN cumplen c USING (store_id, periodo_prov)
    GROUP BY d.periodo_prov, d.dow_spark
    ORDER BY d.periodo_prov, d.dow_spark
""")
display(df_u5b)

print("=== 5c. Verificación: mix de canales por periodo (tienda_dia_canal) ===")
df_u5c = spark.sql(f"""
    SELECT periodo_prov, canal_grupo, SUM(tickets) AS tickets,
           ROUND(100.0 * SUM(tickets) / SUM(SUM(tickets)) OVER (PARTITION BY periodo_prov), 2) AS pct
    FROM {tbl_tdc}
    GROUP BY periodo_prov, canal_grupo
    ORDER BY periodo_prov, tickets DESC
""")
display(df_u5c)

# COMMAND ----------

# DBTITLE 1,U6: mes de cruce sin_hora
# ─────────────────────────────────────────────────────────────
# 6. Trayectoria mensual de pct_sin_hora (t_sin_hora entre tickets)
#    por periodo_prov, y mes en que pasa de ~2.5% a ~5%, para decidir
#    si la franja horaria puede usarse.
# ─────────────────────────────────────────────────────────────
print("=== 6a. pct_sin_hora por mes ===")
df_u6 = spark.sql(f"""
    SELECT
        anio_mes,
        CASE
            WHEN anio_mes BETWEEN '2025-01' AND '2025-03' THEN 'P1_lanzamiento'
            WHEN anio_mes BETWEEN '2025-04' AND '2025-10' THEN 'P1_estable'
            WHEN anio_mes BETWEEN '2025-11' AND '2026-01' THEN 'P2'
            ELSE 'P3'
        END AS periodo_prov,
        SUM(tickets)    AS tickets,
        SUM(t_sin_hora) AS t_sin_hora,
        ROUND(100.0 * SUM(t_sin_hora) / SUM(tickets), 3) AS pct_sin_hora
    FROM {tbl_td}
    GROUP BY anio_mes
    ORDER BY anio_mes
""")
display(df_u6)

print("=== 6b. Mes de cruce: último mes bajo 0.03% y primer mes sobre 0.05% ===")
# Nota: pct_sin_hora está en porcentaje (0.024 = 0.024%). El salto real es
# de ~0.024% (2025) a ~0.05% (2026), no de 2.5% a 5%.
df_u6b = spark.sql(f"""
    WITH m AS (
        SELECT anio_mes,
               100.0 * SUM(t_sin_hora) / SUM(tickets) AS pct_sin_hora_pct
        FROM {tbl_td}
        GROUP BY anio_mes
    )
    SELECT
        ROUND(MIN(pct_sin_hora_pct), 3) AS min_pct,
        ROUND(MAX(pct_sin_hora_pct), 3) AS max_pct,
        MAX(CASE WHEN pct_sin_hora_pct < 0.03  THEN anio_mes END) AS ultimo_mes_bajo_0_03pct,
        MIN(CASE WHEN pct_sin_hora_pct >= 0.05 THEN anio_mes END) AS primer_mes_sobre_0_05pct
    FROM m
""")
display(df_u6b)

# COMMAND ----------

# DBTITLE 1,Sección: tienda_variables
# MAGIC %md
# MAGIC ## Tablón de variables por tienda (`tienda_variables`)
# MAGIC
# MAGIC Una fila por `store_id` y `periodo_prov` (solo P1_estable y P3), calculada **solo con días completos** (`is_partial_day = false AND is_low_coverage_store = false`). La columna `en_universo` (>= 90 días completos y >= 300 tickets_promo) marca el universo válido y se conservan todas las tiendas para auditoría.
# MAGIC
# MAGIC Variables de **agrupamiento**: uso de promoción (pct_promo, pct_promo_td, pct_promo_adj, desc_por_ticket_promo, razon_desc), patrón semanal (p_dow_1..7) y patrón horario (p_desayuno..p_noche). Variables de **descripción**: mezcla de canales, estabilidad (cv_ventas), tamaño y calidad.

# COMMAND ----------

# DBTITLE 1,Crear tienda_variables
# ─────────────────────────────────────────────────────────────
# Tablón tienda_variables: una fila por store_id + periodo_prov
# (P1_estable y P3), solo días completos. Se conservan todas las
# tiendas; en_universo = dias_completos >= 90 AND tickets_promo >= 300.
# ─────────────────────────────────────────────────────────────
print(f"=== Creando {tbl_tv} (una fila por store_id y periodo_prov) ===")
spark.sql(f"""
    CREATE OR REPLACE TABLE {tbl_tv}
    USING DELTA AS
    WITH filtro AS (
        SELECT *
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
    ),
    sp AS (
        SELECT
            store_id,
            periodo_prov,
            COUNT(*)                 AS dias_completos,
            SUM(tickets)             AS tickets,
            SUM(tickets_promo)       AS tickets_promo,
            SUM(tickets_promo_td)    AS tickets_promo_td,
            SUM(tickets_promo_adj)   AS tickets_promo_adj,
            SUM(monto_desc_total)    AS monto_desc,
            SUM(ventas_lista)        AS ventas_lista,
            SUM(venta_neta)          AS venta_neta,
            SUM(t_desayuno)          AS t_desayuno,
            SUM(t_almuerzo)          AS t_almuerzo,
            SUM(t_tarde)            AS t_tarde,
            SUM(t_cena)              AS t_cena,
            SUM(t_noche)             AS t_noche,
            SUM(t_sin_hora)          AS t_sin_hora,
            SUM(t_drive_thru)        AS t_drive_thru,
            SUM(t_para_llevar)       AS t_para_llevar,
            SUM(t_salon)             AS t_salon,
            SUM(t_digital_propio)    AS t_digital_propio,
            SUM(t_delivery_terceros) AS t_delivery_terceros,
            SUM(t_desconocido)       AS t_desconocido,
            SUM(t_otro)              AS t_otro,
            SUM(t_sin_ecuacion)      AS t_sin_ecuacion,
            SUM(t_pedido_grande)     AS t_pedido_grande,
            percentile_approx(ticket_mediano, 0.5) AS ticket_mediano_tienda
        FROM filtro
        GROUP BY store_id, periodo_prov
    ),
    -- pivote de tickets por dow_spark (1 = domingo, 7 = sábado)
    dowp AS (
        SELECT
            store_id,
            periodo_prov,
            SUM(CASE WHEN dow_spark = 1 THEN tickets ELSE 0 END) AS t_dow_1,
            SUM(CASE WHEN dow_spark = 2 THEN tickets ELSE 0 END) AS t_dow_2,
            SUM(CASE WHEN dow_spark = 3 THEN tickets ELSE 0 END) AS t_dow_3,
            SUM(CASE WHEN dow_spark = 4 THEN tickets ELSE 0 END) AS t_dow_4,
            SUM(CASE WHEN dow_spark = 5 THEN tickets ELSE 0 END) AS t_dow_5,
            SUM(CASE WHEN dow_spark = 6 THEN tickets ELSE 0 END) AS t_dow_6,
            SUM(CASE WHEN dow_spark = 7 THEN tickets ELSE 0 END) AS t_dow_7
        FROM filtro
        GROUP BY store_id, periodo_prov
    ),
    -- cv_ventas: CV de la venta_neta diaria tras dividir cada día entre
    -- la media de venta_neta de su dow_spark en la tienda (residuos)
    cv AS (
        SELECT
            store_id,
            periodo_prov,
            CASE WHEN AVG(r) > 0 THEN STDDEV(r) / AVG(r) END AS cv_ventas
        FROM (
            SELECT
                store_id,
                periodo_prov,
                venta_neta / AVG(venta_neta) OVER (PARTITION BY store_id, periodo_prov, dow_spark) AS r
            FROM filtro
        )
        GROUP BY store_id, periodo_prov
    ),
    m AS (
        SELECT
            s.store_id,
            s.periodo_prov,
            (s.dias_completos >= 90 AND s.tickets_promo >= 300) AS en_universo,
            s.dias_completos,
            s.tickets,
            s.tickets_promo,
            -- uso de promoción (agrupar)
            CASE WHEN s.tickets > 0        THEN s.tickets_promo / s.tickets END         AS pct_promo,
            CASE WHEN s.tickets > 0        THEN s.tickets_promo_td / s.tickets END      AS pct_promo_td,
            CASE WHEN s.tickets > 0        THEN s.tickets_promo_adj / s.tickets END     AS pct_promo_adj,
            CASE WHEN s.tickets_promo > 0  THEN s.monto_desc / s.tickets_promo END     AS desc_por_ticket_promo,
            CASE WHEN s.ventas_lista > 0   THEN s.monto_desc / s.ventas_lista END       AS razon_desc,
            -- patrón semanal (agrupar); suman 1
            CASE WHEN s.tickets > 0 THEN d.t_dow_1 / s.tickets END AS p_dow_1,
            CASE WHEN s.tickets > 0 THEN d.t_dow_2 / s.tickets END AS p_dow_2,
            CASE WHEN s.tickets > 0 THEN d.t_dow_3 / s.tickets END AS p_dow_3,
            CASE WHEN s.tickets > 0 THEN d.t_dow_4 / s.tickets END AS p_dow_4,
            CASE WHEN s.tickets > 0 THEN d.t_dow_5 / s.tickets END AS p_dow_5,
            CASE WHEN s.tickets > 0 THEN d.t_dow_6 / s.tickets END AS p_dow_6,
            CASE WHEN s.tickets > 0 THEN d.t_dow_7 / s.tickets END AS p_dow_7,
            -- patrón horario (agrupar); suman 1 sobre tickets - t_sin_hora
            CASE WHEN s.tickets - s.t_sin_hora > 0 THEN s.t_desayuno / (s.tickets - s.t_sin_hora) END AS p_desayuno,
            CASE WHEN s.tickets - s.t_sin_hora > 0 THEN s.t_almuerzo / (s.tickets - s.t_sin_hora) END AS p_almuerzo,
            CASE WHEN s.tickets - s.t_sin_hora > 0 THEN s.t_tarde    / (s.tickets - s.t_sin_hora) END AS p_tarde,
            CASE WHEN s.tickets - s.t_sin_hora > 0 THEN s.t_cena     / (s.tickets - s.t_sin_hora) END AS p_cena,
            CASE WHEN s.tickets - s.t_sin_hora > 0 THEN s.t_noche    / (s.tickets - s.t_sin_hora) END AS p_noche,
            -- mezcla de canales (describir); suman 1
            CASE WHEN s.tickets > 0 THEN s.t_drive_thru        / s.tickets END AS p_drive_thru,
            CASE WHEN s.tickets > 0 THEN s.t_para_llevar      / s.tickets END AS p_para_llevar,
            CASE WHEN s.tickets > 0 THEN s.t_salon            / s.tickets END AS p_salon,
            CASE WHEN s.tickets > 0 THEN s.t_digital_propio    / s.tickets END AS p_digital_propio,
            CASE WHEN s.tickets > 0 THEN s.t_delivery_terceros / s.tickets END AS p_delivery_terceros,
            CASE WHEN s.tickets > 0 THEN s.t_desconocido       / s.tickets END AS p_desconocido,
            CASE WHEN s.tickets > 0 THEN s.t_otro              / s.tickets END AS p_otro,
            -- estabilidad (describir)
            c.cv_ventas,
            -- tamaño (solo describir)
            s.tickets / s.dias_completos        AS tickets_por_dia,
            s.venta_neta / s.dias_completos     AS venta_neta_por_dia,
            s.ticket_mediano_tienda,
            -- calidad
            CASE WHEN s.tickets > 0 THEN s.t_sin_ecuacion  / s.tickets END AS p_sin_ecuacion,
            CASE WHEN s.tickets > 0 THEN s.t_pedido_grande / s.tickets END AS p_pedido_grande
        FROM sp s
        JOIN dowp d USING (store_id, periodo_prov)
        LEFT JOIN cv c USING (store_id, periodo_prov)
    )
    SELECT * FROM m
""")

print("=== Filas creadas ===")
display(spark.sql(f"""
    SELECT periodo_prov, COUNT(*) AS filas, SUM(CASE WHEN en_universo THEN 1 ELSE 0 END) AS en_universo
    FROM {tbl_tv}
    GROUP BY periodo_prov
"""))

# COMMAND ----------

# DBTITLE 1,V1: universo
# ─────────────────────────────────────────────────────────────
# V1. Por periodo_prov: tiendas totales, en_universo = true
# (esperado 109 en P1_estable y 115 en P3) y lista de las que quedan fuera.
# ─────────────────────────────────────────────────────────────
print("=== V1. Universo por periodo_prov ===")
df_tv1 = spark.sql(f"""
    SELECT
        periodo_prov,
        COUNT(*)                                     AS tiendas_totales,
        SUM(CASE WHEN en_universo THEN 1 ELSE 0 END) AS en_universo_true
    FROM {tbl_tv}
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_estable' THEN 1 ELSE 2 END
""")
display(df_tv1)

print("=== V1b. Tiendas fuera del universo ===")
df_tv1b = spark.sql(f"""
    SELECT periodo_prov, store_id, dias_completos, tickets, tickets_promo
    FROM {tbl_tv}
    WHERE NOT en_universo
    ORDER BY periodo_prov, dias_completos, store_id
""")
display(df_tv1b)

# COMMAND ----------

# DBTITLE 1,V2: sumas de proporciones
# ─────────────────────────────────────────────────────────────
# V2. Por periodo_prov: mínimos y máximos de la suma de p_dow_1..7,
# de las p_ de franja horaria y de las p_ de canal. Deben sumar 1.
# ─────────────────────────────────────────────────────────────
print("=== V2. Sumas de proporciones (deben ser 1) ===")
df_tv2 = spark.sql(f"""
    SELECT
        periodo_prov,
        MIN(p_dow_1 + p_dow_2 + p_dow_3 + p_dow_4 + p_dow_5 + p_dow_6 + p_dow_7) AS min_sum_dow,
        MAX(p_dow_1 + p_dow_2 + p_dow_3 + p_dow_4 + p_dow_5 + p_dow_6 + p_dow_7) AS max_sum_dow,
        MIN(p_desayuno + p_almuerzo + p_tarde + p_cena + p_noche) AS min_sum_franja,
        MAX(p_desayuno + p_almuerzo + p_tarde + p_cena + p_noche) AS max_sum_franja,
        MIN(p_drive_thru + p_para_llevar + p_salon + p_digital_propio + p_delivery_terceros + p_desconocido + p_otro) AS min_sum_canal,
        MAX(p_drive_thru + p_para_llevar + p_salon + p_digital_propio + p_delivery_terceros + p_desconocido + p_otro) AS max_sum_canal
    FROM {tbl_tv}
    GROUP BY periodo_prov
    ORDER BY CASE periodo_prov WHEN 'P1_estable' THEN 1 ELSE 2 END
""")
display(df_tv2)

# COMMAND ----------

# DBTITLE 1,V3: percentiles agrupamiento
# ─────────────────────────────────────────────────────────────
# V3. Por periodo_prov, entre las tiendas en universo: percentiles
# 0, 5, 25, 50, 75, 95 y 100 de cada variable de agrupamiento,
# y conteo de nulos por columna.
# ─────────────────────────────────────────────────────────────
vars_agrup = [
    "pct_promo", "pct_promo_td", "pct_promo_adj", "desc_por_ticket_promo", "razon_desc",
    "p_dow_1", "p_dow_2", "p_dow_3", "p_dow_4", "p_dow_5", "p_dow_6", "p_dow_7",
    "p_desayuno", "p_almuerzo", "p_tarde", "p_cena", "p_noche",
]

union_vars = "\n        UNION ALL\n        ".join(
    f"SELECT periodo_prov, '{v}' AS variable, {v} AS valor FROM tv_u" for v in vars_agrup
)

print("=== V3a. Percentiles de variables de agrupamiento (en universo) ===")
df_tv3 = spark.sql(f"""
    WITH tv_u AS (
        SELECT * FROM {tbl_tv} WHERE en_universo
    ),
    vars AS (
        {union_vars}
    )
    SELECT
        periodo_prov,
        variable,
        COUNT(valor)                                   AS n,
        percentile_approx(valor, 0.00, 1000) AS p0,
        percentile_approx(valor, 0.05, 1000) AS p5,
        percentile_approx(valor, 0.25, 1000) AS p25,
        percentile_approx(valor, 0.50, 1000) AS p50,
        percentile_approx(valor, 0.75, 1000) AS p75,
        percentile_approx(valor, 0.95, 1000) AS p95,
        percentile_approx(valor, 1.00, 1000) AS p100
    FROM vars
    GROUP BY periodo_prov, variable
    ORDER BY periodo_prov, variable
""")
display(df_tv3)

print("=== V3b. Nulos por columna (en universo) ===")
nulos_exprs = ",\n           ".join(
    f"SUM(CASE WHEN {v} IS NULL THEN 1 ELSE 0 END) AS nulos_{v}" for v in vars_agrup
)
df_tv3b = spark.sql(f"""
    SELECT
        periodo_prov,
        {nulos_exprs}
    FROM {tbl_tv}
    WHERE en_universo
    GROUP BY periodo_prov
""")
display(df_tv3b)

# COMMAND ----------

# DBTITLE 1,V4: Spearman
# ─────────────────────────────────────────────────────────────
# V4. Matriz de correlación de Spearman entre las variables de
# agrupamiento, por periodo_prov, y pares con |rho| > 0.85.
# Nota: el ranking de Spearman se hace en pandas (230 filas, trivial);
# la extracción de datos sigue siendo spark.sql.
# ─────────────────────────────────────────────────────────────
import pandas as pd
import numpy as np

vars_agrup = [
    "pct_promo", "pct_promo_td", "pct_promo_adj", "desc_por_ticket_promo", "razon_desc",
    "p_dow_1", "p_dow_2", "p_dow_3", "p_dow_4", "p_dow_5", "p_dow_6", "p_dow_7",
    "p_desayuno", "p_almuerzo", "p_tarde", "p_cena", "p_noche",
]

pdf = spark.sql(f"""
    SELECT periodo_prov, {', '.join(vars_agrup)}
    FROM {tbl_tv}
    WHERE en_universo
""").toPandas()

pares_todos = []
for periodo in ["P1_estable", "P3"]:
    sub = pdf[pdf["periodo_prov"] == periodo][vars_agrup]
    corr = sub.corr(method="spearman")

    print(f"=== V4a. Matriz de Spearman ({periodo}) ===")
    display(corr.round(3))

    mascara = np.triu(np.ones(corr.shape, dtype=bool), k=1)
    serie = corr.where(mascara).stack()
    pares = serie[serie.notna()].reset_index()
    pares.columns = ["variable_1", "variable_2", "spearman"]
    pares["abs_spearman"] = pares["spearman"].abs()
    pares = pares[pares["abs_spearman"] > 0.85]
    pares.insert(0, "periodo_prov", periodo)
    pares_todos.append(pares)

print("=== V4b. Pares con |Spearman| > 0.85 ===")
display(pd.concat(pares_todos, ignore_index=True))

# COMMAND ----------

# DBTITLE 1,V5: reconciliación
# ─────────────────────────────────────────────────────────────
# V5. Reconciliación: SUM(tickets) y SUM(tickets_promo) por periodo_prov
# contra tienda_dia con el filtro de días completos. Diferencias = 0.
# ─────────────────────────────────────────────────────────────
print("=== V5. Reconciliación tienda_variables vs tienda_dia (días completos) ===")
df_tv5 = spark.sql(f"""
    WITH tv AS (
        SELECT periodo_prov,
               SUM(tickets)       AS tickets_tv,
               SUM(tickets_promo) AS tp_tv,
               SUM(CASE WHEN en_universo THEN tickets END)       AS tickets_tv_universo,
               SUM(CASE WHEN en_universo THEN tickets_promo END) AS tp_tv_universo
        FROM {tbl_tv}
        GROUP BY periodo_prov
    ),
    td AS (
        SELECT periodo_prov,
               SUM(tickets)       AS tickets_td,
               SUM(tickets_promo) AS tp_td
        FROM {tbl_td}
        WHERE periodo_prov IN ('P1_estable', 'P3')
          AND NOT is_partial_day
          AND NOT is_low_coverage_store
        GROUP BY periodo_prov
    )
    SELECT
        tv.periodo_prov,
        tv.tickets_tv,
        td.tickets_td,
        tv.tickets_tv - td.tickets_td AS dif_tickets,
        tv.tp_tv,
        td.tp_td,
        tv.tp_tv - td.tp_td           AS dif_tickets_promo,
        tv.tickets_tv_universo,
        tv.tp_tv_universo
    FROM tv
    JOIN td USING (periodo_prov)
    ORDER BY tv.periodo_prov
""")
display(df_tv5)

# COMMAND ----------

# DBTITLE 1,V6: CV entre tiendas
# ─────────────────────────────────────────────────────────────
# V6. Coeficiente de variación ENTRE tiendas (sd / media) de cada
# variable de agrupamiento, por periodo_prov, para ver cuáles tienen
# dispersión real.
# ─────────────────────────────────────────────────────────────
vars_agrup = [
    "pct_promo", "pct_promo_td", "pct_promo_adj", "desc_por_ticket_promo", "razon_desc",
    "p_dow_1", "p_dow_2", "p_dow_3", "p_dow_4", "p_dow_5", "p_dow_6", "p_dow_7",
    "p_desayuno", "p_almuerzo", "p_tarde", "p_cena", "p_noche",
]

union_vars = "\n        UNION ALL\n        ".join(
    f"SELECT periodo_prov, '{v}' AS variable, {v} AS valor FROM tv_u" for v in vars_agrup
)

print("=== V6. CV entre tiendas de variables de agrupamiento (en universo) ===")
df_tv6 = spark.sql(f"""
    WITH tv_u AS (
        SELECT * FROM {tbl_tv} WHERE en_universo
    ),
    vars AS (
        {union_vars}
    )
    SELECT
        periodo_prov,
        variable,
        COUNT(valor)                      AS n,
        ROUND(AVG(valor), 4)              AS media,
        ROUND(STDDEV(valor), 4)           AS sd,
        ROUND(STDDEV(valor) / AVG(valor), 4) AS cv_entre_tiendas
    FROM vars
    GROUP BY periodo_prov, variable
    ORDER BY periodo_prov, cv_entre_tiendas DESC
""")
display(df_tv6)

# COMMAND ----------

# DBTITLE 1,Sección: clustering de tiendas
# MAGIC %md
# MAGIC ## Clustering de tiendas (reacción a promociones)
# MAGIC
# MAGIC Sobre `tienda_variables` con `en_universo = true`, por separado para P1_estable y P3, con Python (pandas / scikit-learn / scipy), `random_state = 42`, sin crear ni modificar tablas.
# MAGIC
# MAGIC Conjuntos de variables (escalados con RobustScaler):
# MAGIC - **V_base**: pct_promo, desc_por_ticket_promo, razon_desc, p_desayuno.
# MAGIC - **V_sens**: V_base + componentes PCA de p_dow_1..7 con >= 80% de varianza.
# MAGIC - **V_extra** (solo P3): V_base + pct_promo_adj.
# MAGIC
# MAGIC Flujo: preparación y outliers → KMeans (k 2-8) → Ward → estabilidad → tamaños → repetición con V_sens / V_extra → propuesta de k → PCA 2D.

# COMMAND ----------

# DBTITLE 1,C1: preparación V_base
# ─────────────────────────────────────────────────────────────
# 1. Preparación: RobustScaler sobre V_base, Spearman entre
#    variables (confirmar que ningún par supera 0.85) y outliers
#    a más de 3 rangos intercuartílicos (se listan, no se eliminan).
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
from sklearn.preprocessing import RobustScaler

V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
V_DOW = [f"p_dow_{i}" for i in range(1, 8)]
PERIODOS = ["P1_estable", "P3"]
KS = list(range(2, 9))

pdf_all = spark.sql(f"""
    SELECT store_id, periodo_prov, {', '.join(V_BASE)}, {', '.join(V_DOW)}, pct_promo_adj
    FROM {tbl_tv}
    WHERE en_universo
""").toPandas()

# Los decimales de Spark llegan como Decimal a pandas: convertir a float
for col in V_BASE + V_DOW + ["pct_promo_adj"]:
    pdf_all[col] = pdf_all[col].astype(float)

datos = {}
for periodo in PERIODOS:
    sub = pdf_all[pdf_all["periodo_prov"] == periodo].reset_index(drop=True)
    escalador = RobustScaler().fit(sub[V_BASE])
    X_base = pd.DataFrame(escalador.transform(sub[V_BASE]), columns=V_BASE, index=sub["store_id"])
    datos[periodo] = {"sub": sub, "X_base": X_base}

print("Tiendas en universo: " + ", ".join(f"{p}: {len(datos[p]['sub'])}" for p in PERIODOS))

print("=== 1a. Spearman entre variables de V_base ===")
filas = []
for periodo in PERIODOS:
    corr = datos[periodo]["X_base"].corr(method="spearman")  # RobustScaler es monótono: mismo Spearman
    for i in range(len(V_BASE)):
        for j in range(i + 1, len(V_BASE)):
            filas.append({"periodo_prov": periodo,
                          "variable_1": V_BASE[i], "variable_2": V_BASE[j],
                          "spearman": round(corr.iloc[i, j], 3)})
df_spearman = pd.DataFrame(filas)
display(df_spearman)
max_rho = df_spearman["spearman"].abs().max()
print(f"Máximo |Spearman| = {max_rho} -> " + ("OK, ningún par supera 0.85" if max_rho <= 0.85 else "OJO: hay pares > 0.85"))

print("=== 1b. Tiendas fuera de 3 rangos intercuartílicos (V_base) ===")
filas = []
for periodo in PERIODOS:
    sub_idx = datos[periodo]["sub"].set_index("store_id")
    for var in V_BASE:
        q1, q3 = sub_idx[var].quantile(0.25), sub_idx[var].quantile(0.75)
        iqr = q3 - q1
        fuera = sub_idx[(sub_idx[var] < q1 - 3 * iqr) | (sub_idx[var] > q3 + 3 * iqr)]
        filas.append({"periodo_prov": periodo, "variable": var,
                      "n_fuera": len(fuera), "tiendas": ", ".join(fuera.index.tolist())})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,C2: KMeans V_base
# ─────────────────────────────────────────────────────────────
# 2. KMeans sobre V_base, k = 2..8 (n_init = 20, random_state = 42):
#    inercia, silueta y Davies-Bouldin por k. Tabla y gráfica.
# ─────────────────────────────────────────────────────────────
import matplotlib.pyplot as plt
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score, davies_bouldin_score

def ajustar_kmeans(X, ks=KS, semilla=42):
    """KMeans(n_init=20) para cada k; devuelve métricas y etiquetas."""
    Xv = X.values if hasattr(X, "values") else X
    filas, etiquetas = [], {}
    for k in ks:
        km = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv)
        etiquetas[k] = km.labels_
        filas.append({"k": k,
                      "inercia": round(km.inertia_, 1),
                      "silueta": round(silhouette_score(Xv, km.labels_), 4),
                      "davies_bouldin": round(davies_bouldin_score(Xv, km.labels_), 4)})
    return pd.DataFrame(filas), etiquetas

metricas_base, etiquetas_base = {}, {}
for periodo in PERIODOS:
    met, etiq = ajustar_kmeans(datos[periodo]["X_base"])
    metricas_base[periodo], etiquetas_base[periodo] = met, etiq

print("=== 2. KMeans sobre V_base: inercia, silueta y Davies-Bouldin ===")
display(pd.concat([m.assign(periodo_prov=p) for p, m in metricas_base.items()], ignore_index=True)
        [["periodo_prov", "k", "inercia", "silueta", "davies_bouldin"]])

fig, ejes = plt.subplots(2, 3, figsize=(15, 7), sharex=True)
for f, periodo in enumerate(PERIODOS):
    met = metricas_base[periodo]
    for c, (col, titulo) in enumerate([("inercia", "Inercia"), ("silueta", "Silueta"), ("davies_bouldin", "Davies-Bouldin")]):
        ax = ejes[f][c]
        ax.plot(met["k"], met[col], marker="o")
        ax.set_title(f"{titulo} — {periodo}")
        ax.set_xlabel("k")
        ax.grid(alpha=0.3)
fig.suptitle("KMeans sobre V_base (RobustScaler), n_init=20, random_state=42")
fig.tight_layout()
display(fig)

# COMMAND ----------

# DBTITLE 1,C3: Ward V_base
# ─────────────────────────────────────────────────────────────
# 3. Agrupamiento jerárquico (Ward) sobre V_base: dendrograma y
#    acuerdo (ARI) con KMeans para cada k = 2..8.
# ─────────────────────────────────────────────────────────────
from scipy.cluster.hierarchy import linkage, dendrogram, fcluster
from sklearn.metrics import adjusted_rand_score

def ari_ward(X, etiquetas_km):
    Z = linkage(X, "ward")
    filas = []
    for k in KS:
        ward_k = fcluster(Z, t=k, criterion="maxclust")
        filas.append({"k": k, "ari_vs_kmeans": round(adjusted_rand_score(etiquetas_km[k], ward_k), 4)})
    return Z, pd.DataFrame(filas)

fig, ejes = plt.subplots(1, 2, figsize=(16, 5))
filas_ari = []
for c, periodo in enumerate(PERIODOS):
    Z, ari = ari_ward(datos[periodo]["X_base"], etiquetas_base[periodo])
    ari.insert(0, "periodo_prov", periodo)
    filas_ari.append(ari)
    dendrogram(Z, truncate_mode="lastp", p=25, ax=ejes[c])
    ejes[c].set_title(f"Ward — {periodo} (V_base)")
    ejes[c].set_xlabel("tiendas (tronco truncado a 25 hojas)")
    ejes[c].set_ylabel("distancia de Ward")
fig.tight_layout()
display(fig)

print("=== 3. Acuerdo Ward vs KMeans (ARI) por k ===")
display(pd.concat(filas_ari, ignore_index=True))

# COMMAND ----------

# DBTITLE 1,C4: estabilidad V_base
# ─────────────────────────────────────────────────────────────
# 4. Estabilidad de KMeans sobre V_base, para cada k = 2..8:
#  (a) ARI promedio entre 20 corridas con semillas distintas;
#  (b) ARI promedio contra la solución completa en 100 remuestreos
#      del 80% de las tiendas.
# ─────────────────────────────────────────────────────────────
def estabilidad_kmeans(X, k, semilla=42, n_semillas=20, n_boot=100, frac=0.8):
    Xv = X.values if hasattr(X, "values") else X
    n = Xv.shape[0]
    # (a) corridas con semillas distintas
    corridas = [KMeans(n_clusters=k, n_init=20, random_state=s).fit(Xv).labels_
                for s in range(n_semillas)]
    aris_par = [adjusted_rand_score(corridas[i], corridas[j])
                for i in range(n_semillas) for j in range(i + 1, n_semillas)]
    ari_semillas = round(float(np.mean(aris_par)), 4)
    # (b) remuestreo del 80% contra la solución completa
    ref = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv).labels_
    rng = np.random.default_rng(semilla)
    m = int(round(frac * n))
    aris_boot = []
    for _ in range(n_boot):
        idx = rng.choice(n, size=m, replace=False)
        km = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv[idx])
        aris_boot.append(adjusted_rand_score(ref[idx], km.labels_))
    ari_boot = round(float(np.mean(aris_boot)), 4)
    return ari_semillas, ari_boot

filas = []
for periodo in PERIODOS:
    X = datos[periodo]["X_base"]
    for k in KS:
        ari_sem, ari_boot = estabilidad_kmeans(X, k)
        filas.append({"periodo_prov": periodo, "k": k,
                      "ari_semillas": ari_sem, "ari_boot_80pct": ari_boot})
estab_base = pd.DataFrame(filas)

print("=== 4. Estabilidad de KMeans sobre V_base ===")
display(estab_base)

# COMMAND ----------

# DBTITLE 1,C5: tamaños V_base
# ─────────────────────────────────────────────────────────────
# 5. Tamaño de grupos por k (V_base): tiendas por grupo y mínimo;
#    se marcan los k con algún grupo de menos de 5 tiendas.
# ─────────────────────────────────────────────────────────────
def tabla_tamanos(etiquetas):
    filas = []
    for k in KS:
        conteo = pd.Series(etiquetas[k]).value_counts().sort_index()
        filas.append({"k": k,
                      "tamanos": conteo.tolist(),
                      "min_grupo": int(conteo.min()),
                      "grupo_menor_5": bool(conteo.min() < 5)})
    return pd.DataFrame(filas)

filas = []
for periodo in PERIODOS:
    t = tabla_tamanos(etiquetas_base[periodo])
    t.insert(0, "periodo_prov", periodo)
    filas.append(t)
tamanos_base = pd.concat(filas, ignore_index=True)

print("=== 5. Tamaño de grupos por k (V_base) ===")
display(tamanos_base)

# COMMAND ----------

# DBTITLE 1,C6a: V_sens
# ─────────────────────────────────────────────────────────────
# 6a. V_sens: V_base + PCA de p_dow_1..7 (componentes con >= 80%
#     de varianza; se reporta cuántos). Se repiten los pasos 2-5
#     y se compara con V_base (ARI de asignaciones por k).
# ─────────────────────────────────────────────────────────────
from sklearn.decomposition import PCA

def construir_vsens(periodo):
    sub = datos[periodo]["sub"]
    dow_escal = RobustScaler().fit_transform(sub[V_DOW])
    pca = PCA(random_state=42).fit(dow_escal)
    acum = pca.explained_variance_ratio_.cumsum()
    n_comp = int(np.searchsorted(acum, 0.80)) + 1
    comp = pca.transform(dow_escal)[:, :n_comp]
    cols = [f"pc_dow_{i}" for i in range(1, n_comp + 1)]
    X_sens = pd.concat([datos[periodo]["X_base"].reset_index(drop=True),
                        pd.DataFrame(comp, columns=cols)], axis=1)
    return X_sens, n_comp, acum

def resumen_conjunto(periodo, nombre, X, etiquetas_ref=None):
    """Repite pasos 2-5 para un conjunto de variables y agrega ARI vs V_base."""
    met, etiquetas = ajustar_kmeans(X)
    met_idx = met.set_index("k")
    Z = linkage(X, "ward")
    filas = []
    for k in KS:
        ward_k = fcluster(Z, t=k, criterion="maxclust")
        conteo = pd.Series(etiquetas[k]).value_counts().sort_index()
        ari_sem, ari_boot = estabilidad_kmeans(X, k)
        fila = {"periodo_prov": periodo, "conjunto": nombre, "k": k,
                "inercia": met_idx.loc[k, "inercia"],
                "silueta": met_idx.loc[k, "silueta"],
                "davies_bouldin": met_idx.loc[k, "davies_bouldin"],
                "ari_ward": round(adjusted_rand_score(etiquetas[k], ward_k), 4),
                "ari_semillas": ari_sem, "ari_boot_80pct": ari_boot,
                "tamanos": conteo.tolist(),
                "min_grupo": int(conteo.min()),
                "grupo_menor_5": bool(conteo.min() < 5)}
        if etiquetas_ref is not None:
            fila["ari_vs_base"] = round(adjusted_rand_score(etiquetas_ref[k], etiquetas[k]), 4)
        filas.append(fila)
    return pd.DataFrame(filas), etiquetas

print("=== 6a. V_sens: V_base + PCA de p_dow_1..7 (>= 80% de varianza) ===")
X_sens, etiquetas_sens = {}, {}
resumen_sens = []
for periodo in PERIODOS:
    X, n_comp, acum = construir_vsens(periodo)
    X_sens[periodo] = X
    print(f"{periodo}: {n_comp} componentes PCA explican >= 80% "
          f"({round(100 * acum[n_comp - 1], 1)}% acumulado con {n_comp} de 7 componentes)")
    df_res, etiq = resumen_conjunto(periodo, "V_sens", X, etiquetas_base[periodo])
    resumen_sens.append(df_res)
    etiquetas_sens[periodo] = etiq
resumen_sens = pd.concat(resumen_sens, ignore_index=True)
display(resumen_sens)

fig, ejes = plt.subplots(2, 2, figsize=(11, 7), sharex=True)
for f, periodo in enumerate(PERIODOS):
    r = resumen_sens[resumen_sens["periodo_prov"] == periodo]
    ejes[f][0].plot(r["k"], r["silueta"], marker="o")
    ejes[f][0].set_title(f"Silueta — {periodo} (V_sens)")
    ejes[f][1].plot(r["k"], r["davies_bouldin"], marker="o", color="tab:orange")
    ejes[f][1].set_title(f"Davies-Bouldin — {periodo} (V_sens)")
    for j in range(2):
        ejes[f][j].set_xlabel("k")
        ejes[f][j].grid(alpha=0.3)
fig.tight_layout()
display(fig)

fig2, ejes2 = plt.subplots(1, 2, figsize=(16, 5))
for c, periodo in enumerate(PERIODOS):
    dendrogram(linkage(X_sens[periodo], "ward"), truncate_mode="lastp", p=25, ax=ejes2[c])
    ejes2[c].set_title(f"Ward — {periodo} (V_sens)")
fig2.tight_layout()
display(fig2)

# COMMAND ----------

# DBTITLE 1,C6b: V_extra P3
# ─────────────────────────────────────────────────────────────
# 6b. V_extra (solo P3): V_base + pct_promo_adj. Se repiten los
#     pasos 2-5 y se compara con V_base (ARI de asignaciones por k).
# ─────────────────────────────────────────────────────────────
print("=== 6b. V_extra (solo P3): V_base + pct_promo_adj ===")
V_EXTRA = V_BASE + ["pct_promo_adj"]
sub_p3 = datos["P3"]["sub"]
X_extra = pd.DataFrame(RobustScaler().fit_transform(sub_p3[V_EXTRA]),
                        columns=V_EXTRA, index=sub_p3["store_id"])

resumen_extra, etiquetas_extra = resumen_conjunto("P3", "V_extra", X_extra, etiquetas_base["P3"])
display(resumen_extra)

fig, ejes = plt.subplots(1, 3, figsize=(16, 4.5))
resumen_extra.plot(x="k", y="silueta", marker="o", ax=ejes[0], legend=False)
ejes[0].set_title("Silueta (V_extra, P3)")
resumen_extra.plot(x="k", y="davies_bouldin", marker="o", ax=ejes[1], legend=False, color="tab:orange")
ejes[1].set_title("Davies-Bouldin (V_extra, P3)")
dendrogram(linkage(X_extra, "ward"), truncate_mode="lastp", p=25, ax=ejes[2])
ejes[2].set_title("Ward (V_extra, P3)")
for j in range(2):
    ejes[j].set_xlabel("k")
    ejes[j].grid(alpha=0.3)
fig.tight_layout()
display(fig)

# COMMAND ----------

# DBTITLE 1,C7: propuesta de k
# ─────────────────────────────────────────────────────────────
# 7. Propuesta de k por periodo (V_base), con criterios en orden:
#   1) sin grupos de menos de 5 tiendas;
#   2) ARI de estabilidad >= 0.7 (semillas y bootstrap);
#   3) mejor silueta (y Davies-Bouldin como referencia) entre los
#      que cumplen. Si ningún k > 1 cumple, se indica: las tiendas
#      reaccionan de forma parecida.
# ─────────────────────────────────────────────────────────────
print("=== 7. Propuesta de k por periodo (criterios sobre V_base) ===")
propuestas = {}
for periodo in PERIODOS:
    met = metricas_base[periodo]
    est = estab_base[estab_base["periodo_prov"] == periodo].drop(columns="periodo_prov")
    tam = tamanos_base[tamanos_base["periodo_prov"] == periodo][["k", "min_grupo", "grupo_menor_5"]]
    cand = met.merge(est, on="k").merge(tam, on="k")
    cand = cand[(~cand["grupo_menor_5"])
                & (cand["ari_semillas"] >= 0.7)
                & (cand["ari_boot_80pct"] >= 0.7)]
    if len(cand) == 0:
        propuestas[periodo] = None
        print(f"{periodo}: ningún k > 1 cumple los criterios -> "
              "las tiendas reaccionan de forma parecida.\n")
    else:
        mejor = cand.sort_values("silueta", ascending=False).iloc[0]
        propuestas[periodo] = int(mejor["k"])
        print(f"{periodo}: candidatos que cumplen:")
        display(cand[["k", "silueta", "davies_bouldin", "ari_semillas", "ari_boot_80pct", "min_grupo"]]
                .sort_values("k"))
        print(f"{periodo}: k propuesto = {int(mejor['k'])} "
              f"(silueta {mejor['silueta']}, DB {mejor['davies_bouldin']}, "
              f"ARI semillas {mejor['ari_semillas']}, ARI boot {mejor['ari_boot_80pct']}, "
              f"min grupo {int(mejor['min_grupo'])})\n")

# COMMAND ----------

# DBTITLE 1,C8: PCA 2D
# ─────────────────────────────────────────────────────────────
# 8. PCA en 2D de las tiendas coloreadas por grupo, con el k
#    propuesto (solo para visualizar, no define los grupos).
# ─────────────────────────────────────────────────────────────
print("=== 8. PCA 2D de tiendas coloreadas por grupo (V_base, k propuesto) ===")
fig, ejes = plt.subplots(1, 2, figsize=(14, 6))
for c, periodo in enumerate(PERIODOS):
    X = datos[periodo]["X_base"]
    k = propuestas.get(periodo)
    if k is None:
        k = int(metricas_base[periodo].sort_values("silueta", ascending=False).iloc[0]["k"])
        print(f"{periodo}: sin k propuesto; se grafica el k de mejor silueta ({k}) solo como referencia")
    pca2 = PCA(n_components=2, random_state=42).fit(X.values)
    coords = pca2.transform(X.values)
    etiquetas = etiquetas_base[periodo][k]
    for g in sorted(set(etiquetas.tolist())):
        m = etiquetas == g
        ejes[c].scatter(coords[m, 0], coords[m, 1], s=30, label=f"grupo {g} (n={int(m.sum())})")
    ejes[c].set_title(f"{periodo} — k={k} "
                     f"(PCA 2D: {round(100 * pca2.explained_variance_ratio_.sum(), 1)}% de varianza)")
    ejes[c].set_xlabel("componente 1")
    ejes[c].set_ylabel("componente 2")
    ejes[c].legend(fontsize=8)
    ejes[c].grid(alpha=0.3)
fig.tight_layout()
display(fig)

# COMMAND ----------

# DBTITLE 1,Resultados del clustering
# MAGIC %md
# MAGIC ## Resultados del clustering de tiendas
# MAGIC
# MAGIC **Datos:** 230 tiendas en universo (`en_universo = true`) por periodo, variables escaladas con RobustScaler. Ningún par de variables de V_base superó un |Spearman| de 0.85 (máximo 0.65), por lo que se mantienen las 4 variables.
# MAGIC
# MAGIC **Outliers:** la tienda **7584** es el único outlier fuerte (> 3 IQR en `desc_por_ticket_promo` y `razon_desc`) en ambos periodos; es mucho más agresiva en P3.
# MAGIC
# MAGIC ### P1_estable — k = 4 propuesto (V_base)
# MAGIC
# MAGIC * Silueta máxima de la serie (k 2\~8): **0.3063** en k=4; Davies-Bouldin = 1.0369.
# MAGIC * Grupos razonablemente equilibrados: mínimo **14 tiendas** por grupo (k 2\~4 sin grupos < 5; en k>=5 aparece un grupo de 1).
# MAGIC * Estable: **ARI semillas = 0.99**, **ARI bootstrap (80%) = 0.80**.
# MAGIC * Ward coincide con KMeans: ARI 0.71\~0.98 para k >= 4.
# MAGIC
# MAGIC ### P3 — ningún k cumple los criterios
# MAGIC
# MAGIC * La silueta máxima (0.8089 en k=2) es un artefacto: en **todo k (2\~8)** la tienda 7584 queda aislada como grupo de tamaño 1, violando el criterio de grupos >= 5.
# MAGIC * Ward replica la estructura (ARI = 1.0 con KMeans en k=2), confirmando que solo existe la separación outlier vs. resto.
# MAGIC * **Conclusión:** quitando el efecto de la tienda 7584, las tiendas de P3 reaccionan de forma parecida a las promociones; no hay estructura de clustering real. No se propone k.
# MAGIC
# MAGIC ### Sensibilidad (V_sens y V_extra)
# MAGIC
# MAGIC * V_sens (V_base + 2 componentes PCA de `p_dow_1..7`, 80% de varianza en ambos periodos) y V_extra (solo P3) produjeron estructuras, estabilidad y ARI vs V_base muy similares; en P3 la tienda 7584 sigue aislada en todos los conjuntos. La propuesta no cambia.
# MAGIC
# MAGIC ### Visualización (PCA 2D)
# MAGIC
# MAGIC * P1_estable con k=4: separación limpia de los 4 grupos.
# MAGIC * P3 (solo referencia, k=2 por mejor silueta): una única tienda (7584) se separa del resto; el grupo grande es homogéneo.
# MAGIC
# MAGIC Usar k=4 en P1_estable; en P3 tratar a la tienda 7584 como caso aparte (estudio individual) y considerar el resto de tiendas como un solo segmento. Igual probar qué pasa si quitamos 7584

# COMMAND ----------

# DBTITLE 1,Sección: perfil y robustez del clustering
# MAGIC %md
# MAGIC ## Perfil y robustez del clustering (k=4 en P1_estable)
# MAGIC
# MAGIC Sobre `tacobueno.discounts.tienda_variables` con `en_universo = true`, con Python (pandas / scipy / scikit-learn), celdas separadas, `random_state = 42`, sin crear ni modificar tablas.
# MAGIC
# MAGIC 1. D1: KMeans k=4 en P1_estable sobre V_base (RobustScaler); asignación por tienda; n de tiendas y % de tickets por grupo.
# MAGIC 2. D2: perfil por grupo (medianas de V_base y descriptivas) y z de cada mediana contra la mediana general.
# MAGIC 3. D3: Kruskal-Wallis + epsilon² por variable; Mann-Whitney con Holm y delta de Cliff por pares en V_base.
# MAGIC 4. D4: heatmap grupo x variable de V_base estandarizada y boxplots de pct_promo y desc_por_ticket_promo.
# MAGIC 5. D5: tiendas representativas (3 más cercanas al centroide) y de frontera (3 menores siluetas); ubicación de la 7584.
# MAGIC 6. D6: sensibilidad sin la 7584 (k 2-8) en P1_estable y P3.
# MAGIC 7. D7: estabilidad entre periodos en las tiendas comunes (ARI / contingencia, o cambio por grupo).
# MAGIC 8. D8: análisis de la tienda 7584 (catering, error de registro o comportamiento real).

# COMMAND ----------

# DBTITLE 1,D1: asignación k=4 P1_estable
# ─────────────────────────────────────────────────────────────
# D1. KMeans k=4 en P1_estable sobre V_base (RobustScaler).
# Se guarda la asignación (grupo por tienda) y se muestra el
# número de tiendas y el % de tickets por grupo.
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
from sklearn.preprocessing import RobustScaler
from sklearn.cluster import KMeans

V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
V_DOW = [f"p_dow_{i}" for i in range(1, 8)]
V_DESC = (V_DOW + ["p_almuerzo", "p_tarde", "p_cena", "p_noche",
          "p_salon", "p_para_llevar", "p_desconocido", "p_digital_propio",
          "tickets_por_dia", "venta_neta_por_dia", "ticket_mediano_tienda",
          "cv_ventas", "p_sin_ecuacion", "p_pedido_grande"])
V_CANAL = ["p_drive_thru", "p_para_llevar", "p_salon", "p_digital_propio",
           "p_delivery_terceros", "p_desconocido", "p_otro"]
TBL_TV = "tacobueno.discounts.tienda_variables"
OUTLIER = "7584"

COLS = (["store_id", "periodo_prov", "dias_completos", "tickets", "tickets_promo"]
        + V_BASE + V_DESC + V_CANAL)
pdf_var = spark.sql(f"""
    SELECT {', '.join(sorted(set(COLS)))}
    FROM {TBL_TV}
    WHERE en_universo
""").toPandas()
for c in pdf_var.columns:
    if c not in ("store_id", "periodo_prov"):
        pdf_var[c] = pdf_var[c].astype(float)

sub_p1 = (pdf_var[pdf_var["periodo_prov"] == "P1_estable"]
          .reset_index(drop=True))
X_p1 = pd.DataFrame(RobustScaler().fit_transform(sub_p1[V_BASE]),
                     columns=V_BASE, index=sub_p1["store_id"])
km_p1 = KMeans(n_clusters=4, n_init=20, random_state=42).fit(X_p1.values)
asig_p1 = (pd.DataFrame({"store_id": X_p1.index, "grupo": km_p1.labels_})
           .sort_values("grupo").reset_index(drop=True))
sub_p1 = sub_p1.merge(asig_p1, on="store_id")
GRUPOS = sorted(sub_p1["grupo"].unique())

print(f"=== D1. KMeans k=4 (P1_estable, V_base, RobustScaler) ===")
print(f"Tiendas: {len(sub_p1)} | inercia: {km_p1.inertia_:.1f}")
resumen_d1 = (sub_p1.groupby("grupo")
              .agg(n_tiendas=("store_id", "size"), tickets=("tickets", "sum"))
              .reset_index())
resumen_d1["pct_tiendas"] = (100 * resumen_d1["n_tiendas"] / resumen_d1["n_tiendas"].sum()).round(1)
resumen_d1["pct_tickets"] = (100 * resumen_d1["tickets"] / resumen_d1["tickets"].sum()).round(1)
display(resumen_d1)
display(asig_p1.head(5))

# COMMAND ----------

# DBTITLE 1,D2: perfil por grupo
# ─────────────────────────────────────────────────────────────
# D2. Perfil por grupo (P1_estable): mediana de V_base y de las
# descriptivas, y diferencia de cada mediana contra la mediana
# general en desviaciones estándar (z).
# ─────────────────────────────────────────────────────────────
V_PROF = V_BASE + V_DESC

print("=== D2a. Mediana por grupo (P1_estable) ===")
med_grupo = sub_p1.groupby("grupo")[V_PROF].median()
display(med_grupo.round(3))

print("=== D2b. z de la mediana del grupo contra la mediana general (en desv. estándar) ===")
z_perfil = (med_grupo - sub_p1[V_PROF].median()) / sub_p1[V_PROF].std(ddof=1)
display(z_perfil.round(2))

# COMMAND ----------

# DBTITLE 1,D3: Kruskal-Wallis y pares
# ─────────────────────────────────────────────────────────────
# D3. Contrastes: Kruskal-Wallis por variable con epsilon²;
# para V_base, comparaciones por pares (Mann-Whitney con Holm)
# y delta de Cliff. Se marcan las variables que mejor separan.
# ─────────────────────────────────────────────────────────────
from scipy.stats import kruskal, mannwhitneyu

def holm(pvals):
    """Corrección de Holm (paso abajo con monotonía)."""
    p = np.asarray(pvals, dtype=float)
    m = len(p)
    ajustadas = np.empty(m)
    acumulado = 0.0
    for rango, i in enumerate(np.argsort(p)):
        acumulado = max(acumulado, (m - rango) * p[i])
        ajustadas[i] = min(1.0, acumulado)
    return ajustadas

def cliff_delta(x, y):
    """Delta de Cliff a partir del U de Mann-Whitney."""
    U = mannwhitneyu(x, y, alternative="greater").statistic
    return 2.0 * U / (len(x) * len(y)) - 1.0

print("=== D3a. Kruskal-Wallis por variable + epsilon cuadrado ===")
filas = []
for v in V_PROF:
    if sub_p1[v].nunique() <= 1:  # variable constante: Kruskal no aplica
        filas.append({"variable": v, "H": 0.0, "p_valor": "constante",
                      "epsilon2": np.nan})
        continue
    grupos = [g[v].dropna().values for _, g in sub_p1.groupby("grupo")]
    H, p = kruskal(*grupos)
    n, k = sum(map(len, grupos)), len(grupos)
    filas.append({"variable": v, "H": round(H, 2),
                  "p_valor": f"{p:.2e}",
                  "epsilon2": round((H - k + 1) / (n - k), 4)})
kw = pd.DataFrame(filas).sort_values("epsilon2", ascending=False).reset_index(drop=True)
display(kw)

print("=== D3b. Pares de grupos en V_base: Mann-Whitney (Holm) y delta de Cliff ===")
pares_idx = [(a, b) for i, a in enumerate(GRUPOS) for b in GRUPOS[i + 1:]]
filas = []
for v in V_BASE:
    vals = {g: sub_p1.loc[sub_p1["grupo"] == g, v].values for g in GRUPOS}
    crudos = [mannwhitneyu(vals[a], vals[b], alternative="two-sided").pvalue
              for a, b in pares_idx]
    ajustados = holm(crudos)
    for (a, b), p_adj in zip(pares_idx, ajustados):
        filas.append({"variable": v, "par": f"g{a} vs g{b}",
                      "p_holm": round(float(p_adj), 6),
                      "cliff_delta": round(cliff_delta(vals[a], vals[b]), 3)})
pares_df = pd.DataFrame(filas)
display(pares_df)

print("=== D3c. Variables de V_base que mejor separan los grupos ===")
resumen_sep = (pares_df.groupby("variable")
               .agg(min_abs_cliff=("cliff_delta", lambda s: s.abs().min()),
                    n_pares_sig=("p_holm", lambda s: int((s < 0.05).sum())))
               .reset_index()
               .merge(kw[kw["variable"].isin(V_BASE)][["variable", "epsilon2"]],
                      on="variable")
               .sort_values("epsilon2", ascending=False))
display(resumen_sep)

# COMMAND ----------

# DBTITLE 1,D4: heatmap y boxplots
# ─────────────────────────────────────────────────────────────
# D4. Gráficas: heatmap grupo x variable con las medianas de
# V_base estandarizadas (z de D2) y boxplots de pct_promo y
# desc_por_ticket_promo por grupo.
# ─────────────────────────────────────────────────────────────
import matplotlib.pyplot as plt

z_base = z_perfil.loc[GRUPOS, V_BASE]
fig, ax = plt.subplots(figsize=(8, 4))
im = ax.imshow(z_base.values, cmap="RdBu_r", vmin=-1.5, vmax=1.5, aspect="auto")
ax.set_xticks(range(len(V_BASE)))
ax.set_xticklabels(V_BASE, rotation=25, ha="right")
ax.set_yticks(range(len(GRUPOS)))
ax.set_yticklabels([f"grupo {g} (n={int((sub_p1['grupo'] == g).sum())})" for g in GRUPOS])
for i in range(z_base.shape[0]):
    for j in range(z_base.shape[1]):
        ax.text(j, i, f"{z_base.values[i, j]:.2f}", ha="center", va="center",
                color="black", fontsize=9)
ax.set_title("Mediana del grupo en desv. estándar (V_base, P1_estable)")
fig.colorbar(im, ax=ax, shrink=0.8, label="z de la mediana vs. mediana general")
fig.tight_layout()
display(fig)

fig2, ejes = plt.subplots(1, 2, figsize=(12, 4.5))
for ax, v in zip(ejes, ["pct_promo", "desc_por_ticket_promo"]):
    ax.boxplot([sub_p1.loc[sub_p1["grupo"] == g, v] for g in GRUPOS], showmeans=True)
    ax.set_xticks(range(1, len(GRUPOS) + 1))
    ax.set_xticklabels([f"g{g}" for g in GRUPOS])
    ax.set_title(f"{v} por grupo (P1_estable)")
    ax.grid(alpha=0.3)
fig2.tight_layout()
display(fig2)

# COMMAND ----------

# DBTITLE 1,D5: representativas y frontera
# ─────────────────────────────────────────────────────────────
# D5. Tiendas representativas (las 3 más cercanas al centroide)
# y de frontera (las 3 con menor silueta) por grupo; se ubica
# la tienda 7584.
# ─────────────────────────────────────────────────────────────
from sklearn.metrics import silhouette_samples

Xv = X_p1.values
siluetas = silhouette_samples(Xv, km_p1.labels_)
dist_cent = np.linalg.norm(Xv - km_p1.cluster_centers_[km_p1.labels_], axis=1)
pos = pd.DataFrame({"store_id": X_p1.index, "grupo": km_p1.labels_,
                   "silueta": np.round(siluetas, 4),
                   "dist_centroide": np.round(dist_cent, 3)})

print("=== D5. Representativas y frontera por grupo ===")
filas = []
for g in GRUPOS:
    gg = pos[pos["grupo"] == g]
    filas.append({"grupo": g, "n": len(gg),
                  "representativas": ", ".join(gg.nsmallest(3, "dist_centroide")["store_id"]),
                  "frontera": ", ".join(gg.nsmallest(3, "silueta")["store_id"])})
display(pd.DataFrame(filas))

f7584 = pos[pos["store_id"] == OUTLIER]
if len(f7584):
    g7584 = int(f7584["grupo"].iloc[0])
    sil7584 = float(f7584["silueta"].iloc[0])
    sil_grupo = pos[pos["grupo"] == g7584]["silueta"]
    print(f"Tienda {OUTLIER} (P1_estable): grupo {g7584}, silueta {sil7584} "
          f"(percentil {(sil_grupo < sil7584).mean():.0%} dentro de su grupo), "
          f"distancia al centroide {float(f7584['dist_centroide'].iloc[0])}")
else:
    print(f"Tienda {OUTLIER} no está en el universo de P1_estable")

# COMMAND ----------

# DBTITLE 1,D6: sensibilidad sin 7584
# ─────────────────────────────────────────────────────────────
# D6. Sensibilidad a la 7584: se repite el clustering (k 2-8)
# sin esa tienda en P1_estable y en P3, con silueta, ARI de
# estabilidad (semillas y bootstrap) y tamaño mínimo de grupo.
# Reutiliza ajustar_kmeans (C2) y estabilidad_kmeans (C4).
# ─────────────────────────────────────────────────────────────
KS = list(range(2, 9))

print("=== D6. Clustering sin la tienda 7584 (k = 2..8) ===")
sin7584, filas = {}, []
for periodo in ["P1_estable", "P3"]:
    sub = (pdf_var[(pdf_var["periodo_prov"] == periodo)
                   & (pdf_var["store_id"] != OUTLIER)]
           .reset_index(drop=True))
    X = pd.DataFrame(RobustScaler().fit_transform(sub[V_BASE]),
                     columns=V_BASE, index=sub["store_id"])
    met, etiq = ajustar_kmeans(X)
    met = met.set_index("k")
    for k in KS:
        ari_sem, ari_boot = estabilidad_kmeans(X, k)
        conteo = pd.Series(etiq[k]).value_counts()
        filas.append({"periodo_prov": periodo, "k": k,
                      "silueta": met.loc[k, "silueta"],
                      "davies_bouldin": met.loc[k, "davies_bouldin"],
                      "ari_semillas": ari_sem, "ari_boot_80pct": ari_boot,
                      "min_grupo": int(conteo.min())})
    sin7584[periodo] = {"sub": sub, "X": X, "etiquetas": etiq}
sens7584 = pd.DataFrame(filas)
display(sens7584)

def propuesta_desde(tabla):
    """k que cumple: sin grupos < 5 y ARI (semillas, boot) >= 0.7; mejor silueta."""
    d = tabla[(tabla["min_grupo"] >= 5)
              & (tabla["ari_semillas"] >= 0.7)
              & (tabla["ari_boot_80pct"] >= 0.7)]
    if len(d) == 0:
        return None
    return int(d.sort_values("silueta", ascending=False).iloc[0]["k"])

k1_sin = propuesta_desde(sens7584[sens7584["periodo_prov"] == "P1_estable"])
k3_sin = propuesta_desde(sens7584[sens7584["periodo_prov"] == "P3"])
print(f"P1_estable sin 7584: k propuesto = {k1_sin} (con 7584 era 4) -> "
      + ("no cambia" if k1_sin == 4 else f"CAMBIA a k={k1_sin}"))
print(f"P3 sin 7584: k propuesto = {k3_sin} (con 7584: ninguno) -> "
      + (f"muestra estructura: k={k3_sin}" if k3_sin else "sigue sin estructura"))

# COMMAND ----------

# DBTITLE 1,D7: estabilidad entre periodos
# ─────────────────────────────────────────────────────────────
# D7. Estabilidad entre periodos en las tiendas comunes: ARI y
# tabla de contingencia entre el grupo de P1_estable (k=4) y el
# de P3 sin la 7584 (si k > 1). Si P3 no tiene estructura, se
# muestra el cambio por tienda de pct_promo y
# desc_por_ticket_promo entre periodos, por grupo de P1.
# ─────────────────────────────────────────────────────────────
from scipy.stats import spearmanr
from sklearn.metrics import adjusted_rand_score

comunes = sorted(set(asig_p1["store_id"]) & set(sin7584["P3"]["sub"]["store_id"]))
g_p1 = asig_p1.set_index("store_id")["grupo"].reindex(comunes)
print(f"=== D7. Estabilidad entre periodos ({len(comunes)} tiendas comunes) ===")

if k3_sin is not None:
    etiq_p3 = pd.Series(sin7584["P3"]["etiquetas"][k3_sin],
                        index=sin7584["P3"]["sub"]["store_id"])
    g_p3 = etiq_p3.reindex(comunes)
    print(f"ARI grupos P1_estable (k=4) vs P3 sin 7584 (k={k3_sin}): "
          f"{adjusted_rand_score(g_p1, g_p3):.4f}")
    display(pd.crosstab(g_p1, g_p3, rownames=["grupo P1"],
                        colnames=[f"grupo P3 (k={k3_sin})"]))
else:
    print("P3 sin la 7584 no tiene estructura (k>1) -> cambio por tienda entre periodos, por grupo de P1:")
    piv = pdf_var.pivot(index="store_id", columns="periodo_prov",
                        values=["pct_promo", "desc_por_ticket_promo"])
    piv.columns = [f"{v}_{p}" for v, p in piv.columns]
    piv = piv.join(g_p1.rename("grupo_p1"), how="inner").dropna(subset=["grupo_p1"])
    filas = []
    for g, gg in piv.groupby("grupo_p1"):
        for v in ["pct_promo", "desc_por_ticket_promo"]:
            rho = spearmanr(gg[f"{v}_P1_estable"], gg[f"{v}_P3"]).statistic
            cambio = (gg[f"{v}_P3"] - gg[f"{v}_P1_estable"]).median()
            filas.append({"grupo_p1": g, "variable": v, "n": len(gg),
                          "spearman_p1_p3": round(float(rho), 3),
                          "mediana_cambio": round(float(cambio), 4)})
    display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,D8: análisis tienda 7584
# ─────────────────────────────────────────────────────────────
# D8. Tienda 7584: valores de V_base, tickets y días por periodo,
# p_pedido_grande, p_sin_ecuacion y canal dominante, con el
# contexto del universo (medianas y percentiles) para decidir si
# es catering, error de registro o comportamiento real.
# ─────────────────────────────────────────────────────────────
print("=== D8a. Tienda 7584: valores por periodo ===")
f7584_tv = (pdf_var[pdf_var["store_id"] == OUTLIER]
            .set_index("periodo_prov"))
cols_ver = (V_BASE + ["dias_completos", "tickets", "tickets_promo", "tickets_por_dia",
            "ticket_mediano_tienda", "venta_neta_por_dia", "cv_ventas",
            "p_pedido_grande", "p_sin_ecuacion"] + V_CANAL)
display(f7584_tv[cols_ver].T.round(4))

print("=== D8b. Contexto: mediana del universo por periodo ===")
contexto = pdf_var.groupby("periodo_prov")[
    V_BASE + ["tickets_por_dia", "ticket_mediano_tienda", "venta_neta_por_dia",
              "p_pedido_grande", "p_sin_ecuacion"]].median()
display(contexto.round(4))

for p, fila in f7584_tv.iterrows():
    print(f"{p}: canal dominante de la 7584 = {fila[V_CANAL].idxmax()} "
          f"({fila[V_CANAL].max():.1%})")

print("\nPercentil de la 7584 dentro del universo (fracción de tiendas por debajo):")
filas = []
for p, fila in f7584_tv.iterrows():
    otros = pdf_var[pdf_var["periodo_prov"] == p]
    for v in V_BASE + ["tickets_por_dia", "p_pedido_grande", "p_sin_ecuacion"]:
        filas.append({"periodo_prov": p, "variable": v,
                      "valor_7584": round(float(fila[v]), 4),
                      "percentil": round(float((otros[v] < fila[v]).mean()), 3)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,D9: contingencia y Spearman entre periodos
# ─────────────────────────────────────────────────────────────
# D9. Contingencia P1 (k=4) vs P3 sin 7584 (k=5) con márgenes,
# y correlación de Spearman entre periodos por tienda (global y
# por grupo de P1) para pct_promo y desc_por_ticket_promo.
# ─────────────────────────────────────────────────────────────
g_p1 = asig_p1.set_index("store_id")["grupo"].reindex(comunes)
etiq_p3 = pd.Series(sin7584["P3"]["etiquetas"][k3_sin],
                    index=sin7584["P3"]["sub"]["store_id"])
g_p3 = etiq_p3.reindex(comunes)

print(f"=== D9a. Contingencia grupo P1 (k=4) vs grupo P3 (k={k3_sin}), {len(comunes)} tiendas comunes ===")
cont = pd.crosstab(g_p1, g_p3, rownames=["grupo P1"], colnames=["grupo P3"])
cont.loc["total"] = cont.sum()
cont["total"] = cont.sum(axis=1)
display(cont)

print("=== D9b. Spearman P1 vs P3 por tienda: ¿se conserva el orden de las tiendas? ===")
piv = pdf_var.pivot(index="store_id", columns="periodo_prov",
                    values=["pct_promo", "desc_por_ticket_promo"])
piv.columns = [f"{v}_{p}" for v, p in piv.columns]
piv = piv.join(g_p1.rename("grupo_p1"), how="inner")

filas = []
for v in ["pct_promo", "desc_por_ticket_promo"]:
    rho, _ = spearmanr(piv[f"{v}_P1_estable"], piv[f"{v}_P3"])
    filas.append({"grupo_p1": "todas", "variable": v, "n": len(piv),
                  "spearman_p1_p3": round(float(rho), 3),
                  "mediana_cambio": round(float((piv[f"{v}_P3"] - piv[f"{v}_P1_estable"]).median()), 4)})
    for g, gg in piv.groupby("grupo_p1"):
        rho_g, _ = spearmanr(gg[f"{v}_P1_estable"], gg[f"{v}_P3"])
        filas.append({"grupo_p1": f"g{g}", "variable": v, "n": len(gg),
                      "spearman_p1_p3": round(float(rho_g), 3),
                      "mediana_cambio": round(float((gg[f"{v}_P3"] - gg[f"{v}_P1_estable"]).median()), 4)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,D10: perfil y pares de los 5 grupos de P3
# ─────────────────────────────────────────────────────────────
# D10. Perfil de los 5 grupos de P3 (sin la 7584, k=5):
# medianas y z de V_base y descriptivas, y contrastes por pares
# (Mann-Whitney con Holm + delta de Cliff) para ver si el grupo
# grande / central es distinguible.
# ─────────────────────────────────────────────────────────────
sub_p3 = sin7584["P3"]["sub"].copy()
sub_p3["grupo_p3"] = sin7584["P3"]["etiquetas"][k3_sin]
G3 = sorted(sub_p3["grupo_p3"].unique())

print(f"=== D10a. Perfil de los {len(G3)} grupos de P3 (k={k3_sin}, sin 7584) ===")
print("Tamaños:", sub_p3["grupo_p3"].value_counts().sort_index().to_dict())
med_p3 = sub_p3.groupby("grupo_p3")[V_PROF].median()
z_p3 = (med_p3 - sub_p3[V_PROF].median()) / sub_p3[V_PROF].std(ddof=1).replace(0, np.nan)
display(med_p3.round(3))
display(z_p3.round(2))

print("=== D10b. Pares de grupos P3 en V_base: Mann-Whitney (Holm) y delta de Cliff ===")
pares_idx3 = [(a, b) for i, a in enumerate(G3) for b in G3[i + 1:]]
filas = []
for v in V_BASE:
    vals = {g: sub_p3.loc[sub_p3["grupo_p3"] == g, v].values for g in G3}
    crudos = [mannwhitneyu(vals[a], vals[b], alternative="two-sided").pvalue
              for a, b in pares_idx3]
    ajustados = holm(crudos)
    for (a, b), p_adj in zip(pares_idx3, ajustados):
        filas.append({"variable": v, "a": a, "b": b, "par": f"g{a} vs g{b}",
                      "p_holm": round(float(p_adj), 6),
                      "cliff_delta": round(cliff_delta(vals[a], vals[b]), 3)})
pares_p3 = pd.DataFrame(filas)
display(pares_p3)

print("=== D10c. Distinguibilidad por grupo P3 (pares significativos con Holm) ===")
sig = pares_p3[pares_p3["p_holm"] < 0.05]
resumen = []
for g in G3:
    m = sig[(sig["a"] == g) | (sig["b"] == g)]
    resumen.append({"grupo_p3": g,
                    "n_tiendas": int((sub_p3["grupo_p3"] == g).sum()),
                    "pares_sig": len(m),
                    "min_abs_cliff_sig": (round(m["cliff_delta"].abs().min(), 3)
                                          if len(m) else None)})
display(pd.DataFrame(resumen))

# COMMAND ----------

# DBTITLE 1,Sección: respuesta a la promoción
# MAGIC %md
# MAGIC ## Respuesta de tickets y venta a la promoción (pendiente por tienda)
# MAGIC
# MAGIC Sobre `tacobueno.discounts.tienda_dia` con `is_partial_day = false` e `is_low_coverage_store = false`, solo tiendas con `en_universo = true` en `tacobueno.discounts.tienda_variables`. Python (pandas / statsmodels / scipy), celdas separadas, `random_state = 42`, sin crear ni modificar tablas. Todo por separado en P1_estable y P3.
# MAGIC
# MAGIC **Asignación de grupos:** P1 (k=4) para P1_estable (D1) y P3 sin 7584 (k=5) para P3 (D6).
# MAGIC
# MAGIC 1. E1: unidad semanal (semana ISO), solo semanas con 7 días completos.
# MAGIC 2. E2: regresión por tienda de log(tickets) sobre pct_promo con efectos fijos de mes y tendencia; repetir con log(venta_neta).
# MAGIC 3. E3: resumen por grupo (mediana, IC bootstrap, % positivas) y Kruskal-Wallis + epsilon².
# MAGIC 4. E4: placebo (pct_promo de la semana siguiente) y pct_promo rezagado.
# MAGIC 5. E5: variabilidad semanal de pct_promo y tiendas con desviación casi nula.
# MAGIC 6. E6: tabla grupo x periodo con evidencia débil si el IC incluye 0.

# COMMAND ----------

# DBTITLE 1,E1: unidad semanal
# ─────────────────────────────────────────────────────────────
# E1. Unidad semanal: tienda_dia -> tienda-semana (semana ISO,
# lunes), solo semanas con 7 días completos y tiendas del
# universo. Se une el grupo: P1 k=4 (D1) y P3 sin 7584 k=5 (D6).
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd

TBL_TD = "tacobueno.discounts.tienda_dia"
TBL_TV = "tacobueno.discounts.tienda_variables"

grupos_p1 = asig_p1.set_index("store_id")["grupo"].rename("grupo")
grupos_p3 = pd.Series(sin7584["P3"]["etiquetas"][k3_sin],
                      index=sin7584["P3"]["sub"]["store_id"]).rename("grupo")

print("=== E1. Agregación a tienda-semana (solo semanas de 7 días completos) ===")
semana_iso = {}
for periodo in ["P1_estable", "P3"]:
    sdf = spark.sql(f"""
        WITH uni AS (
            SELECT store_id
            FROM {TBL_TV}
            WHERE en_universo AND periodo_prov = '{periodo}'
        )
        SELECT td.store_id,
               TRUNC(td.fecha, 'WEEK')  AS semana,
               SUM(td.tickets)          AS tickets,
               SUM(td.tickets_promo)    AS tickets_promo,
               SUM(td.venta_neta)       AS venta_neta,
               COUNT(*)                 AS dias
        FROM {TBL_TD} td
        JOIN uni ON td.store_id = uni.store_id
        WHERE td.periodo_prov = '{periodo}'
          AND NOT td.is_partial_day
          AND NOT td.is_low_coverage_store
        GROUP BY td.store_id, TRUNC(td.fecha, 'WEEK')
    """).toPandas()
    sdf["semana"] = pd.to_datetime(sdf["semana"])
    sdf = sdf[sdf["dias"] == 7].copy()
    sdf["pct_promo"] = sdf["tickets_promo"] / sdf["tickets"]
    sdf["mes"] = sdf["semana"].dt.month
    sdf["periodo_prov"] = periodo
    sdf = sdf.join(grupos_p1 if periodo == "P1_estable" else grupos_p3,
                   on="store_id").dropna(subset=["grupo"])  # P3: sin 7584
    sdf["grupo"] = sdf["grupo"].astype(int)
    semana_iso[periodo] = sdf
    n_sem = sdf.groupby("store_id")["semana"].nunique()
    print(f"\n{periodo}: {sdf['store_id'].nunique()} tiendas, {len(sdf)} tienda-semanas | "
          f"semanas/tienda min-med-max = {n_sem.min()}/{int(n_sem.median())}/{n_sem.max()} | "
          f"pct_promo semanal {sdf['pct_promo'].min():.3f} ~ {sdf['pct_promo'].max():.3f}")
    print("  tiendas por grupo:", sdf.drop_duplicates("store_id")["grupo"].value_counts().sort_index().to_dict())

display(semana_iso["P1_estable"].head(5))

# COMMAND ----------

# DBTITLE 1,E2: modelo por tienda
# ─────────────────────────────────────────────────────────────
# E2. Modelo por tienda: OLS de log(y) sobre pct_promo con
# efectos fijos de mes y tendencia lineal dentro de la tienda.
# Se guardan pendiente, error estándar y número de semanas.
# Se repite con log(venta_neta).
# ─────────────────────────────────────────────────────────────
import statsmodels.formula.api as smf

MIN_SEMANAS = 12

def ajustar_tienda(g, objetivo):
    g = g.sort_values("semana").reset_index(drop=True)
    if len(g) < MIN_SEMANAS or g["pct_promo"].std(ddof=0) < 1e-8:
        return None
    d = pd.DataFrame({
        "y": np.log(g[objetivo].astype(float)),
        "pct_promo": g["pct_promo"].astype(float),
        "trend": np.arange(len(g), dtype=float),
        "mes": g["mes"].astype(int),
    })
    try:
        m = smf.ols("y ~ pct_promo + trend + C(mes)", data=d).fit()
    except Exception:
        return None
    return {"n_semanas": len(g),
            "pendiente": float(m.params["pct_promo"]),
            "se": float(m.bse["pct_promo"]),
            "p_valor": float(m.pvalues["pct_promo"]),
            "r2": float(m.rsquared)}

print("=== E2. Pendiente por tienda (OLS: log(y) ~ pct_promo + tendencia + FE mes) ===")
pendientes = {}
for periodo in ["P1_estable", "P3"]:
    for objetivo in ["tickets", "venta_neta"]:
        filas = []
        for sid, g in semana_iso[periodo].groupby("store_id"):
            r = ajustar_tienda(g, objetivo)
            base = {"store_id": sid, "grupo": int(g["grupo"].iloc[0]),
                    "n_semanas": int(len(g))}
            filas.append({**base, **(r if r else {"pendiente": np.nan, "se": np.nan,
                                                  "p_valor": np.nan, "r2": np.nan})})
        pendientes[(periodo, objetivo)] = pd.DataFrame(filas)
        d = pendientes[(periodo, objetivo)]
        ok = d["pendiente"].notna()
        print(f"{periodo} / {objetivo}: {ok.sum()} ajustadas, {(~ok).sum()} no estimables "
              f"(<{MIN_SEMANAS} semanas o pct_promo constante) | "
              f"pendiente mediana {d['pendiente'].median():.4f}")

display(pendientes[("P1_estable", "tickets")].head(5))

# COMMAND ----------

# DBTITLE 1,E3: resumen por grupo
# ─────────────────────────────────────────────────────────────
# E3. Resumen por grupo: mediana de pendientes, IC bootstrap
# 95% sobre tiendas (1000 remuestreos), % de pendientes
# positivas; Kruskal-Wallis entre grupos + epsilon cuadrado.
# ─────────────────────────────────────────────────────────────
from scipy.stats import kruskal

rng = np.random.default_rng(42)
N_BOOT = 1000

def epsilon2_kr(series_grupos):
    gs = [s for s in series_grupos if len(s) > 1]
    H, p = kruskal(*gs)
    n = sum(len(s) for s in gs)
    k = len(gs)
    return H, p, (H - k + 1) / (n - k)

print("=== E3. Pendiente mediana por grupo (IC bootstrap 95% sobre tiendas) ===")
resumen_grupos = {}
for periodo in ["P1_estable", "P3"]:
    for objetivo in ["tickets", "venta_neta"]:
        d = pendientes[(periodo, objetivo)].dropna(subset=["pendiente"])
        filas = []
        for g, gg in d.groupby("grupo"):
            s = gg["pendiente"].values
            boots = np.median(rng.choice(s, size=(N_BOOT, len(s)), replace=True), axis=1)
            lo, hi = np.percentile(boots, [2.5, 97.5])
            filas.append({"grupo": g, "n_tiendas": len(s),
                          "pendiente_mediana": round(float(np.median(s)), 4),
                          "ic_boot_lo": round(float(lo), 4),
                          "ic_boot_hi": round(float(hi), 4),
                          "pct_positiva": round(float((s > 0).mean()), 3)})
        resumen_grupos[(periodo, objetivo)] = pd.DataFrame(filas)
        H, p, e2 = epsilon2_kr([gg["pendiente"].values for _, gg in d.groupby("grupo")])
        print(f"\n{periodo} / {objetivo}: Kruskal-Wallis H={H:.2f}, p={p:.3g}, epsilon2={e2:.4f}")
        display(resumen_grupos[(periodo, objetivo)])

# COMMAND ----------

# DBTITLE 1,E4: placebo y rezagado
# ─────────────────────────────────────────────────────────────
# E4. Dirección inversa: placebo con pct_promo de la semana
# SIGUIENTE como predictor de tickets de esta semana, y pct_promo
# REZAGADO (semana previa). Si el placebo también es
# significativo, la relación no es una respuesta a la promoción.
# ─────────────────────────────────────────────────────────────
def ajustar_variante(g, objetivo, variante):
    g = g.sort_values("semana").reset_index(drop=True)
    d = pd.DataFrame({
        "y": np.log(g[objetivo].astype(float)),
        "pct_promo": g["pct_promo"].astype(float),
        "trend": np.arange(len(g), dtype=float),
        "mes": g["mes"].astype(int),
    })
    if variante == "placebo":
        d["pred"] = d["pct_promo"].shift(-1)  # semana siguiente
    elif variante == "lag":
        d["pred"] = d["pct_promo"].shift(1)   # semana previa
    else:
        d["pred"] = d["pct_promo"]             # contemporáneo
    d = d.dropna(subset=["pred"])
    if len(d) < MIN_SEMANAS or d["pred"].std(ddof=0) < 1e-8:
        return None
    try:
        m = smf.ols("y ~ pred + trend + C(mes)", data=d).fit()
    except Exception:
        return None
    return {"pendiente": float(m.params["pred"]),
            "p_valor": float(m.pvalues["pred"])}

print("=== E4. Contemporáneo vs placebo (semana siguiente) vs rezagado (semana previa) ===")
variantes = {}
for periodo in ["P1_estable", "P3"]:
    for objetivo in ["tickets", "venta_neta"]:
        for variante in ["contemp", "placebo", "lag"]:
            filas = []
            for sid, g in semana_iso[periodo].groupby("store_id"):
                r = ajustar_variante(g, objetivo, variante)
                if r:
                    filas.append({"store_id": sid, "grupo": int(g["grupo"].iloc[0]), **r})
            variantes[(periodo, objetivo, variante)] = pd.DataFrame(filas)

filas = []
for periodo in ["P1_estable", "P3"]:
    for objetivo in ["tickets", "venta_neta"]:
        for g in sorted(variantes[(periodo, objetivo, "contemp")]["grupo"].unique()):
            fila = {"periodo_prov": periodo, "objetivo": objetivo, "grupo": g}
            for variante in ["contemp", "placebo", "lag"]:
                dd = variantes[(periodo, objetivo, variante)]
                dd = dd[dd["grupo"] == g].dropna(subset=["pendiente"])
                fila[f"med_{variante}"] = round(float(dd["pendiente"].median()), 4)
                fila[f"pct_sig_pos_{variante}"] = round(
                    float(((dd["pendiente"] > 0) & (dd["p_valor"] < 0.05)).mean()), 3)
            filas.append(fila)
display(pd.DataFrame(filas))

print("Si 'placebo' muestra % significativo positivo parecido a 'contemp', la asociación NO es una respuesta a la promoción.")

# COMMAND ----------

# DBTITLE 1,E5: variabilidad semanal
# ─────────────────────────────────────────────────────────────
# E5. Variabilidad semanal de pct_promo por tienda: cuántas
# semanas tienen rango útil y lista de tiendas con desviación
# casi nula (pendiente no estimable).
# ─────────────────────────────────────────────────────────────
print("=== E5. Desviación estándar semanal de pct_promo por tienda ===")
SD_MIN = 0.005  # 0.5 puntos porcentuales: por debajo, desviación casi nula
tiendas_sd_nula = {}
for periodo in ["P1_estable", "P3"]:
    sd_sem = (semana_iso[periodo]
              .groupby("store_id")
              .agg(sd_pct_promo=("pct_promo", "std"),
                   n_semanas=("semana", "nunique"),
                   grupo=("grupo", "first")))
    sd_sem["estimable"] = sd_sem["sd_pct_promo"] >= SD_MIN
    tiendas_sd_nula[periodo] = sd_sem[~sd_sem["estimable"]].copy()
    pct = np.percentile(sd_sem["sd_pct_promo"].dropna(), [10, 25, 50, 75, 90])
    print(f"\n{periodo}: percentiles sd_pct_promo (p10-p90) = {pct.round(4).tolist()} | "
          f"tiendas con sd < {SD_MIN}: {len(tiendas_sd_nula[periodo])} de {len(sd_sem)}")
    if len(tiendas_sd_nula[periodo]):
        display(tiendas_sd_nula[periodo].round(4))

# COMMAND ----------

# DBTITLE 1,E6: tabla resultado
# ─────────────────────────────────────────────────────────────
# E6. Resultado: tabla grupo x periodo con pendiente mediana,
# IC bootstrap 95%, n de tiendas y marca de evidencia débil si
# el intervalo incluye 0. Se excluye del conteo a las tiendas
# con sd casi nula (E5), cuya pendiente no es estimable.
# ─────────────────────────────────────────────────────────────
print("=== E6. Pendiente mediana de pct_promo sobre log(tickets) / log(venta_neta) ===")
for objetivo in ["tickets", "venta_neta"]:
    filas = []
    for periodo in ["P1_estable", "P3"]:
        t = resumen_grupos[(periodo, objetivo)].copy()
        t["periodo_prov"] = periodo
        t["evidencia"] = np.where((t["ic_boot_lo"] <= 0) & (t["ic_boot_hi"] >= 0),
                                  "débil (IC incluye 0)", "sostenida")
        filas.append(t)
    tabla = pd.concat(filas, ignore_index=True)[
        ["periodo_prov", "grupo", "n_tiendas", "pendiente_mediana",
         "ic_boot_lo", "ic_boot_hi", "pct_positiva", "evidencia"]]
    print(f"\n--- objetivo: {objetivo} ---")
    display(tabla)

# COMMAND ----------

# DBTITLE 1,Sección: sensibilidad y robustez
# MAGIC %md
# MAGIC ## Sensibilidad y robustez del modelo de respuesta (F1-F4)
# MAGIC
# MAGIC Sobre `tacobueno.discounts.tienda_dia` (días completos, `en_universo = true`), mismos grupos que la sección E (P1 k=4, P3 sin 7584 k=5). Solo lectura, Python (pandas / statsmodels / scipy), `random_state = 42`, por separado en P1_estable y P3.
# MAGIC
# MAGIC 1. F1: sensibilidad al denominador: (a) monto_desc_total diario, (b) pct_promo con tickets de la semana previa, (c) log(tickets_promo) como predictores.
# MAGIC 2. F2: efecto por 1 desviación estándar de pct_promo semanal (dentro de tienda) con IC bootstrap por grupo.
# MAGIC 3. F3: control de eventos con efectos fijos de semana ISO comunes a todas las tiendas.
# MAGIC 4. F4: potencia: error estándar mediano por tienda y por grupo, y efecto mínimo detectable (2.8 x EE) en log(venta_neta).

# COMMAND ----------

# DBTITLE 1,F1: sensibilidad al denominador
# ─────────────────────────────────────────────────────────────
# F1. Sensibilidad al denominador: se repite el modelo de
# log(tickets) con (a) monto_desc_total promedio diario de la
# semana, (b) pct_promo con tickets de la semana ANTERIOR como
# denominador, y (c) log(tickets_promo) como predictor. Se
# compara signo y magnitud (efecto por 1 DE del predictor)
# contra el modelo base, por periodo y grupo.
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

print("=== F1. Predictores alternativos de log(tickets) ===")
monto_sem = {}
for periodo in ["P1_estable", "P3"]:
    mdf = spark.sql(f"""
        WITH uni AS (
            SELECT store_id FROM tacobueno.discounts.tienda_variables
            WHERE en_universo AND periodo_prov = '{periodo}'
        )
        SELECT td.store_id,
               TRUNC(td.fecha, 'WEEK')  AS semana,
               SUM(td.monto_desc_total)  AS monto_desc_total,
               COUNT(*)                  AS dias
        FROM tacobueno.discounts.tienda_dia td
        JOIN uni ON td.store_id = uni.store_id
        WHERE td.periodo_prov = '{periodo}'
          AND NOT td.is_partial_day
          AND NOT td.is_low_coverage_store
        GROUP BY td.store_id, TRUNC(td.fecha, 'WEEK')
    """).toPandas()
    mdf["semana"] = pd.to_datetime(mdf["semana"])
    monto_sem[periodo] = mdf[mdf["dias"] == 7]

semana_vars = {}
for periodo in ["P1_estable", "P3"]:
    s = semana_iso[periodo].merge(
        monto_sem[periodo][["store_id", "semana", "monto_desc_total"]],
        on=["store_id", "semana"], how="left")
    s = s.sort_values(["store_id", "semana"]).reset_index(drop=True)
    s["monto_desc_dia"] = s["monto_desc_total"].astype(float) / 7.0
    s["tickets_prev"] = s.groupby("store_id")["tickets"].shift(1)
    s["pct_promo_den_prev"] = s["tickets_promo"] / s["tickets_prev"]
    s["log_tickets_promo"] = np.log(s["tickets_promo"].astype(float))
    semana_vars[periodo] = s

def ajustar_f1(g, pred_col):
    g = g.sort_values("semana").reset_index(drop=True)
    d = pd.DataFrame({
        "y": np.log(g["tickets"].astype(float)),
        "pred": g[pred_col].astype(float),
        "trend": np.arange(len(g), dtype=float),
        "mes": g["mes"].astype(int)})
    d = d.dropna(subset=["pred"])
    if len(d) < MIN_SEMANAS or d["pred"].std(ddof=0) < 1e-8:
        return None
    try:
        m = smf.ols("y ~ pred + trend + C(mes)", data=d).fit()
    except Exception:
        return None
    return float(m.params["pred"])

PREDICTORES = {"base: pct_promo": "pct_promo",
               "a) monto_desc diario": "monto_desc_dia",
               "b) pct_promo den. previo": "pct_promo_den_prev",
               "c) log(tickets_promo)": "log_tickets_promo"}

filas = []
for periodo in ["P1_estable", "P3"]:
    for nombre, col in PREDICTORES.items():
        res = []
        for sid, g in semana_vars[periodo].groupby("store_id"):
            b = ajustar_f1(g, col)
            sd_pred = g[col].astype(float).std(ddof=1)
            if b is None or pd.isna(sd_pred) or sd_pred == 0:
                continue
            res.append({"grupo": int(g["grupo"].iloc[0]),
                        "pendiente": b, "efecto_1sd": b * sd_pred})
        rdf = pd.DataFrame(res)
        for g, gg in rdf.groupby("grupo"):
            filas.append({"periodo_prov": periodo, "predictor": nombre, "grupo": g,
                          "n": len(gg),
                          "pendiente_mediana": round(float(gg["pendiente"].median()), 4),
                          "pct_positiva": round(float((gg["pendiente"] > 0).mean()), 3),
                          "efecto_1sd_mediana": round(float(gg["efecto_1sd"].median()), 4)})
display(pd.DataFrame(filas))

print("El 'efecto por 1 DE' hace comparables las magnitudes entre predictores con distintas unidades.")

# COMMAND ----------

# DBTITLE 1,F2: efecto por 1 DE
# ─────────────────────────────────────────────────────────────
# F2. Efecto por 1 desviación estándar de pct_promo semanal
# (dentro de cada tienda) sobre log(tickets) y log(venta_neta),
# con IC bootstrap 95% por grupo (1000 remuestreos de tiendas).
# ─────────────────────────────────────────────────────────────
rng = np.random.default_rng(42)

print("=== F2. Efecto por 1 DE de pct_promo semanal (dentro de tienda) ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    sd_sem = (semana_iso[periodo].groupby("store_id")["pct_promo"].std(ddof=1)
              .rename("sd_promo"))
    for objetivo in ["tickets", "venta_neta"]:
        d = (pendientes[(periodo, objetivo)]
             .dropna(subset=["pendiente"])
             .join(sd_sem, on="store_id"))
        d["efecto_1sd"] = d["pendiente"] * d["sd_promo"]
        for g, gg in d.groupby("grupo"):
            s = gg["efecto_1sd"].values
            boots = np.median(rng.choice(s, size=(1000, len(s)), replace=True), axis=1)
            lo, hi = np.percentile(boots, [2.5, 97.5])
            filas.append({"periodo_prov": periodo, "objetivo": objetivo, "grupo": g,
                          "n": len(s),
                          "efecto_1sd_mediana": round(float(np.median(s)), 4),
                          "ic_boot_lo": round(float(lo), 4),
                          "ic_boot_hi": round(float(hi), 4),
                          "incluye_0": bool(lo <= 0 <= hi)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,F3: control de eventos
# ─────────────────────────────────────────────────────────────
# F3. Control de eventos: modelo AGRUPADO (todas las tiendas
# del periodo) con efectos fijos de tienda y, alternativamente,
# tendencia + FE de mes (análogo base) o FE de semana ISO común
# a todas las tiendas (captura festivos y eventos nacionales).
# Se reporta cuánto cambia la pendiente de tickets, por periodo
# y por grupo (interacción).
# ─────────────────────────────────────────────────────────────
print("=== F3. Control de eventos (FE de semana ISO común) ===")
filas = []
res_f3 = {}
for periodo in ["P1_estable", "P3"]:
    s = semana_vars[periodo].copy()
    s["log_tickets"] = np.log(s["tickets"].astype(float))
    s["semana_f"] = s["semana"].dt.strftime("%Y-%m-%d")
    s["mes_f"] = s["mes"].astype(str)
    orden = {sem: float(i) for i, sem in enumerate(sorted(s["semana"].unique()))}
    s["trend"] = s["semana"].map(orden)

    m_mes = smf.ols("log_tickets ~ pct_promo + C(store_id) + trend + C(mes_f)", data=s).fit()
    m_sem = smf.ols("log_tickets ~ pct_promo + C(store_id) + C(semana_f)", data=s).fit()
    mediana_e2 = pendientes[(periodo, "tickets")]["pendiente"].median()
    filas.append({"periodo_prov": periodo,
                  "pend_FE_mes": round(float(m_mes.params["pct_promo"]), 4),
                  "pend_FE_semana": round(float(m_sem.params["pct_promo"]), 4),
                  "cambio_pct": round(100 * (float(m_sem.params["pct_promo"]) /
                                        float(m_mes.params["pct_promo"]) - 1), 1),
                  "mediana_por_tienda_E2": round(float(mediana_e2), 4)})
    res_f3[periodo] = s
display(pd.DataFrame(filas))

print("\nPendiente por grupo con FE tienda + FE semana común (interacción pct_promo x grupo):")
filas = []
for periodo, s in res_f3.items():
    # interacción sin C(grupo) como efecto principal (redundante con C(store_id))
    m_g = smf.ols("log_tickets ~ C(store_id) + C(semana_f) + pct_promo:C(grupo)", data=s).fit()
    pend = {}
    for name in m_g.params.index:
        if name.startswith("pct_promo:C(grupo)"):
            gnum = int("".join(ch for ch in name.split("[")[-1] if ch.isdigit()))
            pend[gnum] = float(m_g.params[name])
    for g in sorted(pend):
        filas.append({"periodo_prov": periodo, "grupo": g,
                      "pendiente_FE_semana": round(pend[g], 4)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,F4: potencia y MDD
# ─────────────────────────────────────────────────────────────
# F4. Potencia: error estándar mediano de la pendiente por
# tienda y por grupo, y efecto mínimo detectable aproximado
# (2.8 x EE, ~80% de potencia con alfa = 0.05) en
# log(venta_neta), comparado con la pendiente típica.
# ─────────────────────────────────────────────────────────────
print("=== F4. Potencia: EE mediano de la pendiente y efecto mínimo detectable ===")
for periodo in ["P1_estable", "P3"]:
    for objetivo in ["tickets", "venta_neta"]:
        d = pendientes[(periodo, objetivo)].dropna(subset=["se"])
        print(f"{periodo} / {objetivo}: EE por tienda -> mediana {d['se'].median():.4f} "
              f"(p25 {d['se'].quantile(0.25):.4f}, p75 {d['se'].quantile(0.75):.4f})")

filas = []
for periodo in ["P1_estable", "P3"]:
    d = pendientes[(periodo, "venta_neta")].dropna(subset=["se"])
    for g, gg in d.groupby("grupo"):
        ee = float(gg["se"].median())
        mdd = 2.8 * ee
        pend_abs = float(gg["pendiente"].abs().median())
        filas.append({"periodo_prov": periodo, "grupo": g, "n": len(gg),
                      "ee_mediano": round(ee, 4),
                      "mdd_2.8ee_log": round(mdd, 4),
                      "mdd_2.8ee_pct": round(100 * (np.exp(mdd) - 1), 1),
                      "mediana_abs_pendiente": round(pend_abs, 4),
                      "detecta_efecto_tipico": bool(pend_abs >= mdd)})
display(pd.DataFrame(filas))
print("'mdd_2.8ee_pct' es el cambio mínimo detectable en venta_neta (en %) por tienda;")
print("si mediana_abs_pendiente < mdd, el diseño por tienda no puede detectar el efecto típico.")

# COMMAND ----------

# DBTITLE 1,Sección: modelo agrupado con errores agrupados
# MAGIC %md
# MAGIC ## Modelo agrupado con errores agrupados por tienda (G1-G4)
# MAGIC
# MAGIC Sobre `tacobueno.discounts.tienda_dia` vía tienda-semana (semanas de 7 días completos), mismos grupos que la sección E. Solo lectura, Python (statsmodels, `cov_type = "cluster"` por tienda).
# MAGIC
# MAGIC 1. G1: pooled por periodo con FE de tienda y SIN efectos de semana (tickets y venta_neta), comparado con las especificaciones de F3 para separar el efecto del estimador del de los efectos de semana.
# MAGIC 2. G2: pooled de log(venta_neta) con FE tienda + FE semana ISO, pendiente por grupo con IC y efecto por 1 DE.
# MAGIC 3. G3: el modelo de F3 (tickets) con IC por grupo (errores agrupados).
# MAGIC 4. G4: efecto mínimo detectable (2.8 x EE) del modelo agrupado en log(venta_neta), por periodo y grupo.

# COMMAND ----------

# DBTITLE 1,G1: pooled sin efectos de semana
# ─────────────────────────────────────────────────────────────
# G1. Modelo agrupado por periodo con FE de tienda y SIN
# efectos de semana: pendiente de log(tickets) y
# log(venta_neta) sobre pct_promo, con EE agrupados por tienda.
# Se incluyen también las especificaciones de F3 (tendencia +
# FE mes, y FE semana) para separar el efecto del estimador
# (pooling / errores agrupados) del de los efectos de semana.
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

def ols_cluster(formula, data):
    return smf.ols(formula, data=data).fit(
        cov_type="cluster", cov_kwds={"groups": data["store_id"]})

print("=== G1. Pooled con FE tienda, EE agrupados por tienda ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    s = semana_vars[periodo].copy()
    orden = {sem: float(i) for i, sem in enumerate(sorted(s["semana"].unique()))}
    s["semana_f"] = s["semana"].dt.strftime("%Y-%m-%d")
    s["mes_f"] = s["mes"].astype(str)
    s["trend"] = s["semana"].map(orden)
    for objetivo in ["tickets", "venta_neta"]:
        s["log_y"] = np.log(s[objetivo].astype(float))
        specs = {
            "FE tienda (sin semana)": "log_y ~ pct_promo + C(store_id)",
            "FE tienda + tend + FE mes (F3 base)":
                "log_y ~ pct_promo + C(store_id) + trend + C(mes_f)",
            "FE tienda + FE semana (F3)":
                "log_y ~ pct_promo + C(store_id) + C(semana_f)",
        }
        for nombre, formula in specs.items():
            m = ols_cluster(formula, s)
            b = float(m.params["pct_promo"])
            se = float(m.bse["pct_promo"])
            filas.append({"periodo_prov": periodo, "objetivo": objetivo, "espec": nombre,
                          "pendiente": round(b, 4), "ee_cluster": round(se, 4),
                          "ic95_lo": round(b - 1.96 * se, 4),
                          "ic95_hi": round(b + 1.96 * se, 4),
                          "p_valor": round(float(m.pvalues["pct_promo"]), 4)})
display(pd.DataFrame(filas))
print("La pendiente no cambia entre F3 y G1 (mismo OLS); lo que cambia son los EE (agrupados por tienda).")

# COMMAND ----------

# DBTITLE 1,G2: venta_neta por grupo con IC
# ─────────────────────────────────────────────────────────────
# G2. Pooled de log(venta_neta) CON FE de tienda + FE de
# semana ISO común: pendiente por grupo (interacción
# pct_promo x grupo) con EE agrupados por tienda. Se reporta
# el efecto por 1 DE (sd semanal de pct_promo dentro de
# tienda, mediana del grupo).
# ─────────────────────────────────────────────────────────────
print("=== G2. venta_neta: pendiente por grupo (FE tienda + FE semana), EE agrupados ===")

def pendientes_por_grupo(formula, s):
    m = smf.ols(formula, data=s).fit(
        cov_type="cluster", cov_kwds={"groups": s["store_id"]})
    out = {}
    for name in m.params.index:
        if name.startswith("pct_promo:C(grupo)"):
            g = int("".join(ch for ch in name.split("[")[-1] if ch.isdigit()))
            out[g] = {"pendiente": float(m.params[name]),
                      "se": float(m.bse[name]),
                      "p_valor": float(m.pvalues[name])}
    return m, out

def sd_grupo_mediana(periodo):
    sd_sem = (semana_iso[periodo].groupby("store_id")["pct_promo"].std(ddof=1)
              .rename("sd_promo"))
    grupos = (semana_iso[periodo].drop_duplicates("store_id")
              .set_index("store_id")["grupo"])
    return (sd_sem.to_frame().join(grupos).groupby("grupo")["sd_promo"].median())

res_g2 = {}
filas = []
for periodo in ["P1_estable", "P3"]:
    s = semana_vars[periodo].copy()
    s["log_venta"] = np.log(s["venta_neta"].astype(float))
    s["semana_f"] = s["semana"].dt.strftime("%Y-%m-%d")
    m, pend = pendientes_por_grupo(
        "log_venta ~ C(store_id) + C(semana_f) + pct_promo:C(grupo)", s)
    sd_g = sd_grupo_mediana(periodo)
    res_g2[periodo] = (pend, sd_g)
    for g in sorted(pend):
        b, se, p = pend[g]["pendiente"], pend[g]["se"], pend[g]["p_valor"]
        sdg = float(sd_g.loc[g])
        filas.append({"periodo_prov": periodo, "grupo": g,
                      "pendiente": round(b, 4), "ee_cluster": round(se, 4),
                      "ic95_lo": round(b - 1.96 * se, 4),
                      "ic95_hi": round(b + 1.96 * se, 4),
                      "p_valor": round(p, 4),
                      "sd_pct_promo_grupo": round(sdg, 4),
                      "efecto_1sd": round(b * sdg, 4)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,G3: tickets por grupo con IC
# ─────────────────────────────────────────────────────────────
# G3. Modelo de F3 (log(tickets), FE tienda + FE semana ISO
# común, interacción pct_promo x grupo) con IC95 por grupo
# usando EE agrupados por tienda, en P1 y P3.
# ─────────────────────────────────────────────────────────────
print("=== G3. tickets: pendiente por grupo (FE tienda + FE semana), EE agrupados ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    s = semana_vars[periodo].copy()
    s["log_tickets"] = np.log(s["tickets"].astype(float))
    s["semana_f"] = s["semana"].dt.strftime("%Y-%m-%d")
    m, pend = pendientes_por_grupo(
        "log_tickets ~ C(store_id) + C(semana_f) + pct_promo:C(grupo)", s)
    sd_g = sd_grupo_mediana(periodo)
    for g in sorted(pend):
        b, se, p = pend[g]["pendiente"], pend[g]["se"], pend[g]["p_valor"]
        sdg = float(sd_g.loc[g])
        filas.append({"periodo_prov": periodo, "grupo": g,
                      "pendiente": round(b, 4), "ee_cluster": round(se, 4),
                      "ic95_lo": round(b - 1.96 * se, 4),
                      "ic95_hi": round(b + 1.96 * se, 4),
                      "p_valor": round(p, 4),
                      "efecto_1sd": round(b * sdg, 4)})
display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,G4: MDD del modelo agrupado
# ─────────────────────────────────────────────────────────────
# G4. Efecto mínimo detectable del modelo AGRUPADO en
# log(venta_neta): 2.8 x EE agrupado de la pendiente por
# grupo (G2), por periodo y grupo, comparado con el efecto
# por 1 DE.
# ─────────────────────────────────────────────────────────────
print("=== G4. MDD del modelo agrupado en log(venta_neta) (2.8 x EE cluster) ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    pend, sd_g = res_g2[periodo]
    for g in sorted(pend):
        se = pend[g]["se"]
        b = pend[g]["pendiente"]
        mdd = 2.8 * se
        sdg = float(sd_g.loc[g])
        ef1sd = b * sdg
        filas.append({"periodo_prov": periodo, "grupo": g,
                      "ee_cluster": round(se, 4),
                      "mdd_2.8ee_log": round(mdd, 4),
                      "mdd_2.8ee_pct": round(100 * (np.exp(mdd) - 1), 1),
                      "efecto_1sd": round(ef1sd, 4),
                      "detecta_1sd": bool(abs(ef1sd) >= mdd)})
display(pd.DataFrame(filas))
print("'detecta_1sd' compara el efecto esperado por 1 DE de promo contra el MDD del modelo agrupado.")

# COMMAND ----------

# DBTITLE 1,Sección: canales (H1-H7)
# MAGIC %md
# MAGIC ## Canales (H1-H7)
# MAGIC
# MAGIC Sobre `tacobueno.discounts.tienda_dia_canal` (universo `en_universo = true` en `tienda_variables`, días completos validados contra `tienda_dia`), mismos grupos que la sección E (P1 k=4, P3 sin 7584 k=5). Solo lectura, Python (pandas / statsmodels / scipy), `random_state = 42`, sin crear ni modificar tablas. Todo por separado en P1_estable y P3, sin comparar niveles de canal entre periodos.
# MAGIC
# MAGIC 1. H1: perfil por canal: tickets, participación, tiendas, ticket mediano, pct_promo, descuento por ticket promo, venta_neta por ticket; evidencia débil si < 30 tiendas o < 2,000 tickets promo.
# MAGIC 2. H2: uso de promoción dentro de tienda: pct_promo del canal contra el promedio ponderado de la tienda (IC bootstrap por tienda).
# MAGIC 3. H3: paradoja de Simpson: pct_promo por canal agrupado vs dentro de tienda.
# MAGIC 4. H4: reacción por canal (tienda-canal-semana) con FE tienda + FE semana ISO y EE agrupados por tienda; efecto por 1 DE, IC y MDD.
# MAGIC 5. H5: pct_promo por grupo x canal y persistencia de las diferencias entre grupos.
# MAGIC 6. H6: canal desconocido `"3"` en P1 (via `ventas_clean`, `pop = '3'`): tiendas, días, horas y mezcla de productos.
# MAGIC 7. H7: estabilidad de digital_propio y salón dentro de cada periodo.

# COMMAND ----------

# DBTITLE 1,H0: carga tienda_dia_canal
# ─────────────────────────────────────────────────────────────
# H0. Carga de tacobueno.discounts.tienda_dia_canal por periodo:
# universo (en_universo) y días completos (validados contra
# tienda_dia), con el grupo de la sección E unido por tienda.
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd

TBL_TDC = "tacobueno.discounts.tienda_dia_canal"

print("=== H0. Carga de tienda_dia_canal (días completos, universo) ===")
canal_dia = {}
for periodo in ["P1_estable", "P3"]:
    cdf = spark.sql(f"""
        WITH uni AS (
            SELECT store_id FROM tacobueno.discounts.tienda_variables
            WHERE en_universo AND periodo_prov = '{periodo}'
        ),
        dias AS (
            SELECT store_id, fecha FROM tacobueno.discounts.tienda_dia
            WHERE periodo_prov = '{periodo}'
              AND NOT is_partial_day AND NOT is_low_coverage_store
        )
        SELECT c.store_id, c.fecha, c.canal_grupo, c.anio_mes,
               c.tickets, c.tickets_promo, c.t_sin_ecuacion,
               c.monto_desc_total, c.venta_neta, c.n_items, c.ticket_mediano
        FROM {TBL_TDC} c
        JOIN uni  ON c.store_id = uni.store_id
        JOIN dias ON c.store_id = dias.store_id AND c.fecha = dias.fecha
        WHERE c.periodo_prov = '{periodo}'
    """).toPandas()
    cdf["fecha"] = pd.to_datetime(cdf["fecha"])
    for col in ["monto_desc_total", "venta_neta", "ticket_mediano"]:
        cdf[col] = cdf[col].astype(float)
    gmap = grupos_p1 if periodo == "P1_estable" else grupos_p3
    cdf = cdf.join(gmap, on="store_id").dropna(subset=["grupo"]).copy()
    cdf["grupo"] = cdf["grupo"].astype(int)
    canal_dia[periodo] = cdf
    print(f"{periodo}: {len(cdf):,} filas tienda-día-canal, "
          f"{cdf['store_id'].nunique()} tiendas, {cdf['fecha'].nunique()} días | "
          f"canales: {sorted(cdf['canal_grupo'].unique())}")

# COMMAND ----------

# DBTITLE 1,H1: perfil por canal
# ─────────────────────────────────────────────────────────────
# H1. Tabla por canal_grupo y periodo: tickets, participación,
# tiendas con el canal, ticket mediano, pct_promo,
# monto_desc_total por ticket promo y venta_neta por ticket.
# Evidencia débil: < 30 tiendas o < 2,000 tickets promo.
# ─────────────────────────────────────────────────────────────
print("=== H1. Perfil por canal (universo, días completos) ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo]
    total_tickets = d["tickets"].sum()
    for canal, dc in d.groupby("canal_grupo"):
        t = int(dc["tickets"].sum())
        t_promo = int(dc["tickets_promo"].sum())
        n_tiendas = dc["store_id"].nunique()
        filas.append({"periodo_prov": periodo, "canal_grupo": canal,
                      "tickets": t,
                      "participacion": round(t / total_tickets, 4),
                      "tiendas": n_tiendas,
                      "ticket_mediano_mediana": round(float(dc["ticket_mediano"].median()), 2),
                      "pct_promo": round(t_promo / t, 4),
                      "desc_por_ticket_promo": round(float(dc["monto_desc_total"].sum() / t_promo), 2),
                      "venta_neta_por_ticket": round(float(dc["venta_neta"].sum() / t), 2),
                      "evidencia_debil": bool(n_tiendas < 30 or t_promo < 2000)})
tabla_h1 = pd.DataFrame(filas)
for periodo in ["P1_estable", "P3"]:
    print(f"\n--- {periodo} ---")
    display(tabla_h1[tabla_h1["periodo_prov"] == periodo].drop(columns="periodo_prov"))
print("evidencia_debil = menos de 30 tiendas o menos de 2,000 tickets promo en el periodo.")

# COMMAND ----------

# DBTITLE 1,H2: promo dentro de tienda
# ─────────────────────────────────────────────────────────────
# H2. Uso de promoción dentro de tienda: para cada tienda con
# al menos 2 canales con datos suficientes (>= 30 días y
# >= 100 tickets), diferencia entre el pct_promo del canal y el
# promedio ponderado de la tienda. Resumen por canal: mediana,
# IC bootstrap 95% por tienda (1,000 remuestreos) y % positiva.
# ─────────────────────────────────────────────────────────────
DIAS_CANAL_MIN = 30
TICKETS_CANAL_MIN = 100
rng = np.random.default_rng(42)

print("=== H2. pct_promo del canal vs promedio ponderado de la tienda ===")
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo]
    tc = (d.groupby(["store_id", "canal_grupo"])
          .agg(tickets=("tickets", "sum"), tickets_promo=("tickets_promo", "sum"),
               dias=("fecha", "nunique")).reset_index())
    tc["pct_promo_canal"] = tc["tickets_promo"] / tc["tickets"]
    tt = d.groupby("store_id")[["tickets", "tickets_promo"]].sum()
    tt["pct_promo_tienda"] = tt["tickets_promo"] / tt["tickets"]
    tc = tc.merge(tt[["pct_promo_tienda"]], left_on="store_id", right_index=True)
    tc["suficiente"] = ((tc["dias"] >= DIAS_CANAL_MIN) &
                       (tc["tickets"] >= TICKETS_CANAL_MIN))
    n_suf = tc[tc["suficiente"]].groupby("store_id")["canal_grupo"].nunique()
    tiendas_ok = n_suf[n_suf >= 2].index
    tc = tc[tc["suficiente"] & tc["store_id"].isin(tiendas_ok)].copy()
    tc["dif"] = tc["pct_promo_canal"] - tc["pct_promo_tienda"]
    filas = []
    for canal, dc in tc.groupby("canal_grupo"):
        s = dc["dif"].values
        if len(s) < 5:
            continue
        boots = np.median(rng.choice(s, size=(1000, len(s)), replace=True), axis=1)
        lo, hi = np.percentile(boots, [2.5, 97.5])
        filas.append({"canal_grupo": canal, "n_tiendas": len(s),
                      "dif_mediana": round(float(np.median(s)), 4),
                      "ic_boot_lo": round(float(lo), 4),
                      "ic_boot_hi": round(float(hi), 4),
                      "pct_dif_positiva": round(float((s > 0).mean()), 3)})
    print(f"\n--- {periodo} (tiendas con >= 2 canales suficientes: {len(tiendas_ok)}) ---")
    display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,H3: paradoja de Simpson
# ─────────────────────────────────────────────────────────────
# H3. Paradoja de Simpson: pct_promo por canal AGRUPADO
# (tickets de todas las tiendas) contra el mismo cálculo DENTRO
# de tienda (mediana del pct_promo tienda-canal). Indica si el
# orden de canales cambia entre ambas vistas.
# ─────────────────────────────────────────────────────────────
print("=== H3. pct_promo por canal: agrupado vs dentro de tienda ===")
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo]
    tc = (d.groupby(["store_id", "canal_grupo"])
          .agg(tickets=("tickets", "sum"), tickets_promo=("tickets_promo", "sum"))
          .reset_index())
    tc["pct_promo"] = tc["tickets_promo"] / tc["tickets"]
    sums = tc.groupby("canal_grupo")[["tickets", "tickets_promo"]].sum()
    agrupado = (sums["tickets_promo"] / sums["tickets"]).rename("pct_promo_agrupado")
    dentro = tc.groupby("canal_grupo")["pct_promo"].median().rename("pct_promo_dentro_mediana")
    comp = pd.concat([agrupado, dentro], axis=1)
    comp["rank_agrupado"] = comp["pct_promo_agrupado"].rank(ascending=False).astype(int)
    comp["rank_dentro"] = comp["pct_promo_dentro_mediana"].rank(ascending=False).astype(int)
    cambia = bool((comp["rank_agrupado"] != comp["rank_dentro"]).any())
    top_canal = (tc.loc[tc.groupby("store_id")["pct_promo"].idxmax(), "canal_grupo"]
                 .value_counts(normalize=True).round(3))
    print(f"\n--- {periodo} ---")
    display(comp.round(4))
    print(f"¿Cambia el orden de canales (agrupado vs dentro de tienda)? {'SÍ' if cambia else 'NO'}")
    print("Canal con más promo dentro de cada tienda (% de tiendas):", top_canal.to_dict())

# COMMAND ----------

# DBTITLE 1,H4: reacción por canal
# ─────────────────────────────────────────────────────────────
# H4. Reacción por canal (unidad tienda-canal-semana, semanas
# válidas de E1): OLS de log(tickets del canal) sobre pct_promo
# del canal con FE de tienda y FE de semana ISO (el FE de mes
# queda absorbido por el de semana: cada semana pertenece a un
# único mes), EE agrupados por tienda. Efecto por 1 DE con IC,
# MDD (2.8 x EE) en log-puntos y en desviaciones de promo.
# ─────────────────────────────────────────────────────────────
import statsmodels.formula.api as smf

print("=== H4. log(tickets canal) ~ pct_promo canal + FE tienda + FE semana ISO ===")
filas = []
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo].copy()
    d["semana"] = d["fecha"] - pd.to_timedelta(d["fecha"].dt.weekday, unit="D")
    validas = semana_iso[periodo][["store_id", "semana"]].drop_duplicates()
    cs = (d.groupby(["store_id", "semana", "canal_grupo"])
          .agg(tickets=("tickets", "sum"), tickets_promo=("tickets_promo", "sum"))
          .reset_index()
          .merge(validas, on=["store_id", "semana"], how="inner"))
    cs["pct_promo"] = cs["tickets_promo"] / cs["tickets"]
    cs["semana_f"] = cs["semana"].dt.strftime("%Y-%m-%d")
    for canal, dc in cs.groupby("canal_grupo"):
        dc = dc[dc["tickets"] > 0].copy()
        dc["log_tickets"] = np.log(dc["tickets"].astype(float))
        sd_med = float(dc.groupby("store_id")["pct_promo"].std(ddof=1).median())
        fila = {"periodo_prov": periodo, "canal_grupo": canal,
                "n_tienda_semanas": len(dc), "n_tiendas": dc["store_id"].nunique()}
        if (len(dc) < 100 or dc["store_id"].nunique() < 20
                or not np.isfinite(sd_med) or sd_med <= 0):
            fila["nota"] = "datos insuficientes"
            filas.append(fila)
            continue
        try:
            m = smf.ols("log_tickets ~ pct_promo + C(store_id) + C(semana_f)", data=dc).fit(
                cov_type="cluster", cov_kwds={"groups": dc["store_id"]})
            b = float(m.params["pct_promo"])
            se = float(m.bse["pct_promo"])
            lo, hi = b - 1.96 * se, b + 1.96 * se
            fila.update({"pendiente": round(b, 4), "ee_cluster": round(se, 4),
                         "ic95_lo": round(lo, 4), "ic95_hi": round(hi, 4),
                         "sd_pct_promo": round(sd_med, 4),
                         "efecto_1sd": round(b * sd_med, 4),
                         "efecto_1sd_lo": round(lo * sd_med, 4),
                         "efecto_1sd_hi": round(hi * sd_med, 4),
                         "mdd_log": round(2.8 * se, 4),
                         "mdd_en_desv": round(2.8 * se / sd_med, 2),
                         "evidencia": "débil (IC incluye 0)" if lo <= 0 <= hi else "sostenida"})
        except Exception as e:
            fila["nota"] = f"error: {type(e).__name__}"
        filas.append(fila)
display(pd.DataFrame(filas))
print("efecto_1sd: cambio en log(tickets del canal) por 1 DE semanal de pct_promo del canal (mediana de la sd tienda-canal).")

# COMMAND ----------

# DBTITLE 1,H5: grupo x canal
# ─────────────────────────────────────────────────────────────
# H5. Cruce grupo de tiendas x canal: mapa de calor del
# pct_promo (mediana de tienda) y Kruskal-Wallis por canal para
# ver si las diferencias entre grupos persisten dentro del
# mismo canal.
# ─────────────────────────────────────────────────────────────
import matplotlib.pyplot as plt
from scipy.stats import kruskal

print("=== H5. pct_promo por grupo x canal ===")
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo]
    tc = (d.groupby(["store_id", "canal_grupo"])
          .agg(tickets=("tickets", "sum"), tickets_promo=("tickets_promo", "sum"),
               grupo=("grupo", "first")).reset_index())
    tc["pct_promo"] = tc["tickets_promo"] / tc["tickets"]
    piv = tc.groupby(["grupo", "canal_grupo"])["pct_promo"].median().unstack()

    print(f"\n--- {periodo}: mediana de pct_promo por grupo (fila) y canal (columna) ---")
    display(piv.round(4))

    fig, ax = plt.subplots(figsize=(1.6 * piv.shape[1] + 3, 1.1 * piv.shape[0] + 2))
    vmax = float(np.nanmax(piv.values))
    im = ax.imshow(piv.values, cmap="YlOrRd", aspect="auto", vmin=0)
    ax.set_xticks(range(piv.shape[1]))
    ax.set_xticklabels(piv.columns, rotation=30, ha="right")
    ax.set_yticks(range(piv.shape[0]))
    ax.set_yticklabels([f"g{g}" for g in piv.index])
    for i in range(piv.shape[0]):
        for j in range(piv.shape[1]):
            v = piv.values[i, j]
            if np.isfinite(v):
                ax.text(j, i, f"{v:.3f}", ha="center", va="center",
                        color="white" if v > 0.6 * vmax else "black", fontsize=9)
    fig.colorbar(im, ax=ax, label="pct_promo (mediana de tienda)")
    ax.set_title(f"{periodo}: pct_promo por grupo y canal")
    plt.tight_layout()
    plt.show()

    filas = []
    for canal, dcc in tc.groupby("canal_grupo"):
        muestras = [g["pct_promo"].values for _, g in dcc.groupby("grupo")]
        k = len(muestras)
        n = sum(len(x) for x in muestras)
        if k >= 2 and n > k:
            H, p = kruskal(*muestras)
            eps2 = max(0.0, (H - k + 1) / (n - k))
            filas.append({"canal_grupo": canal,
                          "p_valor_kruskal": round(float(p), 4),
                          "epsilon2": round(float(eps2), 4),
                          "diferencias_persisten": bool(p < 0.05)})
    print("Kruskal-Wallis entre grupos dentro de cada canal:")
    display(pd.DataFrame(filas))

# COMMAND ----------

# DBTITLE 1,H6a: canal '3' presencia
# ─────────────────────────────────────────────────────────────
# H6a. Canal desconocido "3" en P1 (ventas_clean, pop = '3'):
# en qué tiendas, meses, días de semana y horas aparece.
# Universo P1 (lanzamiento + estable), días completos. Los
# tickets se cuentan como (store_id, fecha, check_number).
# ─────────────────────────────────────────────────────────────
P1_MIN, P1_MAX = "2025-01-22", "2025-10-31"
UNI_P1 = ("v.store_id IN (SELECT store_id FROM tacobueno.discounts.tienda_variables "
          "WHERE en_universo AND periodo_prov LIKE 'P1%')")
BASE_H6 = f"""
  FROM tacobueno.discounts.ventas_clean v
  WHERE v.pop = '3'
    AND v.fecha BETWEEN DATE '{P1_MIN}' AND DATE '{P1_MAX}'
    AND NOT v.is_partial_day AND NOT v.is_low_coverage_store
    AND {UNI_P1}
"""
TICKET = "COUNT(DISTINCT concat_ws('|', v.store_id, CAST(v.fecha AS STRING), v.check_number))"

print("=== H6a. Canal '3' (desconocido) en P1: presencia ===")
print("\nPor mes (tiendas, días, tickets, líneas):")
display(spark.sql(f"""
    SELECT v.anio_mes, COUNT(DISTINCT v.store_id) AS tiendas, COUNT(DISTINCT v.fecha) AS dias,
           {TICKET} AS tickets, COUNT(*) AS lineas
    {BASE_H6} GROUP BY v.anio_mes ORDER BY v.anio_mes
""").toPandas())

print("\nPor día de la semana (convención del pipeline de limpieza):")
display(spark.sql(f"""
    SELECT v.dia_semana, {TICKET} AS tickets
    {BASE_H6} GROUP BY v.dia_semana ORDER BY v.dia_semana
""").toPandas())

print("\nPor hora del día:")
display(spark.sql(f"""
    SELECT v.hora, {TICKET} AS tickets, COUNT(*) AS lineas
    {BASE_H6} GROUP BY v.hora ORDER BY v.hora
""").toPandas())

print("\nTop 15 tiendas por días con canal '3':")
display(spark.sql(f"""
    SELECT v.store_id, COUNT(DISTINCT v.fecha) AS dias, {TICKET} AS tickets
    {BASE_H6} GROUP BY v.store_id ORDER BY dias DESC, tickets DESC LIMIT 15
""").toPandas())

# COMMAND ----------

# DBTITLE 1,H6b: canal '3' productos y ticket
# ─────────────────────────────────────────────────────────────
# H6b. Canal '3' en P1: mezcla de productos (top menu_item) y
# perfil de ticket vs To Go / Inside (muestra: junio 2025),
# para proponer una hipótesis al cliente.
# ─────────────────────────────────────────────────────────────
print("=== H6b. Canal '3' en P1: mezcla de productos y perfil de ticket ===")

print("\nTop 15 productos por líneas (canal '3', todo P1):")
top_items = spark.sql(f"""
    SELECT coalesce(v.menu_item, '(sin item)') AS menu_item, COUNT(*) AS lineas,
           SUM(v.quantity) AS items, {TICKET} AS tickets
    {BASE_H6} GROUP BY 1 ORDER BY lineas DESC LIMIT 15
""").toPandas()
top_items["share_lineas"] = (top_items["lineas"] / top_items["lineas"].sum()).round(3)
display(top_items)

JUN = f"""
  FROM tacobueno.discounts.ventas_clean v
  WHERE v.fecha BETWEEN DATE '2025-06-01' AND DATE '2025-06-30'
    AND v.pop IN ('3', 'To Go', 'Inside')
    AND NOT v.is_partial_day AND NOT v.is_low_coverage_store
    AND v.store_id IN (SELECT store_id FROM tacobueno.discounts.tienda_variables
                       WHERE en_universo AND periodo_prov LIKE 'P1%')
"""
print("\nPerfil de ticket por canal (muestra: junio 2025):")
display(spark.sql(f"""
    WITH ch AS (
        SELECT v.pop AS canal, v.store_id, v.fecha, v.check_number,
               SUM(v.quantity) AS qty, SUM(v.total) AS tot, COUNT(*) AS lineas
        {JUN} GROUP BY 1, 2, 3, 4
    )
    SELECT canal, COUNT(*) AS tickets,
           round(approx_percentile(tot, 0.5), 2) AS ticket_mediano,
           round(avg(qty), 2) AS items_por_ticket,
           round(avg(lineas), 2) AS lineas_por_ticket
    FROM ch GROUP BY canal ORDER BY tickets DESC
""").toPandas())

print("\nTickets por hora y canal (junio 2025):")
horas = spark.sql(f"""
    SELECT v.pop AS canal, v.hora, {TICKET} AS tickets
    {JUN} GROUP BY 1, 2 ORDER BY 1, 2
""").toPandas()
display(horas.pivot(index="hora", columns="canal", values="tickets").fillna(0).astype(int))

# COMMAND ----------

# DBTITLE 1,H7: estabilidad digital y salón
# ─────────────────────────────────────────────────────────────
# H7. ¿digital_propio y salón tienen participación estable
# dentro del periodo? Por tienda: sd mensual de la
# participación y pendiente (cambio por mes). Sirve para
# decidir si se pueden comparar entre P1 y P3.
# ─────────────────────────────────────────────────────────────
print("=== H7. Estabilidad de la participación mensual (dentro de tienda) ===")
for periodo in ["P1_estable", "P3"]:
    d = canal_dia[periodo]
    part = (d.groupby(["store_id", "anio_mes", "canal_grupo"])["tickets"].sum()
            .rename("t_canal").reset_index())
    tot = d.groupby(["store_id", "anio_mes"])["tickets"].sum().rename("t_total").reset_index()
    part = part.merge(tot, on=["store_id", "anio_mes"])
    part["participacion"] = part["t_canal"] / part["t_total"]
    for canal in ["digital_propio", "salon"]:
        c = part[part["canal_grupo"] == canal]
        n_meses = c["anio_mes"].nunique()
        res = []
        for sid, g in c.groupby("store_id"):
            g = g.sort_values("anio_mes")
            if g["anio_mes"].nunique() >= 6:
                x = np.arange(len(g), dtype=float)
                slope = float(np.polyfit(x, g["participacion"].values, 1)[0])
                res.append({"store_id": sid,
                            "sd_mensual": float(g["participacion"].std(ddof=1)),
                            "pendiente_mes": slope})
        rr = pd.DataFrame(res)
        if not len(rr):
            print(f"{periodo} / {canal}: canal ausente o con < 6 meses de datos "
                  f"({n_meses} meses con datos) -> no evaluable en este periodo")
            continue
        pct_deriva = float((rr["pendiente_mes"].abs() > 0.02).mean())
        print(f"{periodo} / {canal}: {n_meses} meses con datos, {len(rr)} tiendas con >= 6 meses | "
              f"sd mensual mediana = {rr['sd_mensual'].median():.4f} | "
              f"pendiente mediana = {rr['pendiente_mes'].median():+.4f} por mes | "
              f"tiendas con deriva > 2 pp/mes = {pct_deriva:.1%}")

# COMMAND ----------

# DBTITLE 1,Sección: sensibilidad del agrupamiento (S1-S10)
# MAGIC %md
# MAGIC ## Sensibilidad del agrupamiento (S1-S10)
# MAGIC
# MAGIC Se reconstruye la solución base (P1_estable k=4 con la 7584; P3 k=5 sin la 7584) sobre `tienda_variables` con `en_universo = true`, RobustScaler y V_base (pct_promo, desc_por_ticket_promo, razon_desc, p_desayuno), y se evalúa su robustez a decisiones de construcción. Python (pandas / scikit-learn / scipy / statsmodels), `random_state = 42`, celdas separadas, sin crear ni modificar tablas: las versiones alternas se calculan como DataFrames desde `tickets_base` (grano tienda-día-canal) o reutilizando `tienda_variables`.
# MAGIC
# MAGIC 1. S1: sin pedidos grandes (tickets con `max_qty >= 10`).
# MAGIC 2. S2: tickets con líneas idénticas repetidas (>10 veces el mismo menu_item); si son < 0.01% de los tickets se omite el reagrupamiento.
# MAGIC 3. S3: promoción solo por total_discount (`promo_td`); en P1_estable debe coincidir con la base.
# MAGIC 4. S4: en P3, promoción sin tickets cuyo único mecanismo sea OrderReduction (total_discount > 0 o ajuste Coupon/Bogo).
# MAGIC 5. S5: universos laxo (60 días / 100 promo) y estricto (120 días / 500 promo).
# MAGIC 6. S6: (a) sin tickets sin_ecuacion residuales; (b) sin tienda-días con formato mixto (pct_formato_nuevo entre 0.05 y 0.95).
# MAGIC 7. S7: modelos agrupados de log(tickets) (G1) con las versiones S1 y S3.
# MAGIC 8. S8: H2 (pct_promo por canal contra el promedio de la tienda) con S1 y S3.
# MAGIC 9. S9: tabla resumen final (base, S1-S6) y tabla de S7/S8.
# MAGIC 10. S10: tiendas inestables (cambian de grupo en 3 o más variantes).

# COMMAND ----------

# DBTITLE 1,S0: helpers y base
# ─────────────────────────────────────────────────────────────
# S0. Setup de sensibilidad: helpers (KMeans, estabilidad,
# propuesta de k, alineación de etiquetas, corrida genérica de
# variantes), reconstrucción de la base (P1 k=4 con 7584;
# P3 k=5 sin 7584) y agregación genérica desde tickets_base al
# grano tienda-día-canal. La paridad de la agregación base se
# verifica contra tienda_variables antes de usar las variantes.
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
from itertools import permutations
from sklearn.preprocessing import RobustScaler
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score, davies_bouldin_score, adjusted_rand_score

V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
PERIODOS = ["P1_estable", "P3"]
KS = list(range(2, 9))
OUTLIER = "7584"
K_BASE = {"P1_estable": 4, "P3": 5}
PERIODO_SQL = {
    "P1_estable": "tb.fecha BETWEEN DATE '2025-04-01' AND DATE '2025-10-31'",
    "P3": "tb.fecha BETWEEN DATE '2026-02-01' AND DATE '2026-09-30'",
}
NO_EXCLUIR = "NOT (tb.flag_inconsistente = 1 OR (tb.flag_total_cero = 1 AND tb.sin_ecuacion))"


def ajustar_kmeans(X, ks=KS, semilla=42):
    """KMeans(n_init=20) para cada k; devuelve métricas y etiquetas (igual que C2)."""
    Xv = X.values if hasattr(X, "values") else X
    filas, etiquetas = [], {}
    for k in ks:
        km = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv)
        etiquetas[k] = km.labels_
        filas.append({"k": k,
                      "inercia": round(km.inertia_, 1),
                      "silueta": round(silhouette_score(Xv, km.labels_), 4),
                      "davies_bouldin": round(davies_bouldin_score(Xv, km.labels_), 4)})
    return pd.DataFrame(filas), etiquetas


def estabilidad_kmeans(X, k, semilla=42, n_semillas=20, n_boot=100, frac=0.8):
    """ARI entre semillas y ARI bootstrap 80% contra la solución completa (igual que C4)."""
    Xv = X.values if hasattr(X, "values") else X
    n = Xv.shape[0]
    corridas = [KMeans(n_clusters=k, n_init=20, random_state=s).fit(Xv).labels_
                for s in range(n_semillas)]
    aris_par = [adjusted_rand_score(corridas[i], corridas[j])
                for i in range(n_semillas) for j in range(i + 1, n_semillas)]
    ari_semillas = round(float(np.mean(aris_par)), 4)
    ref = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv).labels_
    rng = np.random.default_rng(semilla)
    m = int(round(frac * n))
    aris_boot = []
    for _ in range(n_boot):
        idx = rng.choice(n, size=m, replace=False)
        km = KMeans(n_clusters=k, n_init=20, random_state=semilla).fit(Xv[idx])
        aris_boot.append(adjusted_rand_score(ref[idx], km.labels_))
    return ari_semillas, round(float(np.mean(aris_boot)), 4)


def propuesta_desde(tab):
    """k que cumple: sin grupos < 5 y ARI (semillas, boot) >= 0.7; mejor silueta (igual que D6)."""
    d = tab[(tab["min_grupo"] >= 5)
            & (tab["ari_semillas"] >= 0.7)
            & (tab["ari_boot_80pct"] >= 0.7)]
    if len(d) == 0:
        return None
    return int(d.sort_values("silueta", ascending=False).iloc[0]["k"])


def tiendas_cambian(base_s, var_s):
    """Mejor alineación de etiquetas (permutación si mismo k, greedy si no).
    Devuelve (n_cambian, mapeo base->variante, índice de tiendas que cambian)."""
    comunes = base_s.index.intersection(var_s.index)
    b = base_s.loc[comunes].values
    v = var_s.loc[comunes].values
    kb, kv = sorted(set(b)), sorted(set(v))
    if len(kb) == len(kv):
        mejor, n_iguales = None, -1
        for perm in permutations(kv):
            m = dict(zip(kb, perm))
            n = int(sum(m[x] == y for x, y in zip(b, v)))
            if n > n_iguales:
                n_iguales, mejor = n, m
    else:
        mejor, usados = {}, set()
        for g in kb:
            inter = {h: int(((b == g) & (v == h)).sum()) for h in kv if h not in usados}
            if not inter:
                continue
            h = max(inter, key=inter.get)
            mejor[g] = h
            usados.add(h)
    cambia = comunes[[mejor.get(x, "sin_par") != y for x, y in zip(b, v)]]
    return len(cambia), mejor, cambia


def agg_tickets(periodo, promo="tb.tiene_promo", monto="tb.monto_desc_total", extra=""):
    """Agrega tickets_base a tienda-día-canal: universo en_universo (P3 sin 7584),
    días completos, sin tickets excluidos. `promo` es una expresión booleana;
    `monto` la columna de descuento para desc/razon (S3 usa total_discount)."""
    ex = "AND store_id != '7584'" if periodo == "P3" else ""
    q = f"""
        WITH uni AS (
            SELECT store_id FROM tacobueno.discounts.tienda_variables
            WHERE en_universo AND periodo_prov = '{periodo}' {ex}
        )
        SELECT tb.store_id, tb.fecha, tb.canal_grupo,
               COUNT(*)                                                     AS tickets,
               SUM(CASE WHEN {promo} THEN 1 ELSE 0 END)                    AS tickets_promo,
               SUM({monto})                                                AS monto_desc,
               SUM(tb.sub_prod)                                            AS ventas_lista,
               SUM(CASE WHEN tb.hora BETWEEN 5 AND 10 THEN 1 ELSE 0 END)  AS t_desayuno,
               SUM(CASE WHEN tb.hora = 0 THEN 1 ELSE 0 END)                AS t_sin_hora
        FROM tacobueno.discounts.tickets_base tb
        JOIN uni ON tb.store_id = uni.store_id
        WHERE {PERIODO_SQL[periodo]}
          AND NOT tb.is_partial_day AND NOT tb.is_low_coverage_store
          AND {NO_EXCLUIR}
          {extra}
        GROUP BY tb.store_id, tb.fecha, tb.canal_grupo
    """
    df = spark.sql(q).toPandas()
    df["fecha"] = pd.to_datetime(df["fecha"])
    for c in ["monto_desc", "ventas_lista"]:
        df[c] = df[c].astype(float)
    return df


def vars_desde_agg(dd):
    """V_base por tienda desde el agregado tienda-día-canal (mismas fórmulas
    de tienda_variables: razon_desc sobre ventas_lista, p_desayuno sin sin_hora)."""
    g = (dd.groupby("store_id")
           .agg(tickets=("tickets", "sum"), tp=("tickets_promo", "sum"),
                monto=("monto_desc", "sum"), lista=("ventas_lista", "sum"),
                des=("t_desayuno", "sum"), sinh=("t_sin_hora", "sum")).reset_index())
    g["pct_promo"] = g["tp"] / g["tickets"]
    g["desc_por_ticket_promo"] = g["monto"] / g["tp"]
    g["razon_desc"] = g["monto"] / g["lista"]
    g["p_desayuno"] = g["des"] / (g["tickets"] - g["sinh"])
    return g[["store_id"] + V_BASE]


def correr_variante(nombre, periodo, vars_df, mostrar=True):
    """RobustScaler + KMeans k=2..8 sobre V_base de una variante; métricas,
    k propuesto, ARI contra la base y tiendas que cambian (con alineación)."""
    sub = (vars_df.replace([np.inf, -np.inf], np.nan)
                 .dropna(subset=V_BASE).reset_index(drop=True))
    X = pd.DataFrame(RobustScaler().fit_transform(sub[V_BASE]),
                     columns=V_BASE, index=sub["store_id"])
    met, etiq = ajustar_kmeans(X)
    met = met.set_index("k")
    filas = []
    for k in KS:
        ari_sem, ari_boot = estabilidad_kmeans(X, k)
        conteo = pd.Series(etiq[k]).value_counts()
        filas.append({"k": k, "silueta": met.loc[k, "silueta"],
                      "davies_bouldin": met.loc[k, "davies_bouldin"],
                      "ari_semillas": ari_sem, "ari_boot_80pct": ari_boot,
                      "min_grupo": int(conteo.min())})
    tab = pd.DataFrame(filas)
    k_prop = propuesta_desde(tab)
    k_comp = k_prop if k_prop is not None else K_BASE[periodo]
    lab = pd.Series(etiq[k_comp], index=X.index)
    comunes = asig_base[periodo].index.intersection(lab.index)
    ari_base = round(float(adjusted_rand_score(asig_base[periodo].loc[comunes],
                                               lab.loc[comunes])), 4)
    n_camb, mapeo, quienes = tiendas_cambian(asig_base[periodo], lab)
    RES_S.append({"variante": nombre, "periodo_prov": periodo, "n_tiendas": len(sub),
                  "k_prop": k_prop, "k_base": K_BASE[periodo],
                  "silueta": float(met.loc[k_comp, "silueta"]),
                  "ari_boot": float(tab.loc[tab["k"] == k_comp, "ari_boot_80pct"].iloc[0]),
                  "ari_vs_base": ari_base, "n_cambian": n_camb})
    res = {"nombre": nombre, "periodo": periodo, "n_tiendas": len(sub), "tab": tab,
           "k_prop": k_prop, "k_comp": k_comp, "asignacion": lab,
           "mapeo": mapeo, "cambian": quienes, "ari_vs_base": ari_base}
    VAR_S.append(res)
    if mostrar:
        print(f"\n--- {nombre} / {periodo}: {len(sub)} tiendas | k propuesto = {k_prop} ---")
        display(tab)
        print(f"ARI vs base (k={k_comp}, {len(comunes)} tiendas comunes) = {ari_base} | "
              f"tiendas que cambian = {n_camb}"
              + (f": {', '.join(map(str, quienes))}" if n_camb else ""))
    return res


# --- variables base desde tienda_variables y reconstrucción de la asignación base ---
pdf_var = spark.sql(f"""
    SELECT store_id, periodo_prov, en_universo, dias_completos, tickets_promo,
           {', '.join(V_BASE)}, pct_promo_td
    FROM tacobueno.discounts.tienda_variables
""").toPandas()
for c in V_BASE + ["pct_promo_td"]:
    pdf_var[c] = pdf_var[c].astype(float)

asig_base, RES_S, VAR_S = {}, [], []
print("=== S0. Base reconstruida (V_base, RobustScaler, n_init=20, random_state=42) ===")
for periodo in PERIODOS:
    m = (pdf_var["periodo_prov"] == periodo) & pdf_var["en_universo"]
    if periodo == "P3":
        m &= pdf_var["store_id"] != OUTLIER
    sub = pdf_var[m].reset_index(drop=True)
    X = pd.DataFrame(RobustScaler().fit_transform(sub[V_BASE]),
                     columns=V_BASE, index=sub["store_id"])
    km = KMeans(n_clusters=K_BASE[periodo], n_init=20, random_state=42).fit(X.values)
    asig_base[periodo] = pd.Series(km.labels_, index=X.index).rename("grupo_base")
    sil = round(float(silhouette_score(X.values, km.labels_)), 4)
    _, ari_boot = estabilidad_kmeans(X, K_BASE[periodo])
    RES_S.append({"variante": "base", "periodo_prov": periodo, "n_tiendas": len(sub),
                  "k_prop": K_BASE[periodo], "k_base": K_BASE[periodo],
                  "silueta": sil, "ari_boot": ari_boot,
                  "ari_vs_base": 1.0, "n_cambian": 0})
    print(f"{periodo}: base k={K_BASE[periodo]} | {len(sub)} tiendas | silueta {sil} | "
          f"ARI boot {ari_boot} | tamaños: "
          f"{asig_base[periodo].value_counts().sort_index().to_dict()}")

print("\n=== S0b. Paridad: agregación base desde tickets_base vs tienda_variables ===")
for periodo in PERIODOS:
    dd = agg_tickets(periodo)
    v = vars_desde_agg(dd).set_index("store_id")
    ref = pdf_var[(pdf_var["periodo_prov"] == periodo) & pdf_var["en_universo"]]
    ref = ref.set_index("store_id")[V_BASE]
    if periodo == "P3":
        ref = ref[ref.index != OUTLIER]
    dif = (v[V_BASE] - ref.loc[v.index]).abs().max()
    print(f"{periodo}: " + ", ".join(f"{c}={x:.2e}" for c, x in dif.items()))

# COMMAND ----------

# DBTITLE 1,S1: sin pedidos grandes
# ─────────────────────────────────────────────────────────────
# S1. Sin pedidos grandes: recalcula V_base por tienda excluyendo
# tickets con max_qty >= 10 (regla de t_pedido_grande) y repite
# el agrupamiento k=2..8 (silueta, Davies-Bouldin, ARI semillas y
# bootstrap, tamaño mínimo). Reporta k propuesto, ARI contra la
# asignación base y tiendas que cambian de grupo.
# ─────────────────────────────────────────────────────────────
print("=== S1. Sin pedidos grandes (max_qty >= 10) ===")
display(spark.sql("""
    SELECT periodo_prov,
           ROUND(percentile_approx(p_pedido_grande, 0.5), 4) AS mediana_p_grande,
           ROUND(MAX(p_pedido_grande), 4) AS max_p_grande
    FROM tacobueno.discounts.tienda_variables
    WHERE en_universo
    GROUP BY periodo_prov
""").toPandas())
agg_S = {}
for periodo in PERIODOS:
    dd = agg_tickets(periodo, extra="AND tb.max_qty < 10")
    agg_S[("S1", periodo)] = dd
    correr_variante("S1", periodo, vars_desde_agg(dd))

# COMMAND ----------

# DBTITLE 1,S2: repeticiones anómalas
# ─────────────────────────────────────────────────────────────
# S2. Repeticiones anómalas: tickets con líneas idénticas del
# mismo menu_item repetidas más de 10 veces dentro del mismo
# ticket. Se cuentan por periodo antes de excluir; si son menos
# del 0.01% de los tickets, se indica y se omite el reagrupamiento.
# ─────────────────────────────────────────────────────────────
VCS = "tacobueno.discounts.ventas_clean"
ANOM_SQL = {}
for periodo in PERIODOS:
    ex = "AND store_id != '7584'" if periodo == "P3" else ""
    vf = PERIODO_SQL[periodo].replace("tb.", "v.")
    ANOM_SQL[periodo] = f"""
    WITH uni AS (
        SELECT store_id FROM tacobueno.discounts.tienda_variables
        WHERE en_universo AND periodo_prov = '{periodo}' {ex}
    ),
    anom AS (
        SELECT v.store_id, v.fecha, v.check_number
        FROM {VCS} v
        JOIN uni ON v.store_id = uni.store_id
        WHERE {vf}
          AND NOT v.is_partial_day AND NOT v.is_low_coverage_store
        GROUP BY v.store_id, v.fecha, v.check_number, v.menu_item
        HAVING COUNT(*) > 10
    )
    """

print("=== S2. Tickets con líneas idénticas repetidas (>10 veces el mismo menu_item) ===")
res_s2 = {}
for periodo in PERIODOS:
    r = spark.sql(f"""
        {ANOM_SQL[periodo]},
        tbf AS (
            SELECT tb.store_id, tb.fecha, tb.check_number,
                   {NO_EXCLUIR} AS no_excl
            FROM tacobueno.discounts.tickets_base tb
            JOIN uni ON tb.store_id = uni.store_id
            WHERE {PERIODO_SQL[periodo]}
              AND NOT tb.is_partial_day AND NOT tb.is_low_coverage_store
        )
        SELECT
          (SELECT COUNT(DISTINCT concat_ws('|', a.store_id, CAST(a.fecha AS STRING), a.check_number))
             FROM anom a JOIN tbf t
               ON a.store_id = t.store_id AND a.fecha = t.fecha AND a.check_number = t.check_number
            WHERE t.no_excl) AS tickets_anomalos,
          (SELECT COUNT(*) FROM tbf WHERE no_excl) AS tickets_totales
    """).toPandas()
    n_a, n_t = int(r["tickets_anomalos"].iloc[0]), int(r["tickets_totales"].iloc[0])
    res_s2[periodo] = (n_a, n_t)
    print(f"{periodo}: {n_a:,} tickets anómalos de {n_t:,} ({n_a / n_t:.4%})")

if all(res_s2[p][0] / res_s2[p][1] < 0.0001 for p in PERIODOS):
    print("Menos del 0.01% de los tickets en ambos periodos -> se omite el reagrupamiento.")
    for periodo in PERIODOS:
        RES_S.append({"variante": "S2", "periodo_prov": periodo,
                      "n_tiendas": len(asig_base[periodo]), "k_prop": None,
                      "k_base": K_BASE[periodo], "silueta": None, "ari_boot": None,
                      "ari_vs_base": None, "n_cambian": None,
                      "nota": f"omitido: {res_s2[periodo][0]:,} tickets anómalos (< 0.01%)"})
else:
    for periodo in PERIODOS:
        if res_s2[periodo][0] / res_s2[periodo][1] < 0.0001:
            RES_S.append({"variante": "S2", "periodo_prov": periodo,
                          "n_tiendas": len(asig_base[periodo]), "k_prop": None,
                          "k_base": K_BASE[periodo], "silueta": None, "ari_boot": None,
                          "ari_vs_base": None, "n_cambian": None,
                          "nota": f"omitido: {res_s2[periodo][0]:,} tickets anómalos (< 0.01%)"})
            continue
        spark.sql(f"""{ANOM_SQL[periodo]}
                     SELECT DISTINCT store_id, fecha, check_number FROM anom"""
                  ).createOrReplaceTempView(f"s2_anom_{periodo}")
        dd = agg_tickets(periodo, extra=f"""
            AND NOT EXISTS (SELECT 1 FROM s2_anom_{periodo} a
                            WHERE a.store_id = tb.store_id AND a.fecha = tb.fecha
                              AND a.check_number = tb.check_number)""")
        correr_variante("S2", periodo, vars_desde_agg(dd))

# COMMAND ----------

# DBTITLE 1,S3: promo solo total_discount
# ─────────────────────────────────────────────────────────────
# S3. Promoción solo por total_discount: pct_promo con promo_td
# y desc_por_ticket_promo / razon_desc con total_discount en vez
# de monto_desc_total. En P1_estable debe coincidir con la base
# (se verifica variable por variable); en P3 se reagrupa.
# ─────────────────────────────────────────────────────────────
from scipy.stats import spearmanr

print("=== S3. Promoción solo por total_discount (promo_td) ===")
for periodo in PERIODOS:
    dd = agg_tickets(periodo, promo="tb.promo_td", monto="tb.total_discount")
    agg_S[("S3", periodo)] = dd
    v = vars_desde_agg(dd)
    if periodo == "P1_estable":
        ref = (pdf_var[(pdf_var["periodo_prov"] == "P1_estable") & pdf_var["en_universo"]]
               .set_index("store_id")[V_BASE])
        dif = (v.set_index("store_id")[V_BASE] - ref.loc[v["store_id"]]).abs().max()
        print("P1_estable, verificación contra tienda_variables: "
              + ", ".join(f"{c}={x:.2e}" for c, x in dif.items()))
    correr_variante("S3", periodo, v)

sub3 = pdf_var[(pdf_var["periodo_prov"] == "P3") & pdf_var["en_universo"]]
rho, pval = spearmanr(sub3["pct_promo"], sub3["pct_promo_td"])
print(f"\nP3 Spearman(pct_promo, pct_promo_td) = {rho:.4f} (p = {pval:.2e}) | "
      f"mediana pct_promo {sub3['pct_promo'].median():.4f} vs "
      f"pct_promo_td {sub3['pct_promo_td'].median():.4f}")

# COMMAND ----------

# DBTITLE 1,S4: sin OrderReduction
# ─────────────────────────────────────────────────────────────
# S4. Sin OrderReduction (solo P3): promo = total_discount > 0
# o ajuste Coupon/Bogo; los tickets cuyo único mecanismo es
# OrderReduction dejan de ser promo. Se cuenta cuántos tickets
# cambian de estado y se reagrupa (desc/razon con monto_desc_total,
# igual que la base; solo cambia pct_promo).
# ─────────────────────────────────────────────────────────────
PROMO_S4 = ("(tb.total_discount > 0 OR COALESCE(tb.adj_coupon, 0) <> 0 "
            "OR COALESCE(tb.adj_bogo, 0) <> 0)")
print("=== S4. Sin OrderReduction (P3) ===")
r = spark.sql(f"""
    WITH uni AS (
        SELECT store_id FROM tacobueno.discounts.tienda_variables
        WHERE en_universo AND periodo_prov = 'P3' AND store_id != '7584'
    ), f AS (
        SELECT tb.tiene_promo, {PROMO_S4} AS promo_s4
        FROM tacobueno.discounts.tickets_base tb
        JOIN uni ON tb.store_id = uni.store_id
        WHERE {PERIODO_SQL['P3']}
          AND NOT tb.is_partial_day AND NOT tb.is_low_coverage_store
          AND {NO_EXCLUIR}
    )
    SELECT SUM(CASE WHEN tiene_promo AND NOT promo_s4 THEN 1 ELSE 0 END) AS pierden_promo,
           SUM(CASE WHEN promo_s4 AND NOT tiene_promo THEN 1 ELSE 0 END) AS ganan_promo,
           COUNT(*) AS tickets
    FROM f
""").toPandas()
n_p, n_g, n_t = int(r["pierden_promo"][0]), int(r["ganan_promo"][0]), int(r["tickets"][0])
print(f"Tickets que dejan de ser promo (solo OrderReduction): {n_p:,} "
      f"({n_p / n_t:.2%} de {n_t:,}) | ganan promo: {n_g}")
dd = agg_tickets("P3", promo=PROMO_S4)
agg_S[("S4", "P3")] = dd
correr_variante("S4", "P3", vars_desde_agg(dd))

# COMMAND ----------

# DBTITLE 1,S5: universos laxo/estricto
# ─────────────────────────────────────────────────────────────
# S5. Umbrales de universo: agrupamiento con universo laxo
# (>= 60 días completos y >= 100 tickets promo) y estricto
# (>= 120 días y >= 500 tickets promo), con las mismas V_base de
# tienda_variables. ARI contra la base en las tiendas comunes.
# ─────────────────────────────────────────────────────────────
print("=== S5. Universo laxo (60d/100tp) y estricto (120d/500tp) ===")
RES_S[:] = [r for r in RES_S if not str(r["variante"]).startswith("S5")]
VAR_S[:] = [r for r in VAR_S if not str(r["nombre"]).startswith("S5")]
UMBRALES = {"S5_laxo": (60, 100), "S5_estricto": (120, 500)}
for periodo in PERIODOS:
    for nombre, (dmin, tpmin) in UMBRALES.items():
        m = ((pdf_var["periodo_prov"] == periodo) & pdf_var["en_universo"]
             & (pdf_var["dias_completos"] >= dmin)
             & (pdf_var["tickets_promo"] >= tpmin))
        if periodo == "P3":
            m &= pdf_var["store_id"] != OUTLIER
        sub = pdf_var.loc[m, ["store_id"] + V_BASE]
        res = correr_variante(nombre, periodo, sub, mostrar=False)
        print(f"{nombre} / {periodo}: {res['n_tiendas']} tiendas (base {len(asig_base[periodo])}) | "
              f"k propuesto = {res['k_prop']} | "
              f"ARI vs base = {res['ari_vs_base']} | tiendas que cambian = {len(res['cambian'])}")

# COMMAND ----------

# DBTITLE 1,S6: régimen de calidad
# ─────────────────────────────────────────────────────────────
# S6. Régimen de calidad:
#  (a) excluyendo los tickets sin_ecuacion residuales
#      (sin_ecuacion = true dentro de los no excluidos);
#  (b) excluyendo tienda-días con pct_formato_nuevo entre 0.05
#      y 0.95 (días con mezcla de formatos de check_number).
# ─────────────────────────────────────────────────────────────
print("=== S6a. Excluyendo tickets sin_ecuacion residuales ===")
RES_S[:] = [r for r in RES_S if not str(r["variante"]).startswith("S6")]
VAR_S[:] = [r for r in VAR_S if not str(r["nombre"]).startswith("S6")]
display(spark.sql("""
    SELECT periodo_prov,
           ROUND(AVG(p_sin_ecuacion), 4) AS p_sin_ecuacion_prom
    FROM tacobueno.discounts.tienda_variables
    WHERE en_universo
    GROUP BY periodo_prov
""").toPandas())
for periodo in PERIODOS:
    dd = agg_tickets(periodo, extra="AND NOT tb.sin_ecuacion")
    correr_variante("S6a", periodo, vars_desde_agg(dd))

print("\n=== S6b. Excluyendo tienda-días con formato mixto (0.05 - 0.95) ===")
n_mixto = {p: int(spark.sql(f"""
    SELECT COUNT(*) AS n
    FROM tacobueno.discounts.tienda_dia
    WHERE pct_formato_nuevo BETWEEN 0.05 AND 0.95
      AND periodo_prov = '{p}'
""").first()[0]) for p in PERIODOS}
display(pd.DataFrame([{"periodo_prov": p, "dias_mixtos": n} for p, n in n_mixto.items()]))
if sum(n_mixto.values()) == 0:
    print("No hay tienda-días con formato mixto en P1_estable ni P3 (solo en P2): "
          "el agrupamiento es idéntico a la base.")
    base_rows = {r["periodo_prov"]: r for r in RES_S if r["variante"] == "base"}
    for periodo in PERIODOS:
        RES_S.append({"variante": "S6b", "periodo_prov": periodo,
                      "n_tiendas": len(asig_base[periodo]),
                      "k_prop": K_BASE[periodo], "k_base": K_BASE[periodo],
                      "silueta": base_rows[periodo]["silueta"],
                      "ari_boot": base_rows[periodo]["ari_boot"],
                      "ari_vs_base": 1.0, "n_cambian": 0,
                      "nota": "sin días mixtos en el periodo; idéntico a la base"})
else:
    for periodo in PERIODOS:
        if n_mixto[periodo] == 0:
            continue
        dd = agg_tickets(periodo, extra="""
            AND NOT EXISTS (
                SELECT 1 FROM (SELECT store_id, fecha
                               FROM tacobueno.discounts.tienda_dia
                               WHERE pct_formato_nuevo BETWEEN 0.05 AND 0.95) mx
                WHERE mx.store_id = tb.store_id AND mx.fecha = tb.fecha)""")
        correr_variante("S6b", periodo, vars_desde_agg(dd))

# COMMAND ----------

# DBTITLE 1,S7: reacción con S1/S3
# ─────────────────────────────────────────────────────────────
# S7. Sensibilidad de la reacción (G1): modelo agrupado de
# log(tickets) sobre pct_promo con FE de tienda y (a) tendencia +
# FE de mes o (b) FE de semana ISO, EE agrupados por tienda, con
# las versiones S1 (sin pedidos grandes) y S3 (solo promo_td).
# Se compara el signo y la significancia con G1.
# ─────────────────────────────────────────────────────────────
import statsmodels.formula.api as smf

G1_REF = {("P1_estable", "A"): (0.1488, True), ("P1_estable", "B"): (0.0449, False),
          ("P3", "A"): (0.4042, True), ("P3", "B"): (0.2963, True)}

print("=== S7. Modelo agrupado (G1) con S1 y S3: pendiente por periodo ===")
resumen_S7 = []
for nombre in ["S1", "S3"]:
    for periodo in PERIODOS:
        dd = agg_S[(nombre, periodo)]
        d = (dd.groupby(["store_id", "fecha"])
               .agg(tickets=("tickets", "sum"), tp=("tickets_promo", "sum")).reset_index())
        d["semana"] = d["fecha"] - pd.to_timedelta(d["fecha"].dt.weekday, unit="D")
        sem = (d.groupby(["store_id", "semana"])
                 .agg(tickets=("tickets", "sum"), tp=("tp", "sum"),
                      dias=("fecha", "nunique")).reset_index())
        sem = sem[sem["dias"] == 7].copy()
        sem["pct_promo"] = sem["tp"] / sem["tickets"]
        sem["log_tickets"] = np.log(sem["tickets"].astype(float))
        sem["semana_f"] = sem["semana"].dt.strftime("%Y-%m-%d")
        sem["mes_f"] = sem["semana"].dt.month.astype(str)
        sem["trend"] = sem["semana"].rank(method="dense").astype(float)
        for spec, formula in [
            ("A: FE tienda + tendencia + FE mes",
             "log_tickets ~ pct_promo + C(store_id) + trend + C(mes_f)"),
            ("B: FE tienda + FE semana ISO",
             "log_tickets ~ pct_promo + C(store_id) + C(semana_f)")]:
            m = smf.ols(formula, data=sem).fit(
                cov_type="cluster", cov_kwds={"groups": sem["store_id"]})
            b, se = float(m.params["pct_promo"]), float(m.bse["pct_promo"])
            p_v = float(m.pvalues["pct_promo"])
            sig = bool(p_v < 0.05)
            ref_b, ref_sig = G1_REF[(periodo, spec[0])]
            mantiene = bool(np.sign(b) == np.sign(ref_b)) and (sig == ref_sig)
            resumen_S7.append({"variante": nombre, "periodo_prov": periodo,
                               "spec": spec, "pendiente": round(b, 4),
                               "ic95_lo": round(b - 1.96 * se, 4),
                               "ic95_hi": round(b + 1.96 * se, 4),
                               "p_valor": round(p_v, 4),
                               "G1_pendiente": ref_b,
                               "se_mantiene": mantiene})
            print(f"{nombre} / {periodo} [{spec}]: {b:+.4f} "
                  f"IC[{b - 1.96 * se:+.4f}, {b + 1.96 * se:+.4f}] p={p_v:.4f} | "
                  f"G1: {ref_b:+.4f} -> {'se mantiene' if mantiene else 'CAMBIA'}")
display(pd.DataFrame(resumen_S7))

# COMMAND ----------

# DBTITLE 1,S8: canales con S1/S3
# ─────────────────────────────────────────────────────────────
# S8. Sensibilidad de canales (H2): pct_promo por canal contra
# el promedio ponderado de la tienda, con las versiones S1 y S3.
# Se compara el orden de canales y el signo de cada diferencia
# contra H2 (base: P1 desconocido +8.0pp, salon +3.5, para_llevar
# -2.2; P3 digital +28.3, salon +10.9, para_llevar +5.6,
# drive_thru -2.8, delivery -7.9).
# ─────────────────────────────────────────────────────────────
H2_BASE = {"P1_estable": {"desconocido": 0.0798, "para_llevar": -0.0220, "salon": 0.0353},
           "P3": {"delivery_terceros": -0.0785, "digital_propio": 0.2827,
                  "drive_thru": -0.0281, "para_llevar": 0.0560, "salon": 0.1089}}

print("=== S8. H2 (pct_promo por canal vs tienda) con S1 y S3 ===")
resumen_S8 = []
for nombre in ["S1", "S3"]:
    for periodo in PERIODOS:
        dd = agg_S[(nombre, periodo)]
        tc = (dd.dropna(subset=["canal_grupo"])
               .groupby(["store_id", "canal_grupo"])
               .agg(tickets=("tickets", "sum"), tp=("tickets_promo", "sum")).reset_index())
        tc["pct"] = tc["tp"] / tc["tickets"]
        tt = tc.groupby("store_id")[["tickets", "tp"]].sum()
        tt["pct_tienda"] = tt["tp"] / tt["tickets"]
        tc = tc.merge(tt[["pct_tienda"]], left_on="store_id", right_index=True)
        tc["dif"] = tc["pct"] - tc["pct_tienda"]
        med = tc.groupby("canal_grupo")["dif"].median().round(4)
        base = H2_BASE[periodo]
        comunes = [c for c in base if c in med.index]
        signos_ok = bool(all(np.sign(med[c]) == np.sign(base[c]) for c in comunes))
        orden_ok = bool(sorted(comunes, key=lambda c: med[c])
                        == sorted(comunes, key=lambda c: base[c]))
        resumen_S8.append({"variante": nombre, "periodo_prov": periodo,
                           "n_canales": len(comunes),
                           "signos_se_mantiene": signos_ok,
                           "orden_se_mantiene": orden_ok,
                           "resultado": ("se mantiene" if signos_ok and orden_ok else "cambia")})
        print(f"\n--- {nombre} / {periodo} ---")
        display(pd.DataFrame({"dif_mediana": med, "dif_base": pd.Series(base)}).round(4))
        print(f"Signos: {'se mantienen' if signos_ok else 'CAMBIAN'} | "
              f"Orden de canales: {'se mantiene' if orden_ok else 'CAMBIA'}")
resumen_S8_df = pd.DataFrame(resumen_S8)

# COMMAND ----------

# DBTITLE 1,S9: tabla resumen final
# ─────────────────────────────────────────────────────────────
# S9. Tabla resumen final: una fila por variante (base, S1-S6) y
# periodo, con tiendas en universo, k propuesto, silueta, ARI de
# estabilidad bootstrap, ARI contra la base, tiendas que cambian
# de grupo y marca de robustez (ARI >= 0.7 y mismo k). Segunda
# tabla: S7 (reacción) y S8 (canales) con "se mantiene" o "cambia".
# ─────────────────────────────────────────────────────────────
print("=== S9a. Resumen de variantes del agrupamiento ===")
res9 = pd.DataFrame(RES_S)
res9["robusto"] = ((res9["ari_vs_base"].fillna(0) >= 0.7)
                  & (res9["k_prop"] == res9["k_base"]))
cols9 = ["variante", "periodo_prov", "n_tiendas", "k_prop", "k_base",
         "silueta", "ari_boot", "ari_vs_base", "n_cambian", "robusto"]
if "nota" in res9.columns:
    cols9.append("nota")
display(res9[cols9])
print("robusto = ARI contra la base >= 0.7 y mismo k propuesto que la base "
      "(P1_estable: 4; P3: 5 sin la 7584).")

print("\n=== S9b. S7 (reacción por semana, G1) y S8 (canales, H2) ===")
display(pd.DataFrame(resumen_S7)[["variante", "periodo_prov", "spec", "pendiente",
                                   "ic95_lo", "ic95_hi", "p_valor", "G1_pendiente",
                                   "se_mantiene"]])
display(resumen_S8_df)

# COMMAND ----------

# DBTITLE 1,S10: tiendas inestables
# ─────────────────────────────────────────────────────────────
# S10. Tiendas inestables: las que cambian de grupo en 3 o más
# variantes (con etiquetas alineadas a los grupos base). Son las
# candidatas a frontera y no deben llevar nombre de perfil.
# ─────────────────────────────────────────────────────────────
print("=== S10. Tiendas que cambian de grupo en 3 o más variantes ===")
for periodo in PERIODOS:
    variantes = [r for r in VAR_S if r["periodo"] == periodo
                 and r["nombre"] != "base" and r["asignacion"] is not None]
    filas = []
    for sid, gb in asig_base[periodo].items():
        n_camb, grupos = 0, {}
        for r in variantes:
            if sid not in r["asignacion"].index:
                continue
            inv = {v: k for k, v in r["mapeo"].items()}
            g_alt = inv.get(r["asignacion"][sid], r["asignacion"][sid])
            grupos[r["nombre"]] = int(g_alt)
            if g_alt != gb:
                n_camb += 1
        if n_camb >= 3:
            filas.append({"store_id": sid, "grupo_base": int(gb),
                          "n_variantes_cambia": n_camb, **grupos})
    print(f"\n--- {periodo} ({len(variantes)} variantes comparadas) ---")
    if filas:
        tabla_s10 = (pd.DataFrame(filas)
                     .sort_values(["n_variantes_cambia", "grupo_base", "store_id"],
                                  ascending=[False, True, True])
                     .reset_index(drop=True))
        display(tabla_s10)
        print(f"{len(tabla_s10)} tiendas de {len(asig_base[periodo])} cambian en 3+ variantes.")
    else:
        print("Ninguna tienda cambia de grupo en 3 o más variantes.")
print("Estas tiendas son de frontera: no deben recibir nombre de perfil en la slide.")
print("Nota: en P3, S5_estricto propone k=2; sus grupos alternativos solo pueden ser "
      "0 o 1 (mapeo greedy contra los grupos base), y S5_laxo es idéntica a la base "
      "(ARI = 1), por lo que nunca marca cambios.")

# COMMAND ----------

# DBTITLE 1,Sección: efectos en el G3 en P1
# MAGIC %md
# MAGIC ## Efectos en el G3 en P1
# MAGIC
# MAGIC **Teoría a evaluar:** las promociones fuertes no pueden tener efectos negativos en las ventas totales.
# MAGIC
# MAGIC **Contexto del G3 (D1-D3):** el cluster k=4 de P1_estable se construyó sobre `pct_promo`, `desc_por_ticket_promo`, `razon_desc` y `p_desayuno` (RobustScaler). El G3 (23 tiendas) es el grupo con descuento más profundo: `razon_desc` y `desc_por_ticket_promo` son las variables que mejor lo separan (epsilon² 0.62 y 0.51; Cliff delta de ±1 contra los demás grupos). Evidencia actual de E6: la pendiente de `pct_promo` sobre log(tickets) es positiva y sostenida (+0.58), pero sobre log(venta_neta) es levemente negativa (-0.02) con IC bootstrap que incluye 0. La teoría está en juego exactamente ahí.
# MAGIC
# MAGIC **Formalización:** H_teoria: en el G3, el efecto de `pct_promo` sobre log(venta_neta) es >= 0. Se rompe solo con evidencia de un efecto negativo sostenido (IC 95% unilateral que excluye 0 por abajo); un IC que incluye 0 NO confirma la teoría, solo indica falta de potencia (ver T8).
# MAGIC
# MAGIC **Pruebas propuestas** (todas factibles con los datos ya construidos: `semana_iso`, `pendientes`, `tienda_dia`, `tienda_dia_canal`, `tienda_variables`):
# MAGIC
# MAGIC 1. **T1 - Pendiente aislada del G3 (extensión de E2/E3).** Bootstrap 95% sobre las 23 tiendas del G3 para la pendiente de venta_neta y de tickets, reportando el percentil 5 unilateral. *Se rompe la teoría si P5 < 0 en venta_neta.*
# MAGIC
# MAGIC 2. **T2 - Modelo agrupado solo G3 (extensión de G2).** log(venta_neta) ~ pct_promo + FE tienda + FE semana ISO + tendencia, con errores agrupados por tienda y p-valor unilateral. *Los FE de semana controlan la estacionalidad común del periodo; se rompe si el extremo superior del IC queda < 0.*
# MAGIC
# MAGIC 3. **T3 - Semanas de promo fuerte vs normal dentro del G3.** Definir promo fuerte semanal (pct_promo >= P75 del grupo, o pct_promo x desc_por_ticket_promo como proxy de profundidad) y comparar log(venta_neta) de semanas fuertes vs débiles con Wilcoxon pareado por tienda. *Se rompe si la diferencia de medianas (fuerte - débil) es < 0 de forma sostenida.*
# MAGIC
# MAGIC 4. **T4 - Placebo y rezago en G3 (patrón E4).** Repetir el placebo (promo de la semana siguiente) y el rezago (semana previa) solo con las tiendas del G3. *Si el placebo es significativo, la pendiente negativa refleja marketing reactivo (promocionan cuando venden menos) y no daño de la promo; la teoría solo se evalúa con un placebo limpio.*
# MAGIC
# MAGIC 5. **T5 - Descomposición del total.** venta_neta = tickets x ticket mediano: estimar también la pendiente de log(ticket_mediano) en G3. *Un total plano con tickets al alza implica dilución del ticket (más tráfico, menor gasto por visita); confirmar que el efecto neto queda >= 0 aunque el ticket medio caiga.*
# MAGIC
# MAGIC 6. **T6 - G3 contra el resto como control.** Mann-Whitney de pendientes G3 vs no-G3, y diff-in-diff simple: mismas semanas ISO, G3 vs otros grupos. *Aísla la reacción propia del G3 de la estacionalidad del periodo; se rompe si el G3 cae más que el resto en semanas de alta promo.*
# MAGIC
# MAGIC 7. **T7 - Mezcla de canales y franjas en G3 (patrón H).** Con tienda_dia_canal y las franjas de tienda_dia: verificar si la promo desplaza ventas entre canales (salón vs digital) o franjas (p_desayuno es variable del cluster). *El total puede sostenerse mientras un canal o franja se deteriora: la teoría del "total" no cubre ese caso, hay que documentarlo.*
# MAGIC
# MAGIC 8. **T8 - Potencia y MDD del G3 (patrón F4).** Con 23 tiendas y ~29 semanas, calcular el efecto mínimo detectable sobre log(venta_neta). *Si el MDD supera el umbral de negocio relevante (p. ej. 3%), solo se puede acotar el efecto ("no peor que -X%"), no afirmar que es no negativo.*
# MAGIC
# MAGIC **Criterio global:** la teoría se sostiene solo si T1-T3 no encuentran efecto negativo sostenido Y T4 pasa el placebo limpio; se rompe con cualquier IC unilateral que excluya 0 por abajo en venta_neta. T5-T8 califican la interpretación (dilución del ticket, canales, potencia estadística).

# COMMAND ----------

# DBTITLE 1,T0: justificación de la hipótesis G3
# ─────────────────────────────────────────────────────────────
# T0. Justificación rápida de la hipótesis (no es la batería completa):
# ¿existe señal suficiente en el G3 de P1_estable para merecer el análisis?
#  a) Pendientes por tienda (patrón E2: log(y) ~ pct_promo + tendencia + FE mes)
#     para tickets y venta_neta, con IC bootstrap 95% sobre tiendas.
#  b) Contraste pareado dentro de cada tienda: semanas de promo alta
#     (tercil superior) vs baja (tercil inferior) sobre log(venta_neta),
#     Wilcoxon signed-rank.
#  c) Gráfico tienda-semana del G3: intensidad de promo vs venta neta.
# Reutiliza asig_p1 de sesión si existe; si no, reproduce D1 (determinista).
# ─────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from scipy.stats import wilcoxon

TBL_TD = "tacobueno.discounts.tienda_dia"
TBL_TV = "tacobueno.discounts.tienda_variables"
V_BASE = ["pct_promo", "desc_por_ticket_promo", "razon_desc", "p_desayuno"]
MIN_SEMANAS = 12

# --- Grupo del G3 ---
if "asig_p1" in dir():
    asig = asig_p1.copy()
    g3_label = 3
else:
    from sklearn.preprocessing import RobustScaler
    from sklearn.cluster import KMeans
    pv = spark.sql(f"""SELECT store_id, {', '.join(V_BASE)} FROM {TBL_TV}
                       WHERE en_universo AND periodo_prov = 'P1_estable'""").toPandas()
    for c in V_BASE:
        pv[c] = pv[c].astype(float)
    pv["store_id"] = pv["store_id"].astype(str)
    Xp = pd.DataFrame(RobustScaler().fit_transform(pv[V_BASE]),
                      columns=V_BASE, index=pv["store_id"])
    km = KMeans(n_clusters=4, n_init=20, random_state=42).fit(Xp.values)
    asig = pd.DataFrame({"store_id": Xp.index, "grupo": km.labels_})
    # robusto a permutación de etiquetas: el G3 es el de mayor descuento
    med = pv.merge(asig, on="store_id").groupby("grupo")["desc_por_ticket_promo"].median()
    g3_label = int(med.idxmax())
    print(f"(D1 reproducido: G3 = etiqueta {g3_label}, "
          f"{int((asig['grupo'] == g3_label).sum())} tiendas)")
asig["store_id"] = asig["store_id"].astype(str)
grupos_map = asig.set_index("store_id")["grupo"]

# --- tienda-semana de P1_estable (patrón E1) ---
sdf = spark.sql(f"""
    WITH uni AS (SELECT store_id FROM {TBL_TV}
                 WHERE en_universo AND periodo_prov = 'P1_estable')
    SELECT td.store_id,
           TRUNC(td.fecha, 'WEEK')  AS semana,
           SUM(td.tickets)          AS tickets,
           SUM(td.tickets_promo)    AS tickets_promo,
           SUM(td.venta_neta)       AS venta_neta,
           COUNT(*)                 AS dias
    FROM {TBL_TD} td JOIN uni ON td.store_id = uni.store_id
    WHERE td.periodo_prov = 'P1_estable'
      AND NOT td.is_partial_day AND NOT td.is_low_coverage_store
    GROUP BY td.store_id, TRUNC(td.fecha, 'WEEK')
""").toPandas()
sdf["semana"] = pd.to_datetime(sdf["semana"])
sdf = sdf[sdf["dias"] == 7].copy()
sdf["pct_promo"] = sdf["tickets_promo"] / sdf["tickets"]
sdf["mes"] = sdf["semana"].dt.month
sdf["grupo"] = sdf["store_id"].map(grupos_map)
g3 = sdf[sdf["grupo"] == g3_label].copy()
print(f"G3: {g3['store_id'].nunique()} tiendas, {len(g3)} tienda-semanas "
      "(semanas de 7 días completos)")

# --- a) Pendientes por tienda: log(y) ~ pct_promo + tendencia + FE mes (OLS numpy) ---
def pendiente(g, obj):
    g = g.sort_values("semana").reset_index(drop=True)
    if len(g) < MIN_SEMANAS or g["pct_promo"].std(ddof=0) < 1e-8:
        return np.nan
    y = np.log(g[obj].astype(float).values)
    D = pd.get_dummies(g["mes"], prefix="m", drop_first=True).astype(float).values
    Xd = np.column_stack([np.ones(len(g)), g["pct_promo"].astype(float).values,
                          np.arange(len(g), dtype=float), D])
    beta, *_ = np.linalg.lstsq(Xd, y, rcond=None)
    return beta[1]

rng = np.random.default_rng(42)
filas = []
for obj in ["tickets", "venta_neta"]:
    pend = pd.Series({sid: pendiente(g, obj) for sid, g in g3.groupby("store_id")}).dropna()
    boots = np.median(rng.choice(pend.values, size=(1000, len(pend)), replace=True), axis=1)
    lo, hi = np.percentile(boots, [2.5, 97.5])
    filas.append({"métrica G3": f"pendiente pct_promo → log({obj})",
                  "n": len(pend), "valor": round(float(pend.median()), 4),
                  "ic95_lo": round(float(lo), 4), "ic95_hi": round(float(hi), 4),
                  "% tiendas positivas": round(float((pend > 0).mean()), 3)})

# --- b) Semanas promo alta vs baja (tercil dentro de cada tienda) ---
dif = []
for sid, g in g3.groupby("store_id"):
    q33, q67 = g["pct_promo"].quantile([1/3, 2/3])
    baja = g[g["pct_promo"] <= q33]
    alta = g[g["pct_promo"] >= q67]
    if len(baja) >= 2 and len(alta) >= 2:
        dif.append(np.log(alta["venta_neta"].astype(float)).median()
                   - np.log(baja["venta_neta"].astype(float)).median())
dif = np.asarray(dif)
stat, p_w = wilcoxon(dif)
filas.append({"métrica G3": "Δ log(venta_neta): semanas promo alta vs baja (tercil)",
              "n": len(dif), "valor": round(float(np.median(dif)), 4),
              "ic95_lo": np.nan, "ic95_hi": np.nan,
              "% tiendas positivas": round(float((dif > 0).mean()), 3)})

tabla_t0 = pd.DataFrame(filas)
print("\n=== T0. G3 (P1_estable): ¿hay señal que justifique la hipótesis? ===")
print(f"Wilcoxon pareado (promo alta vs baja sobre log(venta_neta)): p = {p_w:.4f}")
display(tabla_t0)

# --- c) Gráfico tienda-semana G3: intensidad promo vs venta neta ---
x = g3["pct_promo"].astype(float).values
y = np.log(g3["venta_neta"].astype(float).values)
b1, b0 = np.polyfit(x, y, 1)
fig, ax = plt.subplots(figsize=(6, 4.8))
ax.scatter(100 * x, y, s=14, alpha=0.45, color="#4C6E91", edgecolor="none")
xs = np.linspace(x.min(), x.max(), 50)
ax.plot(100 * xs, b0 + b1 * xs, color="#E4572E", linewidth=3,
        label=f"efecto por +10 pts de promo: {100 * (np.exp(0.1 * b1) - 1):+.1f}% venta_neta")
ax.set_xlabel("promo (% de tickets de la semana)", fontsize=13)
ax.set_ylabel("log(venta_neta) semanal", fontsize=13)
ax.set_title(f"G3 (n={g3['store_id'].nunique()} tiendas): venta semanal vs promo",
             fontsize=13, fontweight="bold")
ax.tick_params(labelsize=11)
ax.legend(fontsize=10)
plt.tight_layout()
plt.show()