-- ════════════════════════════════════════════════════════════════
-- Capa GOLD — Taco Bueno
-- Vista materializada: mv_panel_franja
-- Grano: 1 fila por store_id + fecha + canal_grupo + franja.
-- Fuente: tacobueno.gold.mv_tickets_base.
-- Solo P3 (fecha >= 2026-02-01, POS nuevo) y tickets NO excluidos.
-- Misma regla de exclusión que mv_tienda_dia / mv_tienda_dia_canal:
--   flag_inconsistente = 1 OR (flag_total_cero = 1 AND sin_ecuacion).
-- franja: sin_hora (solo hora nula), desayuno (5-10), almuerzo (11-13),
--   tarde (14-16), cena (17-20), noche (resto, incluida hora 0).
-- profundidad = monto_desc_total / ventas_lista.
-- ════════════════════════════════════════════════════════════════
CREATE OR REFRESH MATERIALIZED VIEW tacobueno.gold.mv_panel_franja
CLUSTER BY (store_id, fecha)
COMMENT 'Gold: 1 fila por tienda, día, canal y franja (solo P3, tickets no excluidos). Base del panel para el modelo de retorno por $1 de descuento.'
AS
WITH base AS (
    SELECT
        store_id,
        fecha,
        canal_grupo,
        hora,
        dow_spark,
        tiene_promo,
        venta_neta_prod,
        sub_prod,
        monto_desc_total,
        (flag_inconsistente = 1 OR (flag_total_cero = 1 AND sin_ecuacion)) AS excluir,
        CASE
            WHEN hora IS NULL               THEN 'sin_hora'
            WHEN hora BETWEEN 5 AND 10      THEN 'desayuno'
            WHEN hora BETWEEN 11 AND 13     THEN 'almuerzo'
            WHEN hora BETWEEN 14 AND 16     THEN 'tarde'
            WHEN hora BETWEEN 17 AND 20     THEN 'cena'
            ELSE 'noche'   -- incluye la hora 0
        END AS franja
    FROM tacobueno.gold.mv_tickets_base
    WHERE fecha >= DATE '2026-02-01'   -- P3: POS nuevo
),
agg AS (
    SELECT
        store_id,
        fecha,
        canal_grupo,
        franja,
        MAX(dow_spark)                                                   AS dow_spark,
        SUM(CASE WHEN NOT excluir THEN 1 ELSE 0 END)                     AS tickets,
        SUM(CASE WHEN NOT excluir AND tiene_promo THEN 1 ELSE 0 END)     AS tickets_promo,
        COALESCE(SUM(CASE WHEN NOT excluir THEN venta_neta_prod END), 0)  AS venta_neta,
        COALESCE(SUM(CASE WHEN NOT excluir THEN sub_prod END), 0)         AS ventas_lista,
        COALESCE(SUM(CASE WHEN NOT excluir THEN monto_desc_total END), 0) AS monto_desc_total
    FROM base
    GROUP BY store_id, fecha, canal_grupo, franja
)
SELECT
    store_id,
    fecha,
    canal_grupo,
    franja,
    dow_spark,
    tickets,
    tickets_promo,
    venta_neta,
    ventas_lista,
    monto_desc_total,
    CASE WHEN ventas_lista > 0 THEN ROUND(monto_desc_total / ventas_lista, 4) END AS profundidad
FROM agg
WHERE tickets > 0