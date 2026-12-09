# Hallazgos del EDA — Taco Bueno

Cifras extraídas de las corridas de los notebooks en `etl_taco_bueno/src/etl_taco_bueno/explorations/eda/`.
Reglas de lectura: moneda **USD** (tickets promedio $13–15, descuentos $3–4 por ticket promo); periodo **P3** (≥ 2026-02-01, POS nuevo) es el periodo reportable; P1 (< 2025-11-01) y P2 (nov–ene, transición) solo como contexto. Un ticket = `store_id | fecha | check_number`; promo = `total_discount > 0` o ajuste de precio negativo.

## 1. Calidad: el desfase de fecha y el día parcial

Todos los archivos CSV tienen la fecha del archivo un día ADELANTADA respecto a la fecha de negocio (`fecha_archivo = fecha_negocio + 1` en 597/597 archivos). Consecuencia: el día "de pocas tiendas" cae un día antes del feriado real — 2025-11-26 (miércoles en datos) tiene solo 36 tickets en 2 tiendas contra ~21,292 tickets en 112 tiendas el 2025-11-27 (Thanksgiving real), y el día corta a las 14:00. Antes de usar día de la semana hay que aplicar shift `fecha + 1`. Otros huecos: 2026-07-01 y 2026-07-02 sin filas, y diciembre 2025 con solo 22 días de cobertura.

- Fuente: `explorations/eda/01_calidad` (secciones 2.1–2.5) y `explorations/eda/08_estacionalidad`.

## 2. Promos: cambio de registro del POS y alcance real

El POS cambió el registro de promociones entre nov 2025 y feb 2026: `check_number` pasa de 6 a 14 dígitos, desaparecen las líneas `Discount` (1.62M en 2025) y las filas `void`, y `item_discount` queda en 0 desde feb 2026 — `total_discount > 0` es la única señal comparable, y desde feb 2026 el 100% de los tickets con descuento ya no tiene línea `Discount`. Aun así la participación es continua: **6.5–7.9% de tickets con descuento en feb–sep 2026 (P3)** contra 21.3/18.9/14.5% en ene–mar 2025 (lanzamiento). Un segundo mecanismo, las líneas `price_adjustment` ("Item Promo", sufijos Coupon/OrderReduction/Bogo), pasa de 12 en 2025 a un pico de 58,904 en may 2026 y cubre como máximo ~8% de los tickets. Alrededor del 90% de los tickets no usa ninguna promoción.

- Consulta origen (participación mensual, `mv_promo_resumen_mes`): `SELECT anio_mes, tickets, tickets_promo, pct_promo, monto_desc_total, desc_por_ticket_promo FROM tacobueno.gold.mv_promo_resumen_mes ORDER BY anio_mes` → sep 2026: 10.52% promo, $272,393 descuento, $4.17/ticket promo.
- Fuente: `explorations/eda/02_promos` (tablas de hallazgos 1–12).

## 3. Perfiles: cuatro tipos de tienda que no predicen el retorno

Con KMeans (k=4, RobustScaler) sobre `tienda_variables` en P1_estable: **G0 Breakfast (14 tiendas)**, **G1 Typical (50, la mitad de los tickets)**, **G2 Promo lovers (22, promos frecuentes pero someras: 11.8%)** y **G3 Deep discounters (23, descuentos profundos e infrecuentes: $5.76/ticket)**. En P3 (k=5, sin la tienda 7584, outlier en percentil 99 de profundidad de descuento) las promociones mueven tickets (+0.485 de pendiente mediana) y apenas revenue (+0.035). Pero los clusters NO predicen la sensibilidad: Kruskal-Wallis p=0.181 (tickets) y p=0.517 (revenue) — el clustering dice CÓMO usan las promos, no cuánto retorno obtienen, lo que motiva el modelo de retorno por segmento en lugar del perfil descriptivo.

- Fuente: `explorations/eda/04_perfiles` (reproduce el clustering de `explorations/eda/03_promos_react`; OLS por tienda `log(venta) ~ pct_promo + tendencia + C(mes)`).

## 4. Lift: las promos compraron tráfico, no gasto

En el lanzamiento (P1_lanzamiento) la promoción compró tráfico: 17% de tickets con promo, 5.1% de descuento sobre lista y pico de ~25K tickets/día, pero con el ticket promedio más bajo de la serie ($12.46). En P2 el tráfico cayó −6.5% y el ticket subió a $13.30; en P3 el ticket es $13.50. La intensidad vuelve a subir (21.3% ene 2025 → 6.8% dic 2025 → **10.5% sep 2026**) pero con descuentos más someros por ticket promo (~$3.30 en P3 vs ~$4.20 en 2025).

- Consulta origen (`mv_tienda_dia_canal`): `SELECT periodo_prov, sum(tickets)/count(DISTINCT fecha) AS tickets_por_dia, sum(venta_neta)/sum(tickets) AS ticket_promedio, 100.0*sum(tickets_promo)/sum(tickets) AS pct_promo FROM tacobueno.gold.mv_tienda_dia_canal GROUP BY periodo_prov`.
- Fuente: `explorations/eda/05_lift` (celdas "Period comparison" y "Key findings").

## 5. Canibalización: salón pierde ticket mientras la cadena lo gana

De dic 2025 a sep 2026 el salón escaló promos y perdió valor: % de tickets con promo 12.4% → 22.7%, profundidad de descuento 2.86% → 7.15% sobre lista, y ticket promedio $15.09 → $13.15 (−13%), mientras el ticket promedio de toda la cadena SUBÍA — descarta efecto de precios/menú chain-wide y deja la caída como específica del canal salón. El cuadrante tienda-semana lo confirma: 26.9% de tiendas P1 y 23.9% de P3 tienen más volumen + menos revenue, y 45.4% (P1) / 25.7% (P3) pierden ambos.

- Consulta origen (salón mensual, `mv_tienda_dia_canal`): `SELECT anio_mes, sum(venta_neta)/sum(tickets) AS avg_ticket, 100.0*sum(tickets_promo)/sum(tickets) AS promo_pct, 100.0*sum(monto_desc_total)/sum(ventas_lista) AS depth_pct FROM tacobueno.gold.mv_tienda_dia_canal WHERE canal_grupo='salon' GROUP BY anio_mes`.
- Fuente: `explorations/eda/06_canibalizacion` (gráficos "tijeras" y dosis-respuesta); cuadrantes en `explorations/eda/04_perfiles` Fig 5.

## 6. Asignación: dónde rinde el dólar de descuento (P3)

**Canal:** drive_thru genera **$58.5 de venta por cada $1 de descuento** a escala ($46.2M de venta con $790K de descuento); para_llevar $23.1; salón solo **$15.5** con $831K de descuento (colapsó desde $19.6 en lanzamiento); digital_propio $11.0 (el más dependiente de promos: 37.8% de tickets); delivery_terceros corre sin promos (0.03–0.06% sobre lista, ~$0.43/ticket promo) — sin comparables, se excluye del modelo causal. **Día de semana:** el lunes concentra **$459K de gasto en descuento (casi el doble que cualquier otro día) con la PEOR eficiencia ($24.6/$)** y el mayor % promo (14.2%); jue–sáb entregan $46.5–49.6/$. **Tiendas:** de 95 que subieron su gasto diario de descuento (P3 vs P2), la mediana obtiene $2.9 de venta por $ extra, pero **29 (31%) gastaron más y perdieron venta** (peor: 7059 con −$74/$; top: 8758 con $70/$ y 9885 con $21/$) — la oportunidad de reasignación más clara.

- Consulta origen (eficiencia por canal, P3): `SELECT canal_grupo, sum(venta_neta) AS venta, sum(monto_desc_total) AS desc, sum(venta_neta)/sum(monto_desc_total) AS venta_por_dolar FROM tacobueno.gold.mv_tienda_dia_canal WHERE periodo_prov='P3' GROUP BY canal_grupo`.
- Fuente: `explorations/eda/07_asignacion` (celdas "Channel efficiency SQL", "Day of week efficiency SQL", "Store marginal efficiency SQL").

## 7. Estacionalidad: suave, y el "dip" de diciembre es cobertura

La estacionalidad es MILD: normalizada por tienda-día, el ingreso mensual se mueve solo entre **índice 90–106** (pico abr–may 2025 en 105–106; valle ene–feb en 90–92). El "dip" de dic 2025 (−17% en bruto) es un artefacto de cobertura (solo 22 días reportados) — normalizado, diciembre es índice 103. Like-for-like 2026 vs 2025 es plano-a-decliniente: mar −1.9%, abr −3.7%, may −7.7%, jun −4.1%, jul −3.2%, ago +1.2%, sep −0.9%; el crecimiento de 2026 viene de cobertura (108 → 115 tiendas reportando), no de demanda por tienda — las ganancias de P3 en gran parte compensan esa caída. Solo 3 de 21 meses quedan fuera del grupo de alta demanda (feb 2025 = 92, ene 2026 = 90, may 2026 = 98).

- Consulta origen (índice mensual): `SELECT anio_mes, sum(venta_neta)/count(DISTINCT concat(store_id,'-',fecha)) AS rev_por_tienda_dia, ... FROM tacobueno.gold.mv_tienda_dia_canal GROUP BY anio_mes` (completa en el notebook).
- Fuente: `explorations/eda/08_estacionalidad` (celdas "Monthly normalized demand SQL", "Like-for-like YoY SQL", "Seasonality findings").

## 8. Confounding: el efecto de revenue en P3 es casi todo estacional

Con controles de semana (FE), el efecto aparente de las promos sobre revenue en P3 cae de 0.125 a 0.021 (**−83%** — casi enteramente estacional), y el de tickets cae de 0.433 a 0.319 (−26%). En P1 el revenue sigue significativamente negativo incluso con controles (−0.301 → −0.243, IC 95% excluye 0). Conclusión metodológica: las comparaciones crudas de P3 sobreestiman el retorno; el modelo causal (terciles de intensidad dentro de tienda + placebo + LinearDML/EF) es necesario antes de reasignar presupuesto.

- Fuente: `explorations/eda/04_perfiles` (Fig 4, especificaciones "FE store + trend + month" vs "FE store + week", errores cluster por tienda).

---

*Nota: cifras de salón/canal provienen de `tacobueno.gold.mv_tienda_dia_canal` y `mv_promo_resumen_mes` con la regla de exclusión aplicada (flag_inconsistente=1 o flag_total_cero=1 sin ecuación). Los notebooks `04_perfiles`/`03_promos_react` usan las tablas pre-bundle `tacobueno.discounts.*` con las mismas reglas.*