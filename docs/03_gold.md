# Fase 3: Gold (vistas materializadas de consumo)

**Objetivo:** pasar del grano de línea de menú al grano de **ticket** y, desde ahí, construir agregados por tienda, día, canal, periodo y mes con métricas de promoción listas para dashboards y para segmentar tiendas.

| | |
|---|---|
| **Entrada** | `tacobueno.tickets.tickets_silver` |
| **Salida** | 5 vistas materializadas en `tacobueno.gold` |
| **Código** | `transformations/gold/01…06_*.sql` (SQL de SDP) |
| **Origen de la lógica** | Notebook `explorations/000_promos.ipynb` (y `02_promo_react`, que no está en el repositorio) |

## 1. Dependencias

```mermaid
flowchart TD
    S[tickets_silver] --> TB[02 · mv_tickets_base<br/>ticket]
    TB --> TD[03 · mv_tienda_dia<br/>tienda × día]
    TB --> TDC[04 · mv_tienda_dia_canal<br/>tienda × día × canal]
    TB --> PR[06 · mv_promo_resumen_mes<br/>mes]
    TD --> TV[05 · mv_tienda_variables<br/>tienda × periodo]
```

| Archivo | Objeto | Grano | Lee de |
|---|---|---|---|
| `01_gold_setup.sql` | (sin sentencia) | — | — |
| `02_mv_tickets_base.sql` | `mv_tickets_base` | 1 ticket | `tickets_silver` |
| `03_mv_tienda_dia.sql` | `mv_tienda_dia` | tienda × día | `mv_tickets_base` |
| `04_mv_tienda_dia_canal.sql` | `mv_tienda_dia_canal` | tienda × día × `canal_grupo` | `mv_tickets_base` |
| `05_mv_tienda_variables.sql` | `mv_tienda_variables` | tienda × `periodo_prov` | `mv_tienda_dia` |
| `06_mv_promo_resumen_mes.sql` | `mv_promo_resumen_mes` | `anio_mes` | `mv_tickets_base` |

> **`01_gold_setup.sql`** solo contiene comentarios. `CREATE SCHEMA` no está permitido dentro de un pipeline SDP, así que `tacobueno.gold` se crea a mano antes de la primera ejecución (ver el README).

---

## 2. `mv_tickets_base`: un registro por ticket

Agrega las líneas de `tickets_silver` por `ticket_id = store_id | fecha | check_number`. Se refresca como máximo una vez al día (`TRIGGER ON UPDATE AT MOST EVERY INTERVAL 1 DAY`).

### Campos de ticket

`total`, `total_discount`, `tax`, `pop` y `begin_time` se repiten en cada línea del ticket, así que se toman con `MAX()`. Los pocos tickets con más de un valor distinto (~0.0005 %) quedan marcados en `flag_inconsistente`.

### Columnas

| Grupo | Columnas | Definición |
|---|---|---|
| **Llave e identificación** | `ticket_id`, `store_id`, `fecha`, `check_number`, `anio_mes` | |
| **Tiempo** | `hora`, `begin_time`, `ts_ticket`, `dia_semana_orig`, `dow_spark` | `ts_ticket` = `MIN(transaction_ts)`; `dow_spark` = `DAYOFWEEK(fecha)` (1 = domingo) |
| **Formato POS** | `len_check_number` | 6 caracteres = POS anterior, 14 = POS nuevo |
| **Canal** | `pop`, `canal_grupo` | Ver la tabla de canales abajo |
| **Montos del ticket** | `total`, `total_discount`, `tax` | `MAX` por ticket |
| **Montos de líneas** | `sub_prod`, `sub_otros`, `adj`, `item_disc_prod`, `item_disc_all` | `sub_prod` = Σ qty × precio de `product`; `sub_otros` = donación + delivery + propina; `adj` = Σ de `price_adjustment` |
| **Ajustes por tipo** | `adj_coupon`, `adj_orderreduction`, `adj_bogo`, `adj_otro` y sus conteos `n_adj_*` | El tipo se toma del sufijo entre paréntesis al final de `pos_code`, por ejemplo `(Coupon)` |
| **Derivados** | `venta_neta_prod`, `monto_desc_total` | `sub_prod + adj − total_discount`; `total_discount + |adj|` |
| **Conteos** | `n_items`, `max_qty`, `n_lineas`, `n_lineas_prod`, `n_modifier`, `n_void`, `n_donation`, `n_delivery_fee`, `n_tip`, `n_lineas_discount` | `n_items` = Σ `quantity` de productos (comparable entre años) |
| **Promoción** | `promo_td`, `promo_adj`, `tiene_promo` | Ver el glosario en `00_proceso_de_datos.md` |
| **Ecuaciones** | `d_e1`, `d_e3`, `cumple_e1`, `cumple_e3`, `cumple_alguna`, `sin_ecuacion` | Tolerancia de $0.015 |
| **Calidad** | `flag_inconsistente`, `flag_total_cero`, `is_partial_day`, `is_low_coverage_store` | |
| **Periodo** | `periodo` | `P1` / `P2` / `P3` |

### Mapeo `pop` → `canal_grupo`

| `pop` | `canal_grupo` |
|---|---|
| `Drive Thru` | `drive_thru` |
| `To Go`, `Carry Out` | `para_llevar` |
| `Inside`, `Dine-In` | `salon` |
| `Mobile`, `Online` | `digital_propio` |
| `Online: DoorDash`, `Online: UberEats`, `Online: GrubHub`, `Online: Zipline` | `delivery_terceros` |
| `3` | `desconocido` |
| Cualquier otro | `otro` |

---

## 3. `mv_tienda_dia`: tienda por día

Aplica la **regla de exclusión** (`flag_inconsistente = 1 OR (flag_total_cero = 1 AND sin_ecuacion)`) y agrega solo los tickets no excluidos.

Columnas que agrega:

- **`periodo_prov`**: `P1_lanzamiento`, `P1_estable`, `P2` o `P3`.
- **`franja`**: `desayuno`, `almuerzo`, `tarde`, `cena`, `noche` o `sin_hora`.
- **`formato_nuevo`**: `len_check_number >= 14`.

| Grupo | Métricas |
|---|---|
| Conteos | `tickets`, `tickets_excluidos`, `tickets_promo`, `tickets_promo_td`, `tickets_promo_adj`, `t_sin_ecuacion` (residual, solo no excluidos), `t_formato_nuevo` |
| Proporciones | `pct_promo`, `pct_formato_nuevo` (4 decimales) |
| Montos | `ventas_lista` (Σ `sub_prod`), `venta_neta`, `n_items`, `monto_desc_total`, `ticket_mediano` (mediana aproximada de `venta_neta_prod`) |
| Por canal | `t_drive_thru`, `t_para_llevar`, `t_salon`, `t_digital_propio`, `t_delivery_terceros`, `t_desconocido`, `t_otro` |
| Por franja | `t_desayuno`, `t_almuerzo`, `t_tarde`, `t_cena`, `t_noche`, `t_sin_hora` |
| Otros | `t_pedido_grande` (`max_qty >= 10`), `t_total_cero` |
| Contexto | `dow_spark`, `is_partial_day`, `is_low_coverage_store` |

---

## 4. `mv_tienda_dia_canal`: tienda por día y canal

Misma regla de exclusión y mismo `periodo_prov` que `mv_tienda_dia`, pero agrupado también por `canal_grupo`. Métricas: `tickets`, `tickets_promo`, `t_sin_ecuacion`, `ventas_lista`, `venta_neta`, `n_items`, `monto_desc_total` y `ticket_mediano`.

Sirve para analizar si la promoción se concentra en ciertos canales, por ejemplo delivery de terceros contra drive thru.

---

## 5. `mv_tienda_variables`: tabla de variables para segmentar tiendas

Una fila por tienda y periodo, **solo para `P1_estable` y `P3`**, construida únicamente con **días completos** (`NOT is_partial_day AND NOT is_low_coverage_store`).

**Universo de análisis:** `en_universo = dias_completos >= 90 AND tickets_promo >= 300`. Todas las tiendas se conservan; la bandera indica cuáles entran al análisis.

| Uso | Variables |
|---|---|
| **Uso de promoción** (para agrupar) | `pct_promo`, `pct_promo_td`, `pct_promo_adj`, `desc_por_ticket_promo`, `razon_desc` (= descuento / ventas de lista) |
| **Patrón semanal** (para agrupar, suman 1) | `p_dow_1` … `p_dow_7` (1 = domingo) |
| **Patrón horario** (para agrupar, suman 1) | `p_desayuno`, `p_almuerzo`, `p_tarde`, `p_cena`, `p_noche` (sobre los tickets con hora) |
| **Mezcla de canales** (descriptiva, suman 1) | `p_drive_thru`, `p_para_llevar`, `p_salon`, `p_digital_propio`, `p_delivery_terceros`, `p_desconocido`, `p_otro` |
| **Estabilidad** (descriptiva) | `cv_ventas`: coeficiente de variación de la venta neta diaria después de dividir cada día entre la media de su día de la semana |
| **Tamaño** (descriptiva) | `tickets_por_dia`, `venta_neta_por_dia`, `ticket_mediano_tienda` |
| **Calidad** | `p_sin_ecuacion`, `p_pedido_grande` |
| **Contexto** | `en_universo`, `dias_completos`, `tickets`, `tickets_promo` |

Según el diseño, las variables que se usan para agrupar son `pct_promo`, `desc_por_ticket_promo`, `razon_desc` y `p_desayuno`. Las demás describen el resultado o sirven de control de calidad.

---

## 6. `mv_promo_resumen_mes`: resumen mensual

Una fila por `anio_mes`, pensada para dashboards. Aplica la misma regla de exclusión.

| Columna | Descripción |
|---|---|
| `tickets_totales` | Todos los tickets del mes, incluidos los excluidos |
| `tickets`, `tickets_excluidos` | Válidos y excluidos |
| `tickets_promo` | Tickets válidos con `tiene_promo` |
| `tickets_promo_td` | Con `total_discount > 0` |
| `tickets_promo_solo_adj` | Con ajuste y **sin** `total_discount` |
| `tickets_promo_ambos` | Con ambos mecanismos |
| `pct_promo`, `pct_promo_td` | Porcentaje (0–100, 2 decimales) |
| `desc_por_ticket_promo` | `monto_desc_total / tickets_promo` |
| `venta_neta`, `monto_desc_total`, `n_items` | Totales del mes |
| `t_sin_ecuacion`, `pct_sin_ecuacion` | Tickets válidos que no cumplen ninguna ecuación |

> Unidades: en `mv_promo_resumen_mes`, `pct_*` va de 0 a 100. En `mv_tienda_dia` y `mv_tienda_variables`, las proporciones van de 0 a 1.

---

## 7. Ejecución

- **En el pipeline SDP:** las vistas se crean y refrescan en cada *update* del pipeline "ETL Taco Bueno".
- **Manual (referencia):** `explorations/07_run_gold.py` ejecuta los `.sql` en orden con `spark.sql()` e imprime el número de filas de cada vista. Está marcado como **supersedido**. Su `GOLD_DIR` apunta a la carpeta personal de un usuario del workspace y hay que ajustarlo antes de usarlo. Como `01_gold_setup.sql` no contiene ninguna sentencia, conviene quitarlo de `SQL_FILES` o crear el esquema antes.

Después de cualquier ejecución, corre `jobs/08_validaciones.py` (ver [04_validaciones.md](04_validaciones.md)).

## 8. Notas y puntos a revisar

- **`hora` nula cae en `noche`.** En `mv_tienda_dia`, `franja` usa `CASE … ELSE 'noche'`. Si `transaction_ts` es nulo (porque `begin_time` no se pudo interpretar), `hora` es `NULL` y el ticket cuenta como `noche` en lugar de `sin_hora`. Si eso no es lo deseado, agrega `WHEN hora IS NULL THEN 'sin_hora'`.
- **`hora = 0` se trata como "sin hora"**, así que los tickets reales de medianoche a 00:59 también caen en `sin_hora`.
- **Dos definiciones de día de la semana:** `dia_semana_orig` viene de `transaction_ts` y `dow_spark` de `fecha`. Las vistas agregadas usan `dow_spark`.
- **Sentencias distintas:** `mv_tickets_base` usa `CREATE OR REPLACE` con `TRIGGER ON UPDATE`, mientras que el resto usa `CREATE OR REFRESH`.
