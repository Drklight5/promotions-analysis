# Fase 4: Validaciones de la capa gold

**Script:** `jobs/08_validaciones.py`
**Cuándo:** como tarea de Job inmediatamente después de un *update* exitoso del pipeline SDP.
**Resultado:** imprime `OK` o `FALLO` por cada control. Si algún control bloqueante falla, termina con `AssertionError` y la tarea del Job falla.

Estas validaciones adaptan los controles V1–V7 de los notebooks exploratorios a las vistas materializadas de `tacobueno.gold`.

| ID | Control | Bloqueante | Criterio |
|---|---|---|---|
| **V1a** | Llave única | Sí | `COUNT(*) = COUNT(DISTINCT ticket_id)` en `mv_tickets_base` |
| **V1b** | Sin pérdida de tickets | Sí | Tickets en `mv_tickets_base` = tickets distintos en `tickets_silver` |
| **V2** | Montos por mes | Sí | Por `anio_mes`, `sub_prod` y `adj` de gold contra silver: diferencia ≤ `TOL_MONETARIO` ($10 por mes, por redondeos de DECIMAL) |
| **V3** | Cascada de conteos | Sí | Por `anio_mes`: tickets en `mv_tickets_base` = `tickets + tickets_excluidos` en `mv_tienda_dia` = Σ `tickets` en `mv_tienda_dia_canal` |
| **V4a** | Proporciones de `mv_tienda_variables` | Sí | Las proporciones por día de la semana, franja y canal suman 1 (tolerancia 1e-6) y no hay nulos en `pct_promo` ni `razon_desc`. Además reporta tiendas y tiendas en universo por periodo |
| **V5** | Comparación con tablas exploratorias | No | Compara el número de filas contra `tacobueno.tickets.tickets_base`, `tienda_dia` y `tienda_variables` (tablas del EDA). Solo informa; si esas tablas no existen, lo reporta y continúa |

## Interpretación de fallos

| Falla | Causa probable | Dónde revisar |
|---|---|---|
| V1a | Cambió la definición de `ticket_id` o hay valores de `fecha`/`check_number` que colisionan | `02_mv_tickets_base.sql` |
| V1b | Hay líneas en silver con nulos en la llave, o el agrupamiento perdió filas | `mv_silver_dq_columnas`, `tickets_silver` |
| V2 | Una nueva `row_type` o un cambio en la clasificación altera `sub_prod` o `adj` | Paso 5 del silver, `02_mv_tickets_base.sql` |
| V3 | La regla de exclusión o el `GROUP BY` difiere entre vistas, o `periodo_prov` quedó nulo | `03_…` y `04_…` |
| V4a | Un canal o franja nuevo no tiene su columna `p_*`, o hay tiendas con `tickets = 0` | `05_mv_tienda_variables.sql` |
| V5 (diferencias) | Esperado: la silver actual (`tickets_silver`) no es idéntica a la silver exploratoria (`ventas_clean`) | Informativo |

## Validaciones complementarias en silver

Además de este script, la capa silver tiene cinco vistas de evaluación (`mv_silver_*`) que comparan bronze contra silver paso por paso. No detienen el pipeline, pero conviene revisarlas después de cambiar la lógica del silver. Ver [02_silver.md](02_silver.md#3-vistas-de-evaluación-bronze-vs-silver).

## Validaciones de bronze

`jobs/ticket_bronze.py` (versión batch) verifica el número de archivos (597), que no haya columnas sin mapear y la conciliación de filas por archivo. El resultado se guarda en `tacobueno.tickets.ingesta_archivos`. Ver [01_bronze.md](01_bronze.md).
