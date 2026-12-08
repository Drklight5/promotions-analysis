# Proceso de datos: bronze → silver → gold

Este documento describe el flujo completo de los datos, desde los CSV del punto de venta hasta las vistas de consumo, y reúne las reglas de negocio que atraviesan varias capas. El detalle de cada fase está en su propio documento.

## 1. Vista general

```mermaid
flowchart TD
    subgraph Fuente
        CSV["Volumen UC<br/>/Volumes/tacobueno/tickets/ventas_csv"]
    end
    subgraph Bronze["BRONZE · tacobueno.tickets"]
        B[tickets_bronze]
        INV[ingesta_archivos<br/><i>solo versión job</i>]
    end
    subgraph Silver["SILVER · tacobueno.tickets"]
        S[tickets_silver]
        Q1[mv_silver_reconciliacion]
        Q2[mv_silver_dq_columnas]
        Q3[mv_silver_renombrados]
        Q4[mv_silver_categoricos]
        Q5[mv_silver_flags]
    end
    subgraph Gold["GOLD · tacobueno.gold"]
        G1[mv_tickets_base]
        G2[mv_tienda_dia]
        G3[mv_tienda_dia_canal]
        G4[mv_tienda_variables]
        G5[mv_promo_resumen_mes]
    end
    CSV -->|Auto Loader| B
    CSV -.->|batch| INV
    B --> S
    B & S --> Q1 & Q2 & Q3 & Q4 & Q5
    S --> G1
    G1 --> G2 --> G4
    G1 --> G3
    G1 --> G5
```

| Capa | Propósito | Regla principal | Grano de salida |
|---|---|---|---|
| **Bronze** | Copia fiel y trazable de los CSV | No se transforma ningún valor: todo se guarda como `STRING` | 1 fila = 1 línea de menú |
| **Silver** | Datos limpios, tipados y clasificados | No se eliminan filas con monto; los problemas se **marcan** con banderas | 1 fila = 1 línea de menú |
| **Gold** | Métricas de negocio listas para consumo | Se aplica una regla de exclusión explícita y se cuentan aparte los tickets excluidos | Ticket, tienda-día, tienda-día-canal, tienda-periodo, mes |

## 2. Principios de diseño

1. **Trazabilidad.** Bronze conserva el nombre del archivo de origen (`archivo_origen`), la fecha extraída del nombre (`fecha_archivo`) y el momento de ingesta (`ingesta_ts`). Cualquier fila de silver o gold se puede rastrear hasta su CSV.
2. **Marcar en vez de borrar.** Los días parciales, las tiendas con poca cobertura y los tickets inconsistentes no se eliminan. Se agregan banderas booleanas y cada análisis decide qué excluir.
3. **Cada transformación se demuestra.** Cada paso relevante del silver tiene una vista `mv_silver_*` que compara bronze contra silver, y la capa gold tiene validaciones automáticas (V1–V5) que detienen el Job si algo no cuadra.
4. **Montos intactos.** La única eliminación de filas en silver es el *dedup* de líneas con precio o cantidad cero, que no cambia `SUM(quantity × menu_price)`. `mv_silver_reconciliacion` lo comprueba mes por mes.

## 3. Glosario

| Término | Definición |
|---|---|
| **Ticket** | Una orden. Llave: `ticket_id = store_id \| fecha \| check_number`. |
| **Línea de menú** | Una fila del CSV: un producto, modificador, ajuste, propina, etc. dentro de un ticket. |
| **`row_type`** | Clasificación de la línea asignada en silver: `product`, `modifier`, `price_adjustment`, `void`, `donation`, `tip`, `delivery_fee`. |
| **`sub_prod`** | Venta de lista de productos: `Σ quantity × menu_price` de las líneas `product`. |
| **`sub_otros`** | Suma de donaciones, cargos de entrega y propinas. |
| **`adj`** | Suma de ajustes de precio (`price_adjustment`, montos negativos). |
| **`venta_neta_prod`** | `sub_prod + adj − total_discount`. |
| **`monto_desc_total`** | `total_discount + |adj|`. |
| **`promo_td`** | El ticket tiene `total_discount > 0`. Es la única medida de promoción comparable en toda la serie. |
| **`promo_adj`** | El ticket tiene al menos una línea `price_adjustment` con monto negativo. |
| **`tiene_promo`** | `promo_td OR promo_adj`. |
| **`canal_grupo`** | Agrupación del campo `pop` (punto de pedido): `drive_thru`, `para_llevar`, `salon`, `digital_propio`, `delivery_terceros`, `desconocido`, `otro`. |
| **`franja`** | Franja horaria: `desayuno` (5–10 h), `almuerzo` (11–13), `tarde` (14–16), `cena` (17–20), `noche` (resto), `sin_hora` (hora = 0). |

## 4. Periodos de análisis

En 2025–2026 el POS cambió de sistema, y eso cambió cómo se registran las promociones. Por eso el análisis se divide en periodos.

| Periodo | Rango | Uso | Característica |
|---|---|---|---|
| `P1` | antes del 2025-11-01 | `mv_tickets_base.periodo` | POS anterior: `check_number` de 6 caracteres, líneas `Discount`, `total` sigue E1 |
| `P1_lanzamiento` | antes del 2025-04-01 | `periodo_prov` (vistas tienda) | Intensidad de promoción atípica (14–21 % de tickets con descuento) |
| `P1_estable` | 2025-04-01 a 2025-10-31 | `periodo_prov` | Base estable del POS anterior |
| `P2` | 2025-11-01 a 2026-01-31 | ambos | Transición entre sistemas; se excluye de la comparación |
| `P3` | desde el 2026-02-01 | ambos | POS nuevo: `check_number` de 14 caracteres, `item_discount = 0`, `total` sigue E3 |

`mv_tienda_variables` solo compara **P1_estable contra P3**, los dos periodos estables y comparables.

## 5. Ecuaciones del total del ticket

Para detectar tickets cuyo `total` no se explica con sus líneas, `mv_tickets_base` prueba cinco ecuaciones con tolerancia de $0.015:

| Ecuación | Fórmula | Vigencia observada |
|---|---|---|
| E1 | `total = sub_prod + sub_otros + adj` | Domina en 2025 (~99.8 %) |
| E2 | `total = sub_prod + sub_otros + adj + tax` | — |
| E3 | `total = sub_prod + sub_otros + adj + tax − total_discount` | Domina desde 2026-01 (~99 %) |
| E4 | `total = sub_prod + sub_otros + adj − total_discount` | — |
| E5 | `total = sub_prod + sub_otros − item_disc_prod` | — |

> El código nombra explícitamente E1 y E3 (`cumple_e1`, `cumple_e3`). La numeración E2, E4 y E5 sigue el orden en que aparecen en `cumple_alguna`.

Un ticket que no cumple ninguna queda con `sin_ecuacion = TRUE`. Es alrededor del 1 % del total.

## 6. Regla de exclusión (gold)

Todas las vistas agregadas de gold usan la misma regla:

```sql
excluir = flag_inconsistente = 1
          OR (flag_total_cero = 1 AND sin_ecuacion)
```

- `flag_inconsistente`: dentro del mismo ticket, `total`, `tax`, `pop`, `begin_time` o `total_discount` tienen más de un valor distinto (~0.0005 % de los tickets).
- `flag_total_cero`: `total = 0` con `sub_prod > 0` (tickets *comped*, sobre todo de la tienda 5026).

Los tickets excluidos no entran a ninguna métrica y se reportan en `tickets_excluidos`. Así la cascada de conteos (validación V3) cuadra exactamente.

## 7. Orquestación recomendada

```mermaid
flowchart LR
    A["Update del pipeline SDP<br/>ETL Taco Bueno<br/>(bronze → silver → gold)"] --> B["Tarea: jobs/08_validaciones.py"]
    B -->|OK| C[Consumo: dashboards, clustering]
    B -->|AssertionError| D[Revisar logs V1–V4]
```

La vista `mv_tickets_base` tiene `TRIGGER ON UPDATE AT MOST EVERY INTERVAL 1 DAY`: se recalcula como máximo una vez al día cuando cambia `tickets_silver`.
