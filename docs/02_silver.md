# Fase 2: Silver (limpieza, tipado y enriquecimiento)

**Objetivo:** convertir el bronze (todo texto) en una tabla tipada, sin columnas inútiles, con cada línea clasificada por su función y con banderas de calidad. Todo se hace sin alterar los montos agregados.

| | |
|---|---|
| **Entrada** | `tacobueno.tickets.tickets_bronze` |
| **Salida** | `tacobueno.tickets.tickets_silver` + 5 vistas de evaluación `mv_silver_*` |
| **Grano** | 1 fila = 1 línea de menú |
| **Código** | `transformations/silver/ventas_silver.py` (SDP, vista materializada) · `jobs/02_silver.py` (batch con métricas) |

## 1. Pasos de transformación

```mermaid
flowchart LR
    A[tickets_bronze] --> P1[1 · Tipado]
    P1 --> P2[2 · Drop columnas]
    P2 --> P3[3 · Dedup filas $0]
    P3 --> P4[4 · Renombrar menu_item nulo]
    P4 --> P5[5 · row_type]
    P5 --> P6[6 · Categóricos]
    P6 --> P7[7 · Banderas]
    P7 --> P8[8 · Dimensiones temporales]
    P8 --> Z[tickets_silver]
```

### Paso 1: tipado

Primero, `clean_nulls()` convierte a `NULL` los literales nulos: `''`, `NULL`, `null`, `N/A`, `NA` y `-` (sin distinguir mayúsculas y quitando espacios). Después se castea cada grupo de columnas:

| Grupo | Columnas | Tipo destino |
|---|---|---|
| Fecha | `fecha` | `DATE` con formato `M/d/yyyy` |
| Hora | `begin_time`, `end_time` | Se mantienen como `STRING` (solo limpieza de nulos) |
| Numéricas | `total`, `total_discount`, `tax`, `quantity`, `menu_price`, `item_discount` | `DECIMAL(20,6)` con `try_cast`; un valor inválido queda en `NULL` |
| Metadatos | `_corrupt`, `archivo_origen`, `fecha_archivo`, `ingesta_ts` | Sin cambios |
| Resto | Categóricas | `STRING` limpio |

**Evidencia:** `mv_silver_dq_columnas`.

### Paso 2: eliminar columnas nulas o constantes

Se eliminan `time_card`, `menu_item_ext_ref`, `total_rounding`, `_corrupt`, `order_voided` e `item_voided`. Según el EDA están vacías o no aportan variación. Las cancelaciones se siguen identificando con `transaction_type = 'Void'`.

### Paso 3: dedup de filas con precio o cantidad cero

- Solo se deduplican las filas con `menu_price = 0` **o** `quantity = 0`.
- La comparación usa todas las columnas excepto los metadatos de ingesta.
- Las filas con precio y cantidad distintos de cero se conservan **todas**, aunque sean idénticas, porque pueden ser artículos repetidos legítimos.
- Como las filas eliminadas aportan $0 a `Σ quantity × menu_price`, el monto no cambia. El EDA estimó que se elimina ~14.3 % de las filas.

**Evidencia:** `mv_silver_reconciliacion` (`dif_monto` ≈ 0 en todos los meses).

### Paso 4: renombrar `menu_item` nulo

Si `menu_item` es nulo, vacío o `"none"` (~5.85 % de las filas según el EDA), se le asigna un nombre según el prefijo de `pos_code`:

| Condición en `pos_code` | Nuevo `menu_item` |
|---|---|
| Empieza con `NO` o `*No` | `MODIFIER_NO` |
| Empieza con `XT` | `MODIFIER_EXTRA` |
| Cualquier otro caso | `UNNAMED_ITEM` |

**Evidencia:** `mv_silver_renombrados`.

### Paso 5: clasificación `row_type`

Las reglas se evalúan **en este orden**, y la primera que se cumple gana:

| # | Condición | `row_type` |
|---|---|---|
| 1 | `transaction_type = 'Void'` | `void` |
| 2 | `menu_item` contiene "donation" | `donation` |
| 3 | `menu_item` contiene la palabra "tip" | `tip` |
| 4 | `menu_item` contiene "delivery" | `delivery_fee` |
| 5 | `menu_price < 0` y `quantity > 0` | `price_adjustment` |
| 6 | `menu_price = 0` o `quantity = 0` | `modifier` |
| 7 | Cualquier otro caso | `product` |

`price_adjustment` se evalúa antes que `modifier` para que las líneas con precio negativo no caigan en el grupo de modificadores.

### Paso 6: estandarizar categóricos

`report_group` y `tender_type` en `NULL` pasan a `'unknown'`. No se descarta ninguna fila. Según el EDA, `report_group` tiene ~29 % de nulos (solo en una versión de encabezado) y `tender_type` ~87.6 %.

**Evidencia:** `mv_silver_categoricos`.

### Paso 7: banderas (sin eliminar filas)

| Bandera | Regla |
|---|---|
| `is_partial_day` | `fecha` está en `PARTIAL_DAYS = ['2025-11-26', '2026-01-25']`, días con datos incompletos detectados en el EDA |
| `is_low_coverage_store` | La tienda tiene menos de `UMBRAL_MESES_MIN = 6` meses distintos con datos |

**Evidencia:** `mv_silver_flags`.

### Paso 8: dimensiones temporales

| Columna | Definición |
|---|---|
| `transaction_ts` | `fecha` + `begin_time` con formato `yyyy-MM-dd h:mm a` |
| `hora` | Hora de `transaction_ts` |
| `dia_semana` | `dayofweek(transaction_ts)`: 1 = domingo, 7 = sábado |
| `dia_mes`, `mes`, `anio` | Componentes de `transaction_ts` |
| `anio_mes` | `yyyy-MM` derivado de `fecha` (no depende de la hora) |

Si `begin_time` no se puede interpretar, `transaction_ts` y sus derivadas quedan en `NULL`. `anio_mes` siempre se llena si `fecha` es válida.

## 2. Esquema resultante de `tickets_silver`

| Columna | Tipo | Columna | Tipo |
|---|---|---|---|
| `store_id` | STRING | `report_group` | STRING (`unknown` si nulo) |
| `fecha` | DATE | `tender_type` | STRING (`unknown` si nulo) |
| `total` | DECIMAL(20,6) | `archivo_origen` | STRING |
| `check_number` | STRING | `fecha_archivo` | DATE |
| `begin_time` | STRING | `ingesta_ts` | TIMESTAMP |
| `end_time` | STRING | `row_type` | STRING |
| `total_discount` | DECIMAL(20,6) | `is_partial_day` | BOOLEAN |
| `tax` | DECIMAL(20,6) | `is_low_coverage_store` | BOOLEAN |
| `quantity` | DECIMAL(20,6) | `transaction_ts` | TIMESTAMP |
| `transaction_type` | STRING | `hora` | INT |
| `menu_item` | STRING | `dia_semana` | INT |
| `pop` | STRING | `dia_mes` | INT |
| `pos_code` | STRING | `mes` | INT |
| `menu_price` | DECIMAL(20,6) | `anio` | INT |
| `item_discount` | DECIMAL(20,6) | `anio_mes` | STRING |

## 3. Vistas de evaluación (bronze vs silver)

Cada vista justifica un paso del silver con datos. Todas se crean en `tacobueno.tickets` y las refresca el pipeline.

| Vista | Paso | Grano | Qué verificar |
|---|---|---|---|
| `mv_silver_reconciliacion` | 3 · Dedup | `anio_mes` | `dif_monto` ≈ 0 en todos los meses; `pct_filas_eliminadas` ≈ 14 % |
| `mv_silver_dq_columnas` | 1 · Tipado | Columna | `nulos_silver ≈ nulos_bronze + fallos_casteo`; `valor_min` y `valor_max` razonables |
| `mv_silver_renombrados` | 4 · Renombrado | `anio_mes` | `renombradas_silver ≈ menu_nulo_bronze`; la diferencia (`dif_por_dedup`) son filas nulas que eliminó el dedup |
| `mv_silver_categoricos` | 6 · Categóricos | `anio_mes` | `pct_unknown_silver ≈ pct_nulos_bronze` |
| `mv_silver_flags` | 7 · Banderas | `store_id` | `dif_meses = 0` (la cobertura se calculó sobre los mismos datos); conteo de días parciales por tienda |

En las vistas, las fechas que no se pueden interpretar en bronze caen en el grupo `anio_mes = 'sin_fecha'`.

## 4. Versión batch (`jobs/02_silver.py`)

Aplica exactamente los mismos ocho pasos, escribe con `overwrite` e imprime métricas en cada etapa: filas antes y después del dedup, filas renombradas, distribución de `row_type`, filas marcadas como día parcial, tiendas de baja cobertura y nulos en `transaction_ts`. Al final muestra un resumen con la reducción porcentual de filas.

## 5. Parámetros configurables

| Constante | Valor | Dónde |
|---|---|---|
| `VALORES_NULOS` | `["", "NULL", "null", "N/A", "NA", "-"]` | Ambas versiones |
| `FMT_FECHA` | `M/d/yyyy` | Ambas |
| `PARTIAL_DAYS` | `["2025-11-26", "2026-01-25"]` | Ambas |
| `UMBRAL_MESES_MIN` | `6` | Ambas |
| `COLS_DROP` | 6 columnas (paso 2) | Ambas |

Si cambias un parámetro, actualízalo en **los dos** archivos. Si afecta un literal que usan las vistas `mv_silver_*` (por ejemplo, la lista de nulos), revísalas también.
