# Fase 1: Bronze (ingesta cruda)

**Objetivo:** cargar los CSV diarios de ventas del POS a una tabla Delta sin alterar ningún valor, unificando las tres versiones de encabezado y agregando metadatos de trazabilidad.

| | |
|---|---|
| **Entrada** | `/Volumes/tacobueno/tickets/ventas_csv/*.csv` |
| **Salida** | `tacobueno.tickets.tickets_bronze` (y `tacobueno.tickets.ingesta_archivos` en la versión job) |
| **Grano** | 1 fila = 1 línea de menú |
| **Tipos** | Todas las columnas de datos como `STRING` |
| **Código** | `transformations/bronze/ventas_bronze.py` (SDP) · `jobs/ticket_bronze.py` (batch) |

## 1. Datos de origen

- 597 archivos CSV diarios de Taco Bueno, de 2025 a 2026.
- La fecha va en el nombre del archivo con el patrón `MM-dd-yyyy`.
- Hay **tres versiones de encabezado** (19, 21 y 22 columnas). La versión de 22 columnas contiene a las otras.
- Algunos archivos pueden traer BOM (`\ufeff`) al inicio. La versión job lo elimina al leer el encabezado.

## 2. Mapeo de columnas

Los encabezados del CSV se renombran a `snake_case`:

| Columna CSV | Columna bronze | Columna CSV | Columna bronze |
|---|---|---|---|
| `Store #` | `store_id` | `Menu Item` | `menu_item` |
| `Date` | `fecha` | `Menu Item Ext Ref` | `menu_item_ext_ref` |
| `Total` | `total` | `Pop` | `pop` |
| `Check Number` | `check_number` | `POS Code` | `pos_code` |
| `Time Card` | `time_card` | `Menu Price` | `menu_price` |
| `Begin Time` | `begin_time` | `Item Discount` | `item_discount` |
| `End Time` | `end_time` | `Item Voided` | `item_voided` |
| `Total Discount` | `total_discount` | `Report Group` | `report_group` |
| `Order Voided` | `order_voided` | `Tender Type` | `tender_type` |
| `Tax` | `tax` | `Total Rounding` | `total_rounding` |
| `Quantity` | `quantity` | `Transaction Type` | `transaction_type` |

Si un archivo no trae una columna (versiones de 19 o 21 columnas), queda en `NULL`.

## 3. Columnas de metadatos

| Columna | Tipo | Origen |
|---|---|---|
| `_corrupt` | STRING | Filas o valores que no encajan en el esquema. SDP: `_rescued_data` de Auto Loader. Job: `columnNameOfCorruptRecord` en modo `PERMISSIVE`. |
| `archivo_origen` | STRING | `_metadata.file_name` |
| `fecha_archivo` | DATE | Fecha extraída del nombre del archivo con la regex `(\d{2}-\d{2}-\d{4})` |
| `ingesta_ts` | TIMESTAMP | `current_timestamp()` al ingerir |

El orden final es: las 22 columnas del mapeo, seguidas de `_corrupt`, `archivo_origen`, `fecha_archivo` e `ingesta_ts`.

## 4. Implementación SDP (`ventas_bronze.py`)

Es una tabla de streaming definida con `@dp.table(name="tickets_bronze")`.

1. **Auto Loader** (`cloudFiles`) lee los CSV con `header=True` y `mergeSchema=True`.
2. **`cloudFiles.schemaHints`** declara las 22 columnas como `STRING` desde el inicio. Así, aunque la muestra de inferencia solo vea archivos de 19 columnas, el esquema final ya incluye las 22.
3. Renombra con `COLUMN_MAP`, copia `_rescued_data` a `_corrupt` y agrega los metadatos.

Como es incremental, cada *update* del pipeline procesa solo los archivos nuevos del volumen.

## 5. Implementación batch (`jobs/ticket_bronze.py`)

Esta versión reconstruye la tabla completa y agrega controles de calidad.

1. **Inventario:** lista los CSV del volumen y verifica que sean exactamente `N_ARCHIVOS_ESPERADO = 597` (con `assert`).
2. **Detección de encabezados:** lee la primera línea de cada archivo y verifica que todas sus columnas existan en `COLUMN_MAP`. Si aparece una columna desconocida, el job falla.
3. **Lectura por grupo de encabezado:** agrupa los archivos por versión de encabezado, lee cada grupo con su esquema exacto (todo `STRING` más `_corrupt`) y los une con `unionByName(allowMissingColumns=True)`.
4. **Escritura:** `overwrite` con `overwriteSchema`, comentario de tabla y `OPTIMIZE`.
5. **Validación:** concilia por archivo el número de filas en bronze contra las líneas de texto del CSV menos el encabezado.
6. **Inventario persistente:** guarda la conciliación en `tacobueno.tickets.ingesta_archivos`.

### Tabla `ingesta_archivos`

| Columna | Descripción |
|---|---|
| `archivo_origen` | Nombre del CSV |
| `fecha_archivo` | Fecha del nombre |
| `n_cols` | Número de columnas del encabezado (19, 21 o 22) |
| `size` | Tamaño en bytes |
| `filas_texto` | Líneas del archivo menos el encabezado |
| `filas_bronze` | Filas cargadas en bronze |
| `diferencia` | `filas_bronze − filas_texto` (esperado: 0) |
| `ingesta_ts` | Momento de la ejecución |

### Resumen que imprime el job

- Filas en bronze.
- Archivos sin filas (solo encabezado).
- Archivos con diferencia en la conciliación.
- Filas con `_corrupt` no nulo.

## 6. Diferencias entre las dos versiones

| Aspecto | SDP | Job |
|---|---|---|
| Modo | Streaming incremental | Batch, sobrescritura completa |
| Unificación de encabezados | `mergeSchema` + `schemaHints` | Lectura por grupo + `unionByName` |
| Control del número de archivos | No | `assert` de 597 archivos |
| Columnas desconocidas | Van a `_rescued_data` → `_corrupt` | El job falla |
| Inventario `ingesta_archivos` | No | Sí |
| `OPTIMIZE` | Lo gestiona el pipeline | Explícito |

## 7. Notas de mantenimiento

- Si llega un CSV con una columna nueva, agrégala a `COLUMN_MAP` en **ambos** archivos y a `SCHEMA_HINTS` en el SDP.
- Si cambia el número de archivos esperado, actualiza `N_ARCHIVOS_ESPERADO` en el job.
- El comentario de la tabla en el job dice "Generado por etl/01_bronze.py", que es una ruta anterior a la reorganización del repo. Conviene actualizarlo a `jobs/ticket_bronze.py`.
