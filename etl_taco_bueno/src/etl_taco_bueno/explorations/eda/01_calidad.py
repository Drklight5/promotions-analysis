# Databricks notebook source
# MAGIC %run "/Users/a00833973@tec.mx/Taco Bueno/00_setup/00_config"

# COMMAND ----------

# MAGIC %md
# MAGIC #ENTENDIMIENTO DE LOS DATOS
# MAGIC Conocer el dataset y documentar sus problemas de calidad
# MAGIC
# MAGIC Incluye:
# MAGIC - Descripción general del dataset (tamaño, periodo, tiendas, tickets, productos).
# MAGIC - Revisión de calendario y fechas.
# MAGIC - Revisión de tipos y formatos.
# MAGIC - Valores faltantes.
# MAGIC - Granularidad y duplicados.
# MAGIC - Estadísticos descriptivos, forma de las distribuciones y outliers.
# MAGIC - Primera exploración de descuentos y promociones.
# MAGIC - Tendencias de diagnóstico.
# MAGIC - Diagnóstico de normalización de datos y calidad.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Preparación

# COMMAND ----------

from pyspark.sql import functions as F

df = spark.table(CACHE_TABLE)

# COMMAND ----------

# DBTITLE 1,0. Preparación
# -*- coding: utf-8 -*-
"""
Sección 0 · Preparación
─────────────────────
Vista tipada temporal sobre la tabla bronze.

Usa las listas explícitas del config (00_config)

Criterios de casteo:
  • Fecha de negocio (fecha)  → DATE con to_date(FMT_FECHA); fallos → NULL
  • Hora (begin/end_time)     → STRING (se combina con fecha en secciones posteriores)
  • Montos y cantidades       → DECIMAL(20,6) con try_cast; fallos → NULL
  • Categóricas e IDs        → STRING (ya vienen como string)
  • Metadata de ingesta      → se conserva sin casteo

Los valores en VALORES_NULOS (config) se reemplazan por NULL antes de castear.

Regla: todo se agrega en Spark — nunca se traen las 85M de filas a pandas.
Caché: solo si la vista se consulta muchas veces (ver bandera USE_CACHE).
"""

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType

# try_cast disponible en Spark 3.5+; si no, .cast() devuelve NULL en modo no-ANSI
_HAS_TRY_CAST = hasattr(F, 'try_cast')

# ──────────────────────────────────────────────────────────
# 1. Referencia a la tabla bronze
# ──────────────────────────────────────────────────────────
bronze_table = T_BRONZE   # "tacobueno.discounts.ventas_bronze" (de 00_config)
print(f"Tabla bronze: {bronze_table}")

df_bronze = spark.table(bronze_table)
schema = df_bronze.schema

# print(f"\nEsquema original ({len(schema.fields)} columnas):")
# df_bronze.printSchema()

# ──────────────────────────────────────────────────────────
# 2. Columnas metadata que se conservan sin casteo
# ──────────────────────────────────────────────────────────
# _corrupt, archivo_origen, fecha_archivo (ya DATE), ingesta_ts (ya TIMESTAMP)
META_COLS = {"_corrupt", "archivo_origen", "fecha_archivo", "ingesta_ts"}

# ──────────────────────────────────────────────────────────
# 3. Función auxiliar: limpiar valores nulos string
# ──────────────────────────────────────────────────────────
_NULL_VALUES = [v.lower() for v in VALORES_NULOS]

def clean_nulls(col_name: str):
    """Reemplaza strings en VALORES_NULOS (config) por NULL antes de castear."""
    return F.when(
        F.col(col_name).isNull() | F.lower(F.trim(F.col(col_name))).isin(_NULL_VALUES),
        F.lit(None)
    ).otherwise(F.col(col_name))

# ──────────────────────────────────────────────────────────
# 4. Construcción de expresiones con casteo seguro
# ──────────────────────────────────────────────────────────
select_exprs = []
classification = {}

for field in schema.fields:
    col_name = field.name

    # Metadata: se conserva tal cual
    if col_name in META_COLS:
        select_exprs.append(F.col(col_name))
        classification[col_name] = "meta"
        continue

    # Fecha: to_date con formato del config
    if col_name == "fecha":
        select_exprs.append(
            F.to_date(clean_nulls(col_name), FMT_FECHA).alias(col_name)
        )
        classification[col_name] = "date"

    # Hora: se deja como STRING (se combina con fecha después)
    elif col_name in COLS_FECHA_HORA:
        select_exprs.append(clean_nulls(col_name).alias(col_name))
        classification[col_name] = "time-str"

    # Numéricas: try_cast (o .cast() como fallback) a DECIMAL(20,6)
    elif col_name in COLS_NUMERICAS:
        if _HAS_TRY_CAST:
            expr = F.try_cast(clean_nulls(col_name), DecimalType(20, 6))
        else:
            expr = clean_nulls(col_name).cast(DecimalType(20, 6))
        select_exprs.append(expr.alias(col_name))
        classification[col_name] = "numeric"

    # Categóricas: STRING
    elif col_name in COLS_CATEGORICAS:
        select_exprs.append(clean_nulls(col_name).alias(col_name))
        classification[col_name] = "categorical"

    # Resto (IDs, total_rounding, report_group, tender_type, etc.)
    # TODO: añadir total_rounding a COLS_NUMERICAS en 00_config
    else:
        select_exprs.append(clean_nulls(col_name).alias(col_name))
        classification[col_name] = "id/other"

# Resumen de clasificación
print("\nClasificación de columnas (según config 00_config):")
for col_name, kind in classification.items():
    print(f"  {kind:>12s}  {col_name}")

# ──────────────────────────────────────────────────────────
# 5. Crear vista temporal tipada
# ──────────────────────────────────────────────────────────
df_typed = df_bronze.select(*select_exprs)
df_typed.createOrReplaceTempView(CACHE_TABLE)

print("\nVista temporal creada: vw_bronze_typed")
print(f"Columnas ({len(df_typed.columns)}): {df_typed.columns}")

# 6. Caché condicionaL

if USE_CACHE:
    spark.catalog.cacheTable(CACHE_TABLE)
    print("\n✓ Vista cacheada (USE_CACHE = True).")
    print("  Recordar: spark.catalog.uncacheTable('vw_bronze_typed') al terminar.")
else:
    print("\n· Vista NO cacheada (USE_CACHE = False).")
    print("  Activar si se consulta repetidamente en las secciones siguientes.")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Panorama general

# COMMAND ----------

# DBTITLE 1,1. Panorama general
from pyspark.sql import functions as F

# ──────────────────────────────────────────────────────────
# 1. Métricas principales (una sola agregación sobre la vista)
# ──────────────────────────────────────────────────────────
df = spark.table(CACHE_TABLE)

stats = df.agg(
    F.count("*").alias("filas"),
    F.countDistinct("store_id").alias("tiendas"),
    F.countDistinct("archivo_origen").alias("archivos_con_datos"),
    F.countDistinct("menu_item").alias("productos"),
    F.countDistinct("pos_code").alias("pos_codes"),
    F.countDistinct(*LLAVE_TICKET).alias("tickets"),
    F.min("fecha").alias("fecha_min"),
    F.max("fecha").alias("fecha_max"),
    F.countDistinct("fecha").alias("dias_con_datos"),
).collect()[0]

n_cols = len(df.columns)

# ──────────────────────────────────────────────────────────
# 2. Total de archivos CSV en el volume (incluye header-only)
# ──────────────────────────────────────────────────────────
archivos_csv = [f for f in dbutils.fs.ls(VOLUME_PATH) if f.name.lower().endswith(".csv")]
n_csv_total = len(archivos_csv)
total_gb_csv = sum(f.size for f in archivos_csv) / 1e9

# ──────────────────────────────────────────────────────────
# 3. Tamaño de la tabla Delta
# ──────────────────────────────────────────────────────────
delta_size_bytes = spark.sql(f"DESCRIBE DETAIL {T_BRONZE}").select("sizeInBytes").collect()[0][0]
delta_gb = delta_size_bytes / 1e9

# ──────────────────────────────────────────────────────────
# 4. Versiones de encabezado y su periodo
# ──────────────────────────────────────────────────────────
versiones = spark.sql(f"""
    WITH file_versions AS (
        SELECT 
            archivo_origen,
            MIN(fecha_archivo) AS desde,
            MAX(fecha_archivo) AS hasta,
            CASE 
                WHEN COUNT(total_rounding) > 0 THEN 'C (22 cols)'
                WHEN COUNT(report_group)  > 0 THEN 'B (21 cols)'
                ELSE 'A (19 cols)'
            END AS version
        FROM {T_BRONZE}
        GROUP BY archivo_origen
    )
    SELECT 
        version,
        COUNT(*) AS archivos,
        MIN(desde) AS desde,
        MAX(hasta) AS hasta
    FROM file_versions
    GROUP BY version
    ORDER BY version
""")

# ──────────────────────────────────────────────────────────
# 5. Resumen 
# ──────────────────────────────────────────────────────────
print("=" * 60)
print("  PANORAMA GENERAL — Taco Bueno")
print("=" * 60)
print(f"  Filas            {stats['filas']:>15,}")
print(f"  Columnas         {n_cols:>15}")
print(f"  Archivos CSV     {n_csv_total:>15,}")
print(f"  Archivos c/datos {stats['archivos_con_datos']:>15,}")
print(f"  Tiendas          {stats['tiendas']:>15,}")
print(f"  Tickets          {stats['tickets']:>15,}")
print(f"  Productos        {stats['productos']:>15,}")
print(f"  POS codes        {stats['pos_codes']:>15,}")
print(f"  Fecha mín        {str(stats['fecha_min']):>15}")
print(f"  Fecha máx        {str(stats['fecha_max']):>15}")
print(f"  Días con datos   {stats['dias_con_datos']:>15,}")
print(f"  Tamaño CSV       {total_gb_csv:>14.2f} GB")
print(f"  Tamaño Delta     {delta_gb:>14.2f} GB")
print("=" * 60)

# Validación contra el config
if n_csv_total != N_ARCHIVOS_ESPERADO:
    print(f"\n  ⚠ CSV totales: {n_csv_total} vs esperado {N_ARCHIVOS_ESPERADO}")
sin_datos = n_csv_total - stats['archivos_con_datos']
if sin_datos > 0:
    print(f"  ⚠ Archivos sin filas (solo header): {sin_datos}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Calendario y fechas

# COMMAND ----------

# DBTITLE 1,2. Calendario y fechas
# -*- coding: utf-8 -*-
"""
2.1 · Desfase entre fecha del archivo y fecha de negocio
────────────────────────────────────────────────────────
Todos los archivos presentan un desfase adelantado de 1 día:
la fecha del CSV es un día posterior a la fecha de negocio.
"""

from pyspark.sql import functions as F

df = spark.table(CACHE_TABLE)

# Desfase = fecha_archivo − fecha_negocio_min por archivo
stats = (
    df.groupBy("archivo_origen", "fecha_archivo")
      .agg(F.min("fecha").alias("fecha_negocio_min"))
      .withColumn("desfase_dias", F.datediff("fecha_archivo", "fecha_negocio_min"))
      .agg(
          F.count("*").alias("total_archivos"),
          F.sum((F.col("desfase_dias") != 0).cast("int")).alias("con_desfase"),
          F.max(F.abs("desfase_dias")).alias("desfase_max"),
      )
      .collect()[0]
)

print("=" * 60)
print("  2.1 · DESFASE FECHA ARCHIVO vs FECHA DE NEGOCIO")
print("=" * 60)
print(f"  Archivos analizados   {stats['total_archivos']:>8,}")
print(f"  Archivos con desfase  {stats['con_desfase']:>8,}")
print(f"  Desfase máx (días)    {stats['desfase_max']:>8}")
print("=" * 60)


# COMMAND ----------

# -*- coding: utf-8 -*-
"""
2.2 · Fechas duplicadas y solapamiento entre archivos
────────────────────────────────────────────────────
Comprueba si la misma fecha de negocio aparece en más de un archivo
(datos solapados) y si existen filas duplicadas por fecha.
"""

from pyspark.sql import functions as F

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Fechas de negocio cubiertas por cada archivo
# ──────────────────────────────────────────────────────────
fechas_por_archivo = (
    df.groupBy("archivo_origen", "fecha_archivo")
      .agg(F.min("fecha").alias("fecha_negocio_min"),
           F.max("fecha").alias("fecha_negocio_max"),
           F.count("*").alias("filas"))
)

# ──────────────────────────────────────────────────────────
# 2. Fechas de negocio que aparecen en más de un archivo (solapamiento)
# ──────────────────────────────────────────────────────────
solapamiento = (
    df.groupBy("fecha")
      .agg(F.countDistinct("archivo_origen").alias("n_archivos"))
      .filter("n_archivos > 1")
      .orderBy("fecha")
)

n_fechas_solapadas = solapamiento.count()

# ──────────────────────────────────────────────────────────
# 3. Duplicados por fecha (misma fecha, mismo ticket, mismo producto)
# ──────────────────────────────────────────────────────────
duplicados = (
    df.groupBy("fecha", *LLAVE_TICKET)
      .agg(F.count("*").alias("n_veces"))
      .filter("n_veces > 1")
)

n_duplicados = duplicados.count()

# ──────────────────────────────────────────────────────────
# 4. Resumen
# ──────────────────────────────────────────────────────────
print("=" * 60)
print("  2.2 · FECHAS DUPLICADAS Y SOLAPAMIENTO")
print("=" * 60)

if n_fechas_solapadas == 0:
    print("  ✓ No hay fechas de negocio solapadas entre archivos.")
else:
    print(f"  ⚠ {n_fechas_solapadas} fecha(s) aparecen en más de un archivo:")
    solapamiento.show(n=min(n_fechas_solapadas, 20), truncate=False)

if n_duplicados == 0:
    print("  ✓ No hay filas duplicadas por fecha + llave de ticket.")
else:
    print(f"  ⚠ {n_duplicados} grupo(s) con filas duplicadas (fecha + ticket):")
    duplicados.orderBy(F.desc("n_veces")).show(n=min(n_duplicados, 20), truncate=False)

print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC TODO: VERIFICAR QUE EN EL RAW SI ESTÉN DUPLICADOS ESOS TICKETS
# MAGIC UPDATE SI ESTÁN ASÍ, PERO ESTÁN CON EL MODIFIER

# COMMAND ----------

# -*- coding: utf-8 -*-
"""
2.3 · Días de negocio sin ventas
────────────────────────────────
Identifica días dentro del periodo que no tienen ventas, muestra el día
de la semana y clasifica la causa:
  • Sin archivo                  — no existe archivo CSV para esa fecha
  • Solo encabezado               — el archivo existe pero no tiene filas de datos
  • Solo encabezado (no ingestado) — el archivo está en el volume pero no llegó a la bronze

Considera el desfase de 1 día (fecha_archivo = fecha_negocio + 1)
detectado en la sección 2.1.
"""

from pyspark.sql import functions as F
from pyspark.sql import Row
from datetime import date, timedelta
import re

# ──────────────────────────────────────────────────────────
# 0. Nombres de día en español
# ──────────────────────────────────────────────────────────
DIAS_ES = {
    "Monday": "Lunes", "Tuesday": "Martes", "Wednesday": "Miércoles",
    "Thursday": "Jueves", "Friday": "Viernes",
    "Saturday": "Sábado", "Sunday": "Domingo",
}

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Periodo de fechas de negocio con datos
# ──────────────────────────────────────────────────────────
fecha_min, fecha_max = df.select(F.min("fecha"), F.max("fecha")).first()
n_dias = (fecha_max - fecha_min).days + 1

# ──────────────────────────────────────────────────────────
# 2. Calendario completo (todas las fechas del periodo)
# ──────────────────────────────────────────────────────────
calendario = (
    spark.range(n_dias)
    .select(F.date_add(F.lit(fecha_min), F.col("id").cast("int")).alias("fecha"))
)

# ──────────────────────────────────────────────────────────
# 3. Fechas con datos vs. fechas sin datos
# ──────────────────────────────────────────────────────────
fechas_con_datos = df.select("fecha").distinct().filter(F.col("fecha").isNotNull())
fechas_sin_datos = calendario.join(fechas_con_datos, on="fecha", how="leftanti")

# ──────────────────────────────────────────────────────────
# 4. Conjunto de todas las fechas de archivo conocidas
#    (bronze + volume) para clasificar la causa
# ──────────────────────────────────────────────────────────
# 4a. Mapeo archivo_origen → fecha_archivo desde la bronze
bronze_map = {
    r["archivo_origen"]: r["fecha_archivo"]
    for r in (spark.table(T_BRONZE)
              .select("archivo_origen", "fecha_archivo")
              .distinct()
              .filter(F.col("fecha_archivo").isNotNull())
              .collect())
}
fechas_archivo_bronze = set(bronze_map.values())

# 4b. Listar archivos CSV del volume
archivos_csv = [
    (f.name, f.size)
    for f in dbutils.fs.ls(VOLUME_PATH)
    if f.name.lower().endswith(".csv")
]

# 4c. Fechas de archivo del volume (mapeo de bronze + regex para header-only)
fechas_archivo_volume = set()
for nombre, _ in archivos_csv:
    if nombre in bronze_map:
        fechas_archivo_volume.add(bronze_map[nombre])
    else:
        # Header-only: extraer fecha del nombre del archivo
        for pat, fmt in [
            (r'(\d{4})[-_](\d{1,2})[-_](\d{1,2})', "ymd"),
            (r'(\d{1,2})[-_](\d{1,2})[-_](\d{4})', "mdy"),
            (r'(\d{4})(\d{2})(\d{2})',                "ymd"),
        ]:
            m = re.search(pat, nombre)
            if m:
                try:
                    if fmt == "ymd":
                        d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                    else:
                        d = date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
                    fechas_archivo_volume.add(d)
                    break
                except ValueError:
                    pass

# ──────────────────────────────────────────────────────────
# 5. Clasificar cada fecha sin datos
# ──────────────────────────────────────────────────────────
rows = []
for r in fechas_sin_datos.orderBy("fecha").collect():
    f = r["fecha"]
    f_arch = f + timedelta(days=1)  # desfase: fecha_archivo = fecha + 1

    if f_arch in fechas_archivo_bronze:
        tipo = "Solo encabezado"
    elif f_arch in fechas_archivo_volume:
        tipo = "Solo encabezado (no ingestado)"
    else:
        tipo = "Sin archivo"

    rows.append(Row(
        fecha=f,
        dia_semana=DIAS_ES.get(f.strftime("%A"), f.strftime("%A")),
        tipo=tipo,
        fecha_archivo_esperada=f_arch,
    ))

# ──────────────────────────────────────────────────────────
# 6. Resultados
# ──────────────────────────────────────────────────────────
print("=" * 60)
print("  2.3 · DÍAS DE NEGOCIO SIN VENTAS")
print("=" * 60)
print(f"  Periodo: {fecha_min} a {fecha_max} ({n_dias} días)")

if not rows:
    print("  ✓ Todos los días del periodo tienen ventas.")
    print("=" * 60)
else:
    resultado = spark.createDataFrame(rows)
    n_sin = resultado.count()
    n_encabezado = resultado.filter("tipo = 'Solo encabezado'").count()
    n_no_ingestado = resultado.filter("tipo = 'Solo encabezado (no ingestado)'").count()
    n_sin_archivo = resultado.filter("tipo = 'Sin archivo'").count()

    print(f"  Días sin ventas:  {n_sin}")
    print(f"    • Solo encabezado:               {n_encabezado}")
    print(f"    • Solo encabezado (no ingestado): {n_no_ingestado}")
    print(f"    • Sin archivo:                    {n_sin_archivo}")
    print("=" * 60)

    resultado.orderBy("fecha").show(n=n_sin, truncate=False)

    print("  Resumen por día de la semana:")
    (resultado
        .groupBy("dia_semana", "tipo")
        .agg(F.count("*").alias("n"))
        .orderBy(F.desc("n"))
        .show(truncate=False))

# COMMAND ----------

# -*- coding: utf-8 -*-
"""
2.4 · Cobertura por mes y por tienda: tiendas que aparecen o desaparecen
────────────────────────────────────────────────────────────────────────
Analiza la presencia de cada tienda mes a mes para detectar:
  • Tiendas que aparecen por primera vez (alta) en un mes.
  • Tiendas que dejan de reportar (baja) en un mes.
  • Cobertura mensual: cuántas tiendas activas hay cada mes.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Presencia de cada tienda por mes
# ──────────────────────────────────────────────────────────
mes_tienda = (
    df.filter(F.col("fecha").isNotNull())
      .withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
      .groupBy("store_id", "anio_mes")
      .agg(F.count("*").alias("filas"))
)

# ──────────────────────────────────────────────────────────
# 2. Calendario ordenado de meses
# ──────────────────────────────────────────────────────────
meses = (
    mes_tienda.select("anio_mes")
      .distinct()
      .orderBy("anio_mes")
      .collect()
)
lista_meses = [r["anio_mes"] for r in meses]
n_meses = len(lista_meses)

# ──────────────────────────────────────────────────────────
# 3. Tiendas activas por mes
# ──────────────────────────────────────────────────────────
cobertura = (
    mes_tienda.groupBy("anio_mes")
      .agg(
          F.countDistinct("store_id").alias("tiendas_activas"),
          F.sum("filas").alias("filas"),
      )
      .orderBy("anio_mes")
)

print("=" * 60)
print("  2.4 · COBERTURA MENSUAL (tiendas activas)")
print("=" * 60)
cobertura.show(n=n_meses, truncate=False)

# ──────────────────────────────────────────────────────────
# 4. Altas y bajas de tiendas mes a mes
# ──────────────────────────────────────────────────────────
# Para cada tienda, obtener el primer y último mes con datos
primer_ultimo = (
    mes_tienda.groupBy("store_id")
      .agg(
          F.min("anio_mes").alias("primer_mes"),
          F.max("anio_mes").alias("ultimo_mes"),
          F.count("*").alias("meses_activos"),
      )
)

# Altas: tiendas cuyo primer mes es cada mes
altas = (
    primer_ultimo.groupBy("primer_mes")
      .agg(F.count("*").alias("tiendas_nuevas"))
      .orderBy("primer_mes")
)

# Bajas: tiendas cuyo último mes es cada mes (y no es el último mes global)
mes_max_global = lista_meses[-1] if lista_meses else None

bajas = (
    primer_ultimo.filter(F.col("ultimo_mes") != F.lit(mes_max_global))
      .groupBy("ultimo_mes")
      .agg(F.count("*").alias("tiendas_bajas"))
      .orderBy("ultimo_mes")
)

print("=" * 60)
print("  2.4 · ALTAS (tiendas que aparecen por primera vez)")
print("=" * 60)
altas.show(n=n_meses, truncate=False)

print("=" * 60)
print("  2.4 · BAJAS (tiendas que dejan de reportar)")
print(f"  (excluye el último mes: {mes_max_global})")
print("=" * 60)
bajas.show(n=n_meses, truncate=False)

# ──────────────────────────────────────────────────────────
# 5. Tabla resumen combinada por mes
# ──────────────────────────────────────────────────────────
resumen = (
    cobertura
      .join(altas, cobertura["anio_mes"] == altas["primer_mes"], "left")
      .join(bajas, cobertura["anio_mes"] == bajas["ultimo_mes"], "left")
      .select(
          F.col("anio_mes").alias("mes"),
          F.col("tiendas_activas"),
          F.coalesce(F.col("tiendas_nuevas"), F.lit(0)).alias("altas"),
          F.coalesce(F.col("tiendas_bajas"), F.lit(0)).alias("bajas"),
          F.col("filas"),
      )
      .orderBy("mes")
)

print("=" * 60)
print("  2.4 · RESUMEN MENSUAL COMBINADO")
print("=" * 60)
resumen.show(n=n_meses, truncate=False)

# ──────────────────────────────────────────────────────────
# 6. Tiendas con baja intermitente (gaps): aparecen, desaparecen y reaparecen
# ──────────────────────────────────────────────────────────
# Para cada tienda, comprobar si hay meses sin datos entre el primero y el último
if n_meses > 1:
    # Crear matriz tienda × mes (1 si tiene datos, 0 si no)
    todas_combinaciones = (
        spark.range(1)
          .select(F.explode(F.array([F.lit(m) for m in lista_meses])).alias("anio_mes"))
          .crossJoin(mes_tienda.select("store_id").distinct())
    )

    matriz = (
        todas_combinaciones
          .join(mes_tienda, ["store_id", "anio_mes"], "left")
          .withColumn("presente", F.when(F.col("filas").isNotNull(), 1).otherwise(0))
    )

    # Para cada tienda, contar meses presentes vs esperados
    gaps = (
        matriz.groupBy("store_id")
          .agg(
              F.sum("presente").alias("meses_con_datos"),
              F.count("*").alias("meses_totales"),
          )
          .withColumn("meses_faltantes", F.col("meses_totales") - F.col("meses_con_datos"))
          .filter(F.col("meses_faltantes") > 0)
          .orderBy(F.desc("meses_faltantes"))
    )

    n_gaps = gaps.count()
    print("=" * 60)
    print("  2.4 · TIENDAS CON GAPS (meses faltantes entre primer y último mes)")
    print("=" * 60)
    if n_gaps == 0:
        print("  ✓ No hay tiendas con meses faltantes intermedios.")
    else:
        print(f"  ⚠ {n_gaps} tienda(s) con gaps de cobertura:")
        gaps.show(n=min(n_gaps, 30), truncate=False)

print("=" * 60)

# COMMAND ----------

# -*- coding: utf-8 -*-
"""
2.5 · Definición del periodo real de análisis
────────────────────────────────────────────
Determina el periodo continuo con datos utilizables,
detectando huecos (gaps) en el calendario de fechas de negocio.

Pasos:
  1. Rango mínimo y máximo de fecha de negocio.
  2. Días esperados vs días con datos (huecos).
  3. Días con muy pocos registros (posibles cargas incompletas).
  4. Propuesta de ventana de análisis válida.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Rango global de fechas de negocio
# ──────────────────────────────────────────────────────────
rango = df.agg(
    F.min("fecha").alias("fecha_min"),
    F.max("fecha").alias("fecha_max"),
).collect()[0]

fecha_min = rango["fecha_min"]
fecha_max = rango["fecha_max"]

# ──────────────────────────────────────────────────────────
# 2. Días esperados vs días con datos
# ──────────────────────────────────────────────────────────
# Generar calendario completo entre fecha_min y fecha_max
dias_esperados = (fecha_max - fecha_min).days + 1

# Días que realmente tienen datos
fechas_con_datos = (
    df.groupBy("fecha")
      .agg(
          F.count("*").alias("filas"),
          F.countDistinct("store_id").alias("tiendas"),
          F.countDistinct(*LLAVE_TICKET).alias("tickets"),
      )
      .orderBy("fecha")
)

dias_con_datos = fechas_con_datos.count()
dias_faltantes = dias_esperados - dias_con_datos

# ──────────────────────────────────────────────────────────
# 3. Días con muy pocos registros (posible carga incompleta)
# ──────────────────────────────────────────────────────────
# Umbral: percentil 1 de filas por día (outlier inferior)
estadisticos_filas = fechas_con_datos.agg(
    F.percentile("filas", 0.01).alias("p1_filas"),
    F.percentile("filas", 0.05).alias("p5_filas"),
    F.min("filas").alias("min_filas"),
    F.avg("filas").alias("avg_filas"),
    F.max("filas").alias("max_filas"),
).collect()[0]

umbral_bajo = max(int(estadisticos_filas["p1_filas"]), 1)

dias_bajos = (
    fechas_con_datos.filter(F.col("filas") < umbral_bajo)
    .orderBy("fecha")
)
n_dias_bajos = dias_bajos.count()

# ──────────────────────────────────────────────────────────
# 4. Identificar huecos (gaps) en el calendario
# ──────────────────────────────────────────────────────────
# Usar función de ventana para detectar saltos consecutivos
from pyspark.sql.window import Window

w = Window.orderBy("fecha")
fechas_gap = (
    df.select("fecha")
      .distinct()
      .withColumn("dia_anterior", F.lag("fecha").over(w))
      .withColumn("gap_dias", F.datediff("fecha", "dia_anterior"))
      .filter(F.col("gap_dias") > 1)
      .orderBy("fecha")
)

gaps = fechas_gap.collect()

# ──────────────────────────────────────────────────────────
# 5. Propuesta de ventana de análisis
# ──────────────────────────────────────────────────────────
# Si hay huecos grandes, recortar al primer bloque continuo más largo
# Para simplicidad: reportar el primer y último hueco, y proponer el rango completo

cobertura_pct = (dias_con_datos / dias_esperados) * 100 if dias_esperados > 0 else 0

print("=" * 60)
print("  2.5 · DEFINICIÓN DEL PERIODO REAL DE ANÁLISIS")
print("=" * 60)
print(f"  Fecha mín (negocio)   {str(fecha_min):>20}")
print(f"  Fecha máx (negocio)   {str(fecha_max):>20}")
print(f"  Días esperados        {dias_esperados:>20,}")
print(f"  Días con datos        {dias_con_datos:>20,}")
print(f"  Días faltantes        {dias_faltantes:>20,}")
print(f"  Cobertura             {cobertura_pct:>19.1f}%")
print("─" * 60)
print(f"  Estadísticos de filas/día:")
print(f"    Mínimo      {estadisticos_filas['min_filas']:>15,}")
print(f"    P1          {estadisticos_filas['p1_filas']:>15,.0f}")
print(f"    P5          {estadisticos_filas['p5_filas']:>15,.0f}")
print(f"    Promedio    {estadisticos_filas['avg_filas']:>15,.0f}")
print(f"    Máximo      {estadisticos_filas['max_filas']:>15,}")
print("─" * 60)

if gaps:
    print(f"  ⚠ {len(gaps)} hueco(s) detectado(s) en el calendario:")
    for g in gaps[:20]:
        print(f"    {str(g['dia_anterior']):>12}  →  {str(g['fecha']):<12}  ({g['gap_dias']} días sin datos)")
    if len(gaps) > 20:
        print(f"    ... y {len(gaps) - 20} más.")
else:
    print("  ✓ Calendario continuo: no hay huecos entre la primera y última fecha.")

print("─" * 60)

if n_dias_bajos > 0:
    print(f"  ⚠ {n_dias_bajos} día(s) con filas < {umbral_bajo} (posible carga incompleta):")
    dias_bajos.show(n=min(n_dias_bajos, 20), truncate=False)
else:
    print("  ✓ Ningún día presenta un volumen anormalmente bajo de registros.")

print("─" * 60)
print("  CONCLUSIÓN")
if dias_faltantes == 0 and n_dias_bajos == 0:
    print(f"  ✓ Periodo válido completo: {fecha_min} a {fecha_max} ({dias_con_datos} días).")
elif dias_faltantes > 0 and not gaps:
    # No hay huecos pero faltan días en los extremos → recortar al rango con datos
    print(f"  · Días faltantes en los extremos del rango.")
    print(f"  · Periodo recomendado: {fecha_min} a {fecha_max} ({dias_con_datos} días con datos).")
else:
    print(f"  ⚠ Existen {len(gaps)} hueco(s) en el calendario.")
    print(f"  · Revisar si conviene segmentar el análisis por bloques continuos.")
    print(f"  · Periodo nominal: {fecha_min} a {fecha_max} ({dias_esperados} días esperados, {dias_con_datos} con datos).")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tipos y formatos

# COMMAND ----------

# -*- coding: utf-8 -*-
"""
3.1 · Tipos, formatos y valores inválidos
────────────────────────────────────────
Investiga cuatro aspectos de calidad de datos:
  1. Valores que no se pueden convertir a número o fecha, con ejemplos.
  2. Formato real de las columnas de hora de inicio y fin.
  3. Valores distintos de las banderas void y de transaction_type.
  4. Confirmación de qué columnas son identificadores (texto) vs cantidades.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, StringType, TimestampType, DateType

# ──────────────────────────────────────────────────────────
# 0. Cargar datos y esquema
# ──────────────────────────────────────────────────────────
df = spark.table(CACHE_TABLE)
schema = df.schema

# ──────────────────────────────────────────────────────────
# 1. Valores que no se pueden convertir a número o fecha
# ──────────────────────────────────────────────────────────
# Detectar columnas string que deberían ser numéricas o de fecha.
# Se intenta castear y se cuentan los fallos (valores que quedan a NULL).

candidatas_numericas = [
    f.name for f in schema.fields
    if isinstance(f.dataType, StringType)
    and any(k in f.name.lower() for k in ("qty", "cantidad", "price", "precio", "amount", "total", "importe", "cost", "costo", "tax", "impuesto", "discount", "descuento", "change", "cambio", "rate"))
]
candidatas_fecha = [
    f.name for f in schema.fields
    if isinstance(f.dataType, StringType)
    and any(k in f.name.lower() for k in ("fecha", "date", "hora", "time", "start", "end", "inicio", "fin"))
]

print("=" * 60)
print("  3.1 · VALORES QUE NO CONVIERTEN A NÚMERO O FECHA")
print("=" * 60)

print("\n── Columnas string candidatas a numérico ──")
if not candidatas_numericas:
    print("  (ninguna detectada por nombre)")
else:
    for col_name in candidatas_numericas:
        total = df.filter(F.col(col_name).isNotNull()).count()
        nulos_tras_cast = (
            df.filter(F.col(col_name).isNotNull())
              .withColumn("cast_ok", F.col(col_name).cast("double"))
              .filter(F.col("cast_ok").isNull())
              .count()
        )
        pct = (nulos_tras_cast / total * 100) if total > 0 else 0
        print(f"\n  {col_name}")
        print(f"    No-null: {total:,}   Fallos de conversión: {nulos_tras_cast} ({pct:.2f}%)")
        if nulos_tras_cast > 0:
            ejemplos = (
                df.filter(F.col(col_name).isNotNull())
                  .withColumn("cast_ok", F.col(col_name).cast("double"))
                  .filter(F.col("cast_ok").isNull())
                  .select(col_name)
                  .distinct()
                  .limit(15)
                  .collect()
            )
            for e in ejemplos:
                print(f"      ✗ {repr(e[col_name])}")

print("\n── Columnas string candidatas a fecha ──")
if not candidatas_fecha:
    print("  (ninguna detectada por nombre)")
else:
    for col_name in candidatas_fecha:
        total = df.filter(F.col(col_name).isNotNull()).count()
        nulos_tras_cast = (
            df.filter(F.col(col_name).isNotNull())
              .withColumn("cast_ok", F.col(col_name).cast("date"))
              .filter(F.col("cast_ok").isNull())
              .count()
        )
        pct = (nulos_tras_cast / total * 100) if total > 0 else 0
        print(f"\n  {col_name}")
        print(f"    No-null: {total:,}   Fallos de conversión: {nulos_tras_cast} ({pct:.2f}%)")
        if nulos_tras_cast > 0:
            ejemplos = (
                df.filter(F.col(col_name).isNotNull())
                  .withColumn("cast_ok", F.col(col_name).cast("date"))
                  .filter(F.col("cast_ok").isNull())
                  .select(col_name)
                  .distinct()
                  .limit(15)
                  .collect()
            )
            for e in ejemplos:
                print(f"      ✗ {repr(e[col_name])}")

print("=" * 60)

# ──────────────────────────────────────────────────────────
# 2. Formato real de las columnas de hora de inicio y fin
# ──────────────────────────────────────────────────────────
# Buscar columnas de hora por nombre, sin importar el tipo Spark.
cols_hora = [
    f.name for f in schema.fields
    if any(k in f.name.lower() for k in ("start_time", "end_time", "hora_inicio", "hora_fin", "time_start", "time_end", "begin_time", "finish_time"))
]

print()
print("=" * 60)
print("  3.2 · FORMATO REAL DE LAS COLUMNAS DE HORA")
print("=" * 60)

if not cols_hora:
    # Intento alternativo: mostrar todas las columnas que contengan "time"
    cols_hora = [f.name for f in schema.fields if "time" in f.name.lower()]

if not cols_hora:
    print("  No se encontraron columnas de hora por nombre.")
else:
    for col_name in cols_hora:
        tipo = dict((f.name, f.dataType) for f in schema.fields)[col_name]
        print(f"\n  Columna: {col_name}  (tipo Spark: {tipo})")

        n_no_null = df.filter(F.col(col_name).isNotNull()).count()
        print(f"    No-null: {n_no_null:,}")

        if n_no_null > 0:
            # Muestra de valores distintos
            muestra = (
                df.select(col_name)
                  .filter(F.col(col_name).isNotNull())
                  .distinct()
                  .orderBy(col_name)
                  .limit(20)
                  .collect()
            )
            print("    Valores distintos (muestra):")
            for e in muestra:
                print(f"      {repr(e[col_name])}")

            # Patrones: longitud y separadores
            print("    Análisis de patrón:")
            patron = (
                df.filter(F.col(col_name).isNotNull())
                  .select(
                      F.length(F.col(col_name).cast("string")).alias("len"),
                  )
                  .groupBy("len")
                  .agg(F.count("*").alias("n"))
                  .orderBy("len")
            )
            patron.show(truncate=False)

            # ¿Contiene ':' (formato HH:MM)?
            con_dospuntos = df.filter(F.col(col_name).contains(":")).count()
            sin_dospuntos = n_no_null - con_dospuntos
            print(f"    Con ':' (HH:MM…): {con_dospuntos:,}")
            print(f"    Sin ':'           {sin_dospuntos:,}")

print("=" * 60)

# ──────────────────────────────────────────────────────────
# 3. Valores distintos de banderas void y transaction_type
# ──────────────────────────────────────────────────────────
cols_flags = [
    f.name for f in schema.fields
    if any(k in f.name.lower() for k in ("void", "voided", "transaction_type"))
]

print()
print("=" * 60)
print("  3.3 · VALORES DISTINTOS DE BANDERAS VOID Y TRANSACTION_TYPE")
print("=" * 60)

if not cols_flags:
    print("  No se encontraron columnas de void o transaction_type.")
else:
    for col_name in cols_flags:
        tipo = dict((f.name, f.dataType) for f in schema.fields)[col_name]
        total = df.count()
        print(f"\n  Columna: {col_name}  (tipo Spark: {tipo})")

        valores = (
            df.groupBy(col_name)
              .agg(
                  F.count("*").alias("filas"),
                  (F.count("*") / total * 100).alias("pct"),
              )
              .orderBy(F.desc("filas"))
        )
        valores.show(truncate=False)

print("=" * 60)

# ──────────────────────────────────────────────────────────
# 4. Confirmación: identificadores (texto) vs cantidades
# ──────────────────────────────────────────────────────────
# Clasificar cada columna por su tipo Spark y por heurística de nombre.

print()
print("=" * 60)
print("  3.4 · CLASIFICACIÓN: IDENTIFICADORES (TEXTO) vs CANTIDADES")
print("=" * 60)

def clasificar(field):
    name = field.name.lower()
    t = field.dataType
    if isinstance(t, NumericType):
        if any(k in name for k in ("id", "code", "codigo", "numero", "num_")):
            return "Identificador numérico"
        return "Cantidad / métrica"
    if isinstance(t, StringType):
        if any(k in name for k in ("id", "code", "codigo", "key", "llave", "uuid", "guid", "sku", "upc", "ean", "ticket")):
            return "Identificador (texto)"
        return "Texto / descripción"
    if isinstance(t, (TimestampType, DateType)):
        return "Fecha / timestamp"
    return f"Otro ({t.simpleString()})"

print(f"\n  {'Columna':<35} {'Tipo Spark':<15} {'Clasificación'}")
print("  " + "-" * 75)
for field in sorted(schema.fields, key=lambda f: f.name.lower()):
    clase = clasificar(field)
    tipo_str = field.dataType.simpleString()
    print(f"  {field.name:<35} {tipo_str:<15} {clase}")

print("\n  ── Identificadores (texto) detectados ──")
ids = [f.name for f in schema.fields
      if isinstance(f.dataType, StringType)
      and any(k in f.name.lower() for k in ("id", "code", "codigo", "key", "llave", "uuid", "guid", "sku", "upc", "ean", "ticket"))]
for c in ids:
    print(f"    • {c}")

print("\n  ── Cantidades / métricas detectadas ──")
cants = [f.name for f in schema.fields
         if isinstance(f.dataType, NumericType)
         and not any(k in f.name.lower() for k in ("id", "code", "codigo", "numero", "num_"))]
for c in cants:
    print(f"    • {c}")

print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Valores faltantes
# MAGIC

# COMMAND ----------

# ============================================================================
# Porcentaje de nulos por columna, por versión de encabezado y por mes
# - Cadenas vacías y marcadores ("", "N/A", "NA", "NULL", "None") cuentan como nulo
# - Columnas añadidas en versiones posteriores son 100% nulas en versiones
#   anteriores: se marca como `nulo_esperado = True` para distinguirlo de un
#   faltante real.
# - Detecta columnas que dejan de llenarse en cierto periodo (porcentaje de
#   nulos salta de bajo a alto entre meses consecutivos).
# ============================================================================

from pyspark.sql import functions as F, types as T, Window as W
from functools import reduce

# ---- Parámetros: ajusta estos valores --------------------------------------
table_name          = T_BRONZE
col_version         = "version_encabezado"      # TODO: columna de versión de encabezado
col_mes             = "fecha"
excluir             = {col_version, col_mes}    # columnas a excluir del análisis
marcadores_nulo     = ["", "N/A", "n/a", "NA", "na", "NULL", "null", "None", "none", "NaN"]
umbral_decaimiento  = 0.90   # >=90% nulos tras un periodo con bajo pct
umbral_previo_bajo  = 0.20   # antes estaba <20% nulos
# ---------------------------------------------------------------------------

df_raw = spark.table(table_name).withColumn(
    "version_encabezado",
    F.when(F.col("report_group").isNotNull(), F.lit("B")).otherwise(F.lit("A")),
)
todas = [c for c in df_raw.columns if c not in excluir]
schema = {f.name: f.dataType for f in df_raw.schema.fields}

# --- Expresión para detectar nulos (reales + marcadores) por columna --------
def expr_nulo(col_name, dtype):
    col = F.col(col_name)
    if dtype == T.StringType():
        cond = col.isNull() | (F.trim(col) == "")
        if marcadores_nulo:
            cond = cond | (F.upper(F.trim(col)).isin(
                [m.upper() for m in marcadores_nulo if m != ""]
            ))
        return F.when(cond, F.lit(1)).otherwise(F.lit(0))
    else:
        return F.when(col.isNull(), F.lit(1)).otherwise(F.lit(0))

# --- 1) Tabla larga: una fila por (columna, versión, mes) -------------------
filas = []
for col_name in todas:
    nulo_expr = expr_nulo(col_name, schema[col_name])
    resumen = (
        df_raw
        .groupBy(col_version, col_mes)
        .agg(
            F.count(F.lit(1)).alias("total"),
            F.sum(nulo_expr).alias("nulos"),
        )
        .withColumn("columna", F.lit(col_name))
        .withColumn("pct_nulos",
                    F.when(F.col("total") > 0,
                           F.round(F.col("nulos") / F.col("total") * 100, 2))
                    .otherwise(F.lit(None)))
        .withColumn("es_string", F.lit(schema[col_name] == T.StringType()))
        .select("columna", col_version, col_mes, "total", "nulos", "pct_nulos", "es_string")
    )
    filas.append(resumen)

df_nulos = reduce(lambda a, b: a.unionByName(b), filas)

# --- 2) Marcar nulos esperados (columna 100% nula en versiones anteriores) ---
# Si una columna tiene <100% nulos en ALGÚN momento pero 100% en versiones
# anteriores a su primer uso, se marca como nulo_esperado = True.
w_col = W.partitionBy("columna").orderBy(col_version)

df_nulos = (
    df_nulos
    .withColumn("primer_uso", F.first(
        F.when(F.col("pct_nulos") < 100, F.col(col_version)), ignorenulls=True
    ).over(w_col))
    .withColumn("nulo_esperado",
                F.when(
                    (F.col("pct_nulos") == 100)
                    & (F.col(col_version) < F.col("primer_uso")),
                    F.lit(True)
                ).otherwise(F.lit(False)))
)

print("=== Detalle: pct de nulos por columna, versión y mes ===")
display(df_nulos.orderBy("columna", col_version, col_mes))

# --- 3) Detectar columnas que "dejan de llenarse" en un periodo --------------
# Busca saltos donde pct_nulos pasa de bajo (<umbral_previo_bajo) a alto
# (>=umbral_decaimiento) entre meses consecutivos dentro de la misma versión.
w_dec = W.partitionBy("columna", col_version).orderBy(col_mes)

df_decaimiento = (
    df_nulos
    .filter(~F.col("nulo_esperado"))
    .withColumn("pct_ant", F.lag("pct_nulos").over(w_dec))
    .withColumn("deja_de_llenarse",
                F.when(
                    (F.col("pct_ant") < (umbral_previo_bajo * 100))
                    & (F.col("pct_nulos") >= (umbral_decaimiento * 100)),
                    F.lit(True)
                ).otherwise(F.lit(False)))
    .filter(F.col("deja_de_llenarse"))
    .select(
        "columna", col_version, col_mes,
        F.col("pct_ant").alias("pct_nulos_anterior"),
        F.col("pct_nulos").alias("pct_nulos_actual"),
    )
    .orderBy("columna", col_version, col_mes)
)

print("=== Columnas que dejan de llenarse en algún periodo ===")
display(df_decaimiento)

# --- 4) Resumen ejecutivo ----------------------------------------------------
df_resumen = (
    df_nulos
    .filter(~F.col("nulo_esperado"))
    .groupBy("columna")
    .agg(
        F.round(F.avg("pct_nulos"), 2).alias("pct_nulos_promedio"),
        F.max("pct_nulos").alias("pct_nulos_max"),
        F.min("pct_nulos").alias("pct_nulos_min"),
        F.count(F.when(F.col("pct_nulos") == 100, F.lit(1))).alias("meses_100pct_nulo"),
    )
    .orderBy(F.desc("pct_nulos_promedio"))
)

print("=== Resumen por columna (excluyendo nulos esperados) ===")
display(df_resumen)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Granularidad y duplicados

# COMMAND ----------



# COMMAND ----------

# -*- coding: utf-8 -*-
"""
5 · Granularidad y duplicados
─────────────────────────────
1. Líneas por ticket y tickets por día.
2. Campos del ticket (se repiten) vs de línea (varían).
   Definición de cómo calcular ventas sin inflarlas.
3. Efecto de tender_type: si un ticket con varios métodos duplica líneas.
4. Duplicados exactos y repetición de la llave de línea.
   Un duplicado por llave no siempre es error: mismo producto pedido dos veces.
5. Definición provisional de llave de ticket y de línea.
"""

from pyspark.sql import functions as F

df = spark.table(CACHE_TABLE)

# Columnas a clasificar (excluir metadata, llave de ticket y tender_type)
META = {"_corrupt", "archivo_origen", "fecha_archivo", "ingesta_ts"}
cols_clasif = [
    c for c in df.columns
    if c not in META and c not in LLAVE_TICKET and c != "tender_type"
]

# ──────────────────────────────────────────────────────────
# 1. Agregación por ticket (una sola pasada sobre 85M filas)
# ──────────────────────────────────────────────────────────
# Para cada columna, max y min por ticket.
# Si max == min → el campo se repite (nivel ticket).
# Si max != min → el campo varía (nivel línea).
# Es más eficiente que approx_count_distinct (max/min son agregaciones simples).
agg_exprs = []
for c in cols_clasif:
    agg_exprs.extend([F.max(c).alias(f"mx_{c}"), F.min(c).alias(f"mn_{c}")])

per_ticket = (
    df.groupBy(*LLAVE_TICKET)
      .agg(
          F.count("*").alias("n_lineas"),
          F.max("tender_type").alias("mx_tender"),
          F.min("tender_type").alias("mn_tender"),
          *agg_exprs,
      )
      # n_tender: 0 = sin tender_type (v.A), 1 = un método, 2 = 2+ métodos
      .withColumn("n_tender", F.when(
          F.col("mx_tender").isNull() & F.col("mn_tender").isNull(), F.lit(0)
      ).when(
          F.col("mx_tender") == F.col("mn_tender"), F.lit(1)
      ).otherwise(F.lit(2)))
)

# Nota: .cache() no soportado en serverless Spark Connect.
# per_ticket se recomputa en cada acción; se minimizan pasadas combinando
# stats + clasificación + tender_type en una sola agg.

# ── Stats combinadas: líneas por ticket + clasificación de columnas ──
# Una sola agg sobre per_ticket (lee del caché tras la primera acción)
all_aggs = [
    F.min("n_lineas").alias("lpt_min"),
    F.percentile("n_lineas", 0.25).alias("lpt_p25"),
    F.percentile("n_lineas", 0.50).alias("lpt_med"),
    F.percentile("n_lineas", 0.75).alias("lpt_p75"),
    F.percentile("n_lineas", 0.95).alias("lpt_p95"),
    F.max("n_lineas").alias("lpt_max"),
    F.avg("n_lineas").alias("lpt_avg"),
]

for c in cols_clasif:
    same = (
        F.when(F.col(f"mx_{c}").isNull() & F.col(f"mn_{c}").isNull(), F.lit(1))
         .when(F.col(f"mx_{c}").isNull() | F.col(f"mn_{c}").isNull(), F.lit(0))
         .when(F.col(f"mx_{c}") == F.col(f"mn_{c}"), F.lit(1))
         .otherwise(F.lit(0))
    )
    all_aggs.append(F.min(same).alias(f"const_{c}"))
    all_aggs.append(F.avg(same).alias(f"pct_{c}"))

# Tender_type effect: agregación condicional en la misma pasada
for nt in [0, 1, 2]:
    all_aggs.append(F.count(F.when(F.col("n_tender") == nt, F.lit(1))).alias(f"tk_{nt}"))
    all_aggs.append(F.avg(F.when(F.col("n_tender") == nt, F.col("n_lineas"))).alias(f"al_{nt}"))

combined = per_ticket.agg(*all_aggs).collect()[0]

# ── Tickets por día (agregación separada sobre datos crudos) ──
stats_tpd = (
    df.groupBy("fecha")
      .agg(F.countDistinct(*LLAVE_TICKET).alias("tickets"))
      .agg(
          F.min("tickets").alias("min"),
          F.percentile("tickets", 0.25).alias("p25"),
          F.percentile("tickets", 0.50).alias("mediana"),
          F.percentile("tickets", 0.75).alias("p75"),
          F.percentile("tickets", 0.95).alias("p95"),
          F.max("tickets").alias("max"),
          F.avg("tickets").alias("promedio"),
      )
      .collect()[0]
)

# ──────────────────────────────────────────────────────────
# 5.1 · Líneas por ticket y tickets por día
# ──────────────────────────────────────────────────────────
print("=" * 60)
print("  5.1 · LÍNEAS POR TICKET Y TICKETS POR DÍA")
print("=" * 60)
print("\n  Líneas por ticket:")
for label in ["lpt_min", "lpt_p25", "lpt_med", "lpt_p75", "lpt_p95", "lpt_max"]:
    print(f"    {label[4:]:>8} {combined[label]:>12,.0f}")
print(f"    {'promedio':>8} {combined['lpt_avg']:>12,.1f}")

print("\n  Tickets por día:")
for label in ["min", "p25", "mediana", "p75", "p95", "max"]:
    print(f"    {label:>8} {stats_tpd[label]:>12,.0f}")
print(f"    {'promedio':>8} {stats_tpd['promedio']:>12,.0f}")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 5.2 · Campos del ticket vs de la línea
# ──────────────────────────────────────────────────────────
campos_ticket = []
campos_linea = []

print("\n  5.2 · CAMPOS DE TICKET vs LÍNEA")
print("  " + "-" * 58)
print(f"  {'Columna':<25} {'Nivel':>8} {'% constante':>13}")
print("  " + "-" * 58)

for c in cols_clasif:
    is_const = combined[f"const_{c}"]
    pct = combined[f"pct_{c}"]
    if is_const == 1:
        etiqueta = "TICKET"
        campos_ticket.append(c)
    else:
        etiqueta = "línea"
        campos_linea.append(c)
    print(f"  {c:<25} {etiqueta:>8} {pct:>12.1f}%")

print("  " + "-" * 58)
print(f"\n  Campos de TICKET ({len(campos_ticket)}): {campos_ticket}")
print(f"  Campos de LÍNEA  ({len(campos_linea)}): {campos_linea}")

print("\n  ── Cálculo de ventas SIN inflarlas ──")
print("    total, tax, total_discount  → TICKET: usar DISTINCT por ticket")
print("    quantity × menu_price        → LÍNEA:  sumar por ticket")
print("    item_discount                → LÍNEA:  sumar por ticket")
print("    Ventas netas por línea  = quantity × menu_price − item_discount")
print("    Ventas netas por ticket = SUM(ventas por línea) ≈ total")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 5.3 · Efecto de tender_type sobre el número de filas
# ──────────────────────────────────────────────────────────
# Resultados ya calculados en combined (agregación condicional)
tender_data = [
    (0, combined["tk_0"], combined["al_0"]),
    (1, combined["tk_1"], combined["al_1"]),
    (2, combined["tk_2"], combined["al_2"]),
]
tender_stats = spark.createDataFrame(
    tender_data, ["n_tender", "tickets", "avg_lineas"]
)

print("\n  5.3 · EFECTO DE tender_type SOBRE EL NÚMERO DE FILAS")
print("  " + "-" * 58)
print("  n_tender = 0 → sin tender_type (v.A 19 cols)")
print("  n_tender = 1 → un método de pago")
print("  n_tender = 2 → dos o más métodos de pago")
print("  " + "-" * 58)
display(tender_stats)
print("  Si avg_líneas(n_tender=2) ≈ 2× avg_líneas(n_tender=1) →")
print("  las líneas se duplican por cada método de pago.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 5.4 · Duplicados exactos y repetición de la llave de línea
# ──────────────────────────────────────────────────────────
# Duplicados exactos: hash SHA-256 de todas las columnas
# (más eficiente que df.distinct().count() que baraja 26 columnas)
data_cols = [c for c in df.columns]
hash_expr = F.sha2(
    F.concat_ws("\x1f", *[F.coalesce(F.col(c).cast("string"), F.lit("\x00")) for c in data_cols]),
    256,
)

dup_stats = (
    df.select(hash_expr.alias("h"))
      .groupBy("h")
      .agg(F.count("*").alias("n"))
      .agg(
          F.count("*").alias("grupos_totales"),
          F.coalesce(F.sum(F.when(F.col("n") > 1, F.col("n"))), F.lit(0)).alias("filas_duplicadas"),
          F.coalesce(F.sum(F.when(F.col("n") > 1, F.lit(1))), F.lit(0)).alias("grupos_duplicados"),
          F.max("n").alias("max_repeticion"),
      )
      .collect()[0]
)

# Repetición de la llave de línea
rep_llave = df.groupBy(*LLAVE_LINEA).agg(F.count("*").alias("n"))
stats_rep = rep_llave.agg(
    F.max("n").alias("max_rep"),
    F.avg("n").alias("avg_rep"),
    F.coalesce(F.count(F.when(F.col("n") > 1, F.lit(1))), F.lit(0)).alias("n_repetidas"),
    F.count("*").alias("n_grupos"),
).collect()[0]

print("\n  5.4 · DUPLICADOS EXACTOS Y LLAVE DE LÍNEA")
print("=" * 60)
print("  Duplicados exactos (todas las columnas):")
print(f"    Grupos totales       {dup_stats['grupos_totales']:>15,}")
print(f"    Grupos duplicados    {dup_stats['grupos_duplicados']:>15,}")
print(f"    Filas duplicadas     {dup_stats['filas_duplicadas']:>15,}")
n_total_approx = dup_stats['grupos_totales'] + dup_stats['filas_duplicadas']
pct_dup = (dup_stats['filas_duplicadas'] / n_total_approx * 100) if n_total_approx > 0 else 0
print(f"    % filas duplicadas   {pct_dup:>14.2f}%")
print(f"    Máx repetición       {dup_stats['max_repeticion']:>15,}")

print(f"\n  Repetición de la llave de línea: {LLAVE_LINEA}")
print(f"    Grupos totales       {stats_rep['n_grupos']:>15,}")
print(f"    Grupos repetidos     {stats_rep['n_repetidas']:>15,}")
pct_rep = (stats_rep['n_repetidas'] / stats_rep['n_grupos'] * 100) if stats_rep['n_grupos'] > 0 else 0
print(f"    % grupos repetidos   {pct_rep:>14.2f}%")
print(f"    Máx repetición       {stats_rep['max_rep']:>15,}")
print(f"    Rep. promedio        {stats_rep['avg_rep']:>15.2f}")

print("\n  Muestra de grupos con repetición (top 10):")
display(
    rep_llave.filter(F.col("n") > 1)
    .orderBy(F.desc("n"))
    .limit(10)
)

print("  Un duplicado por llave no siempre es error:")
print("  puede ser el mismo producto pedido dos veces en el mismo ticket.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 5.5 · Definición provisional de llaves
# ──────────────────────────────────────────────────────────
print("\n  5.5 · DEFINICIÓN PROVISIONAL DE LLAVES")
print("=" * 60)
print(f"  Llave de ticket:  {LLAVE_TICKET}")
print(f"    → tienda + fecha + check_number")
print(f"  Llave de línea:   {LLAVE_LINEA}")
print(f"    → ticket + menu_item + pos_code")
print()
print("  Notas:")
print(f"  • {stats_rep['n_grupos']:,} grupos de llave de línea, "
      f"{stats_rep['n_repetidas']:,} con repetición ({pct_rep:.1f}%).")
print("  • Para ventas sin inflar: sumar campos de LÍNEA (quantity × menu_price),")
print("    NO sumar campos de TICKET (total, tax, total_discount).")
print(f"  • {dup_stats['grupos_duplicados']:,} grupos con duplicados exactos "
      f"({dup_stats['filas_duplicadas']:,} filas).")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. ANALSIS DESCRIPTIVO

# COMMAND ----------

# DBTITLE 1,6a. Resumen numérico
# -*- coding: utf-8 -*-
"""
6a · Resumen numérico
─────────────────────
1. Mín, máx, media, mediana y percentiles 1, 99 y 99.9 de las variables numéricas.
2. Conteo de negativos, ceros y nulos.
3. Cardinalidad y principales valores de las categóricas
   (menu_item, pop, report_group, transaction_type, tender_type).

Nota: total, tax y total_discount son campos de TICKET (se repiten por línea).
      quantity, menu_price e item_discount son campos de LÍNEA.
      Las estadísticas son por fila, no por ticket.
"""

from pyspark.sql import functions as F
from pyspark.sql import Row

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Estadísticas de variables numéricas (una sola pasada)
# ──────────────────────────────────────────────────────────
agg_exprs = []
for col_name in COLS_NUMERICAS:
    c = F.col(col_name)
    agg_exprs.extend([
        F.min(col_name).alias(f"{col_name}_min"),
        F.max(col_name).alias(f"{col_name}_max"),
        F.avg(col_name).alias(f"{col_name}_avg"),
        F.percentile(col_name, 0.01).alias(f"{col_name}_p1"),
        F.percentile(col_name, 0.50).alias(f"{col_name}_p50"),
        F.percentile(col_name, 0.99).alias(f"{col_name}_p99"),
        F.percentile(col_name, 0.999).alias(f"{col_name}_p999"),
        F.count(F.when(c < 0, F.lit(1))).alias(f"{col_name}_neg"),
        F.count(F.when(c == 0, F.lit(1))).alias(f"{col_name}_zeros"),
        F.count(F.when(c.isNull(), F.lit(1))).alias(f"{col_name}_nulls"),
    ])

stats = df.agg(*agg_exprs).collect()[0]

# Construir tabla resumen
rows = []
for col_name in COLS_NUMERICAS:
    def v(suffix):
        val = stats[f"{col_name}_{suffix}"]
        return float(val) if val is not None else None

    rows.append(Row(
        variable=col_name,
        min=v("min"), p1=v("p1"), mediana=v("p50"), media=v("avg"),
        p99=v("p99"), p999=v("p999"), max=v("max"),
        negativos=stats[f"{col_name}_neg"],
        ceros=stats[f"{col_name}_zeros"],
        nulos=stats[f"{col_name}_nulls"],
    ))

resumen_num = spark.createDataFrame(rows)

print("=" * 60)
print("  6a · RESUMEN NUMÉRICO")
print("=" * 60)
print("  total, tax, total_discount \u2192 TICKET (repetidas por línea)")
print("  quantity, menu_price, item_discount \u2192 LÍNEA")
print()
display(resumen_num)

# ──────────────────────────────────────────────────────────
# 2. Conteo de negativos, ceros y nulos
# ──────────────────────────────────────────────────────────
print("\n  Valores anómalos:")
print("  " + "-" * 58)
print(f"  {'Variable':<20} {'Negativos':>12} {'Ceros':>12} {'Nulos':>12}")
print("  " + "-" * 58)
for col_name in COLS_NUMERICAS:
    neg = stats[f"{col_name}_neg"]
    zeros = stats[f"{col_name}_zeros"]
    nulls = stats[f"{col_name}_nulls"]
    print(f"  {col_name:<20} {neg:>12,} {zeros:>12,} {nulls:>12,}")
print("  " + "-" * 58)
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 3. Cardinalidad y principales valores de categóricas
# ──────────────────────────────────────────────────────────
cat_cols = ["menu_item", "pop", "report_group", "transaction_type", "tender_type"]

cardinalidades = df.agg(*[F.countDistinct(c).alias(c) for c in cat_cols]).collect()[0]

print("\n  Cardinalidad de variables categóricas:")
print("  " + "-" * 58)
for c in cat_cols:
    print(f"  {c:<25} {cardinalidades[c]:>10,}")
print("  " + "-" * 58)

for c in cat_cols:
    print(f"\n  Top 20 valores de '{c}':")
    top = (
        df.filter(F.col(c).isNotNull())
          .groupBy(c)
          .agg(F.count("*").alias("filas"))
          .orderBy(F.desc("filas"))
          .limit(20)
    )
    display(top)

print("=" * 60)

# COMMAND ----------

# DBTITLE 1,6b. Forma de las distribuciones
# -*- coding: utf-8 -*-
"""
6b · Forma de las distribuciones (normalidad como diagnóstico)
──────────────────────────────────────────────────────────────
1. Asimetría y curtosis a nivel línea, ticket y tienda-día.
2. Histograma y Q-Q sobre una muestra, en escala original y logarítmica.
3. Descuentos: solo valores > 0, con % de ceros reportado aparte.

No se usan pruebas formales de normalidad: con 85M filas cualquier
desviación mínima las rechaza. La mayoría de las variables no será normal.
La normalidad se exige a los residuos de un modelo, no a las variables.
"""

from pyspark.sql import functions as F
from pyspark.sql import Row
import matplotlib.pyplot as plt
import numpy as np
from scipy.stats import probplot

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Agregaciones por ticket y por tienda-día
# ──────────────────────────────────────────────────────────
# Ticket: max para campos de ticket, sum para campos de línea
df_ticket = df.groupBy(*LLAVE_TICKET).agg(
    F.max("total").alias("total"),
    F.max("tax").alias("tax"),
    F.max("total_discount").alias("total_discount"),
    F.sum("quantity").alias("quantity"),
    F.sum("item_discount").alias("item_discount"),
    (F.sum(F.col("quantity") * F.col("menu_price"))).alias("ticket_sales"),
)

# Tienda-día: suma sobre tickets (cada ticket ya aparece una sola vez)
df_sd = df_ticket.groupBy("store_id", "fecha").agg(
    F.sum("total").alias("total"),
    F.sum("tax").alias("tax"),
    F.sum("total_discount").alias("total_discount"),
    F.sum("quantity").alias("quantity"),
    F.sum("item_discount").alias("item_discount"),
    F.sum("ticket_sales").alias("ticket_sales"),
)

# ──────────────────────────────────────────────────────────
# 2. Skewness y curtosis a 3 niveles (una pasada por nivel)
# ──────────────────────────────────────────────────────────
vars_line = COLS_NUMERICAS
vars_agg = ["total", "tax", "total_discount", "quantity", "item_discount", "ticket_sales"]

def skew_kurt(cols):
    exprs = []
    for c in cols:
        exprs += [F.skewness(c).alias(f"{c}_skew"), F.kurtosis(c).alias(f"{c}_kurt")]
    return exprs

# Línea: una pasada sobre 85M filas + conteos de ceros para descuentos
line_agg = skew_kurt(vars_line) + [
    F.count(F.when(F.col("item_discount") == 0, F.lit(1))).alias("id_zeros"),
    F.count(F.when(F.col("item_discount") > 0, F.lit(1))).alias("id_pos"),
    F.count(F.when(F.col("total_discount") == 0, F.lit(1))).alias("td_zeros"),
    F.count(F.when(F.col("total_discount") > 0, F.lit(1))).alias("td_pos"),
    F.count(F.lit(1)).alias("n_total"),
]
line_stats = df.agg(*line_agg).collect()[0]

ticket_stats = df_ticket.agg(*skew_kurt(vars_agg)).collect()[0]
sd_stats = df_sd.agg(*skew_kurt(vars_agg)).collect()[0]

# Descuentos: skewness/kurtosis solo sobre > 0
disc_line = df.filter(F.col("item_discount") > 0).agg(
    F.skewness("item_discount").alias("s"), F.kurtosis("item_discount").alias("k")
).collect()[0]
disc_ticket = df_ticket.filter(F.col("total_discount") > 0).agg(
    F.skewness("total_discount").alias("s"), F.kurtosis("total_discount").alias("k")
).collect()[0]

# ──────────────────────────────────────────────────────────
# 3. Tabla resumen
# ──────────────────────────────────────────────────────────
rows = []
for c in vars_line:
    rows.append(Row(variable=c, nivel="línea",
        skewness=float(line_stats[f"{c}_skew"]) if line_stats[f"{c}_skew"] is not None else None,
        kurtosis=float(line_stats[f"{c}_kurt"]) if line_stats[f"{c}_kurt"] is not None else None))
for c in vars_agg:
    for nivel, st in [("ticket", ticket_stats), ("tienda-día", sd_stats)]:
        rows.append(Row(variable=c, nivel=nivel,
            skewness=float(st[f"{c}_skew"]) if st[f"{c}_skew"] is not None else None,
            kurtosis=float(st[f"{c}_kurt"]) if st[f"{c}_kurt"] is not None else None))

forma_df = spark.createDataFrame(rows)

print("=" * 60)
print("  6b · FORMA DE LAS DISTRIBUCIONES")
print("=" * 60)
print("  skew=0 simétrica | >0 cola derecha | <0 cola izquierda")
print("  kurt=0 normal    | >0 colas pesadas | <0 colas ligeras")
print()
display(forma_df)

print("\n  Descuentos (solo valores > 0):")
print("  " + "-" * 58)
n = line_stats["n_total"]
for nombre, zeros, pos, sk in [
    ("item_discount", line_stats["id_zeros"], line_stats["id_pos"], disc_line),
    ("total_discount", line_stats["td_zeros"], line_stats["td_pos"], disc_ticket),
]:
    pct0 = zeros / n * 100 if n > 0 else 0
    print(f"  {nombre:<20} ceros={pct0:.1f}%  positivos={pos:,}  skew={sk['s']:.2f}  kurt={sk['k']:.2f}")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 4. Muestra para gráficas (~5000 filas por nivel)
# ──────────────────────────────────────────────────────────
line_s = (df.sample(False, 0.0001, seed=SEED)
          .select("quantity", "menu_price", "item_discount")
          .limit(5000).toPandas())

ticket_s = (df_ticket.sample(False, 0.001, seed=SEED)
            .select("total", "total_discount", "ticket_sales")
            .limit(5000).toPandas())

# ──────────────────────────────────────────────────────────
# 5. Histogramas (original + log)
# ──────────────────────────────────────────────────────────
plot_vars = [
    ("total (ticket)", ticket_s["total"]),
    ("quantity (línea)", line_s["quantity"]),
    ("menu_price (línea)", line_s["menu_price"]),
    ("item_discount >0 (línea)", line_s.loc[line_s["item_discount"] > 0, "item_discount"]),
]

fig, axes = plt.subplots(4, 2, figsize=(12, 16))
for i, (name, data) in enumerate(plot_vars):
    axes[i, 0].hist(data, bins=50, edgecolor="none", color=PALETA["sin_promo"])
    axes[i, 0].set_title(name, fontsize=11)
    axes[i, 0].set_xlabel("Valor")
    pos = data[data > 0]
    if len(pos) > 10:
        axes[i, 1].hist(np.log10(pos), bins=50, edgecolor="none", color=PALETA["promo"])
        axes[i, 1].set_title(f"{name} [log10, >0]", fontsize=11)
        axes[i, 1].set_xlabel("log10(valor)")
    else:
        axes[i, 1].text(0.5, 0.5, "Insuficientes datos >0", ha="center", va="center",
                        transform=axes[i, 1].transAxes)
fig.suptitle("Histogramas — escala original y logarítmica", fontsize=14, fontweight="bold")
plt.tight_layout()
plt.show()

# ──────────────────────────────────────────────────────────
# 6. Gráficos Q-Q (original + log)
# ──────────────────────────────────────────────────────────
fig2, axes2 = plt.subplots(4, 2, figsize=(12, 16))
for i, (name, data) in enumerate(plot_vars):
    probplot(np.asarray(data, dtype=float), dist="norm", plot=axes2[i, 0])
    axes2[i, 0].set_title(name, fontsize=11)
    pos = data[data > 0]
    if len(pos) > 10:
        probplot(np.log10(np.asarray(pos, dtype=float)), dist="norm", plot=axes2[i, 1])
        axes2[i, 1].set_title(f"{name} [log10, >0]", fontsize=11)
    else:
        axes2[i, 1].text(0.5, 0.5, "Insuficientes datos >0", ha="center", va="center",
                         transform=axes2[i, 1].transAxes)
fig2.suptitle("Gráficos Q-Q — escala original y logarítmica", fontsize=14, fontweight="bold")
plt.tight_layout()
plt.show()

# ──────────────────────────────────────────────────────────
# 7. Notas
# ──────────────────────────────────────────────────────────
print("\n  Notas:")
print("  • No se aplican pruebas formales de normalidad (Shapiro, etc.).")
print("    Con 85M filas, cualquier desviación mínima las rechaza.")
print("  • La mayoría de las variables no será normal: precios discretos,")
print("    cantidades casi siempre 1, descuentos con masa en 0, totales asimétricos.")
print("=" * 60)

# COMMAND ----------

# DBTITLE 1,6c. Outliers (solo detección y cuantificación)
# -*- coding: utf-8 -*-
"""
6c · Outliers (solo detección y cuantificación)
──────────────────────────────────────────────
1. Errores de datos (reglas de negocio).
2. Valores reales pero extremos (percentiles e IQR).
3. Anomalías estructurales (mediana y MAD por tienda).
No se usa z-score clásico (asimetría) ni se elimina nada.
"""

from pyspark.sql import functions as F
from pyspark.sql import Row
from pyspark.sql.window import Window

df = spark.table(CACHE_TABLE)
QTY_MAX = 50

# ──────────────────────────────────────────────────────────
# 1. Errores de datos (reglas de negocio)
# ──────────────────────────────────────────────────────────
rule = df.agg(
    F.count(F.when(F.col("menu_price") <= 0, F.lit(1))).alias("price_le0"),
    F.count(F.when(F.col("quantity") <= 0, F.lit(1))).alias("qty_le0"),
    F.count(F.when(F.col("quantity") > QTY_MAX, F.lit(1))).alias("qty_high"),
    F.count(F.when(F.col("item_discount") < 0, F.lit(1))).alias("disc_neg"),
    F.count(F.when((F.col("item_discount") > F.col("menu_price")) & (F.col("menu_price") > 0), F.lit(1))).alias("disc_gt_price"),
    F.count(F.when(F.col("total") < 0, F.lit(1))).alias("total_neg"),
    F.count(F.when(F.col("tax") < 0, F.lit(1))).alias("tax_neg"),
    F.count(F.when(F.col("total_discount") < 0, F.lit(1))).alias("td_neg"),
    F.count(F.lit(1)).alias("n"),
).collect()[0]

n = rule["n"]
print("=" * 60)
print("  6c · OUTLIERS (solo detección y cuantificación)")
print("=" * 60)
print("\n  1. ERRORES DE DATOS (reglas de negocio)")
print("  " + "-" * 58)
print(f"  {'Regla':<32} {'Filas':>12} {'%':>8}")
print("  " + "-" * 58)
for nombre, cnt in [
    ("menu_price <= 0", rule["price_le0"]),
    ("quantity <= 0", rule["qty_le0"]),
    (f"quantity > {QTY_MAX}", rule["qty_high"]),
    ("item_discount < 0", rule["disc_neg"]),
    ("item_discount > menu_price (>0)", rule["disc_gt_price"]),
    ("total < 0", rule["total_neg"]),
    ("tax < 0", rule["tax_neg"]),
    ("total_discount < 0", rule["td_neg"]),
]:
    print(f"  {nombre:<32} {cnt:>12,} {cnt/n*100:>7.3f}%")
print("  " + "-" * 58)

# Cruce con transaction_type (¿errores o reembolsos?)
print("\n  Cruce con transaction_type (top 10):")
cross = (df.groupBy("transaction_type").agg(
    F.count(F.lit(1)).alias("n_rows"),
    F.count(F.when(
        (F.col("menu_price") <= 0) | (F.col("quantity") <= 0) |
        (F.col("quantity") > QTY_MAX) | (F.col("item_discount") < 0) |
        ((F.col("item_discount") > F.col("menu_price")) & (F.col("menu_price") > 0)) |
        (F.col("total") < 0) | (F.col("tax") < 0) | (F.col("total_discount") < 0),
        F.lit(1)
    )).alias("n_violations"),
).withColumn("pct_viol", F.round(F.col("n_violations") / F.col("n_rows") * 100, 2))
 .orderBy(F.desc("n_rows")).limit(10))
display(cross)
print("  Si las violaciones se concentran en REFUND/VOID ->")
print("  pueden ser operaciones legítimas, no errores.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 2. Valores reales pero extremos (percentiles e IQR)
# ──────────────────────────────────────────────────────────
df_ticket = df.groupBy(*LLAVE_TICKET).agg(
    F.max("total").alias("total"), F.max("tax").alias("tax"),
    F.max("total_discount").alias("total_discount"),
    F.sum("quantity").alias("quantity"),
    F.sum("item_discount").alias("item_discount"),
    (F.sum(F.col("quantity") * F.col("menu_price"))).alias("ticket_sales"),
)
df_sd = df_ticket.groupBy("store_id", "fecha").agg(
    F.sum("total").alias("total"), F.sum("tax").alias("tax"),
    F.sum("total_discount").alias("total_discount"),
    F.sum("quantity").alias("quantity"),
    F.sum("item_discount").alias("item_discount"),
    F.sum("ticket_sales").alias("ticket_sales"),
)

vars_line = COLS_NUMERICAS
vars_agg = ["total", "tax", "total_discount", "quantity", "item_discount", "ticket_sales"]

def compute_iqr(frame, cols, label):
    """Q1, Q3, IQR, fences y conteo de outliers en 2 pasadas."""
    pct = frame.agg(
        *[F.percentile(c, 0.25).alias(f"{c}_q1") for c in cols],
        *[F.percentile(c, 0.75).alias(f"{c}_q3") for c in cols],
    ).collect()[0]
    fences = {}
    for c in cols:
        q1 = float(pct[f"{c}_q1"]) if pct[f"{c}_q1"] is not None else 0.0
        q3 = float(pct[f"{c}_q3"]) if pct[f"{c}_q3"] is not None else 0.0
        iqr = q3 - q1
        fences[c] = (q1 - 1.5*iqr, q3 + 1.5*iqr, q1, q3, iqr)
    out_exprs = []
    for c in cols:
        lo, hi = fences[c][0], fences[c][1]
        out_exprs += [
            F.count(F.when(F.col(c) < lo, F.lit(1))).alias(f"{c}_low"),
            F.count(F.when(F.col(c) > hi, F.lit(1))).alias(f"{c}_high"),
        ]
    out = frame.agg(*out_exprs).collect()[0]
    rows = []
    for c in cols:
        lo, hi, q1, q3, iqr = fences[c]
        nl, nh = out[f"{c}_low"], out[f"{c}_high"]
        rows.append(Row(nivel=label, variable=c, q1=round(q1, 2), q3=round(q3, 2),
                        iqr=round(iqr, 2), lim_inf=round(lo, 2), lim_sup=round(hi, 2),
                        n_low=nl, n_high=nh, n_outliers=nl + nh))
    return rows

print("\n  2. VALORES EXTREMOS (percentiles e IQR)")
print("  " + "-" * 58)
iqr_rows = (compute_iqr(df, vars_line, "línea")
           + compute_iqr(df_ticket, vars_agg, "ticket")
           + compute_iqr(df_sd, vars_agg, "tienda-día"))
display(spark.createDataFrame(iqr_rows))
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 3. Anomalías estructurales (mediana y MAD por tienda)
# ──────────────────────────────────────────────────────────
# Score robusto: modified z-score = 0.6745 * (x - median) / MAD
# Anomalía si |modified z-score| > 3.5
w = Window.partitionBy("store_id")
df_sd_a = (df_sd
    .withColumn("store_median", F.percentile_approx("total", 0.5).over(w))
    .withColumn("abs_dev", F.abs(F.col("total") - F.col("store_median")))
    .withColumn("store_mad", F.percentile_approx("abs_dev", 0.5).over(w))
    .withColumn("mod_z", F.when(F.col("store_mad") > 0,
        0.6745 * (F.col("total") - F.col("store_median")) / F.col("store_mad")
    ).otherwise(F.lit(0.0)))
    .withColumn("is_anomaly", F.when(F.abs(F.col("mod_z")) > 3.5, F.lit(1)).otherwise(F.lit(0)))
    .withColumn("dia_semana", F.date_format("fecha", "EEEE"))
    .withColumn("mes", F.date_format("fecha", "yyyy-MM"))
)

anom = df_sd_a.agg(
    F.count(F.lit(1)).alias("n"),
    F.sum("is_anomaly").alias("n_anom"),
).collect()[0]

print("\n  3. ANOMALÍAS ESTRUCTURALES (mediana y MAD por tienda)")
print("  " + "-" * 58)
print(f"  Umbral: |modified z-score| > 3.5")
print(f"  Store-días totales:  {anom['n']:>10,}")
print(f"  Store-días anómalos: {anom['n_anom']:>10,}")
pct_anom = anom['n_anom'] / anom['n'] * 100 if anom['n'] > 0 else 0
print(f"  % anómalos:          {pct_anom:>9.2f}%")

print("\n  Desglose por día de la semana:")
display(df_sd_a.groupBy("dia_semana").agg(
    F.count(F.lit(1)).alias("n_dias"),
    F.sum("is_anomaly").alias("n_anom"),
).orderBy(F.desc("n_anom")))

print("\n  Desglose por mes:")
display(df_sd_a.groupBy("mes").agg(
    F.count(F.lit(1)).alias("n_dias"),
    F.sum("is_anomaly").alias("n_anom"),
).orderBy("mes"))
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 4. Revisión manual de casos extremos
# ──────────────────────────────────────────────────────────
print("\n  4. REVISIÓN MANUAL DE CASOS EXTREMOS")
print("  " + "-" * 58)

print("\n  Top 20 store-días más anómalos (|mod_z| más alto):")
display(df_sd_a.filter(F.col("is_anomaly") == 1)
    .select("store_id", "fecha", "total", "store_median", "store_mad", "mod_z", "dia_semana")
    .orderBy(F.desc(F.abs("mod_z"))).limit(20))

print("\n  Top 20 filas con total más alto:")
display(df.select(*LLAVE_TICKET, "total", "quantity", "menu_price", "menu_item", "transaction_type")
    .orderBy(F.desc("total")).limit(20))

print("\n  Top 20 filas con quantity más alto:")
display(df.select(*LLAVE_TICKET, "quantity", "menu_price", "menu_item", "transaction_type")
    .orderBy(F.desc("quantity")).limit(20))

print("\n  Notas:")
print("  • No se usa z-score clásico por la asimetría de los datos.")
print("  • No se elimina nada: solo detección y cuantificación.")
print("  • Los outliers reales extremos (IQR) pueden ser tickets grandes")
print("    o eventos especiales, no necesariamente errores.")
print("  • Las anomalías estructurales (MAD) identifican store-días")
print("    atípicos respecto al patrón propio de cada tienda.")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##7. Descuentos y promociones

# COMMAND ----------

# DBTITLE 1,7. Descuentos y promociones
# -*- coding: utf-8 -*-
"""
7 · Descuentos y promociones
────────────────────────────
1. % de líneas con item_discount > 0 y tickets con total_discount > 0.
2. Distribución del descuento (monto y como % del precio de lista).
3. Relación item_discount vs total_discount: ¿se suman o son independientes?
4. Productos con más descuento y evolución mensual de la tasa.
5. Cambios de precio de lista en el tiempo (no son promociones).
6. Definición candidata de promoción a validar con el cliente.
"""

from pyspark.sql import functions as F
from pyspark.sql import Row
import matplotlib.pyplot as plt
import numpy as np

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Cobertura de descuentos
# ──────────────────────────────────────────────────────────
line_cov = df.agg(
    F.count(F.when(F.col("item_discount") > 0, F.lit(1))).alias("n_disc"),
    F.count(F.when((F.col("item_discount") > 0) & (F.col("menu_price") > 0), F.lit(1))).alias("n_disc_price"),
    F.count(F.when((F.col("item_discount") > 0) & (F.col("menu_price") <= 0), F.lit(1))).alias("n_disc_noprice"),
    F.count(F.lit(1)).alias("n"),
).collect()[0]

ticket_cov = df.groupBy(*LLAVE_TICKET).agg(
    F.max("total_discount").alias("td")
).agg(
    F.count(F.when(F.col("td") > 0, F.lit(1))).alias("n_disc"),
    F.count(F.lit(1)).alias("n"),
).collect()[0]

print("=" * 60)
print("  7 · DESCUENTOS Y PROMOCIONES")
print("=" * 60)
print("\n  1. COBERTURA DE DESCUENTOS")
print("  " + "-" * 58)
pct_line = line_cov["n_disc"] / line_cov["n"] * 100 if line_cov["n"] > 0 else 0
pct_ticket = ticket_cov["n_disc"] / ticket_cov["n"] * 100 if ticket_cov["n"] > 0 else 0
print(f"  Líneas con item_discount > 0:      {line_cov['n_disc']:>12,} ({pct_line:.2f}%)")
print(f"  Tickets con total_discount > 0:    {ticket_cov['n_disc']:>12,} ({pct_ticket:.2f}%)")
print(f"  Líneas con descuento y price > 0:   {line_cov['n_disc_price']:>12,}")
print(f"  Líneas con descuento y price ≤ 0:   {line_cov['n_disc_noprice']:>12,}")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 2. Distribución del descuento (monto y % del precio)
# ──────────────────────────────────────────────────────────
disc_stats = df.filter(
    (F.col("item_discount") > 0) & (F.col("menu_price") > 0)
).agg(
    F.percentile("item_discount", 0.25).alias("m_q1"),
    F.percentile("item_discount", 0.50).alias("m_med"),
    F.percentile("item_discount", 0.75).alias("m_q3"),
    F.percentile("item_discount", 0.95).alias("m_p95"),
    F.avg("item_discount").alias("m_avg"),
    F.percentile(F.col("item_discount") / F.col("menu_price") * 100, 0.25).alias("p_q1"),
    F.percentile(F.col("item_discount") / F.col("menu_price") * 100, 0.50).alias("p_med"),
    F.percentile(F.col("item_discount") / F.col("menu_price") * 100, 0.75).alias("p_q3"),
    F.percentile(F.col("item_discount") / F.col("menu_price") * 100, 0.95).alias("p_p95"),
    F.avg(F.col("item_discount") / F.col("menu_price") * 100).alias("p_avg"),
    F.count(F.lit(1)).alias("n"),
).collect()[0]

print("\n  2. DISTRIBUCIÓN DEL DESCUENTO (item_discount > 0, menu_price > 0)")
print("  " + "-" * 58)
print(f"  n = {disc_stats['n']:,}")
print(f"\n  Monto del descuento ($):")
print(f"    Q1={float(disc_stats['m_q1']):.2f}  Mediana={float(disc_stats['m_med']):.2f}  "
      f"Q3={float(disc_stats['m_q3']):.2f}  P95={float(disc_stats['m_p95']):.2f}  Media={float(disc_stats['m_avg']):.2f}")
print(f"\n  Como % del precio de lista:")
print(f"    Q1={float(disc_stats['p_q1']):.1f}%  Mediana={float(disc_stats['p_med']):.1f}%  "
      f"Q3={float(disc_stats['p_q3']):.1f}%  P95={float(disc_stats['p_p95']):.1f}%  Media={float(disc_stats['p_avg']):.1f}%")

# Histograma del % de descuento (muestra)
disc_sample = (df.filter(
    (F.col("item_discount") > 0) & (F.col("menu_price") > 0)
).sample(False, 0.1, seed=SEED)
 .select((F.col("item_discount") / F.col("menu_price") * 100).alias("disc_pct"))
 .limit(5000).toPandas())

fig, ax = plt.subplots(figsize=(10, 5))
ax.hist(np.asarray(disc_sample["disc_pct"], dtype=float), bins=50, edgecolor="none", color=PALETA["promo"])
ax.set_title("Distribución del descuento como % del precio de lista", fontsize=13)
ax.set_xlabel("Descuento (%)")
ax.set_ylabel("Frecuencia")
plt.tight_layout()
plt.show()
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 3. Relación item_discount vs total_discount
# ──────────────────────────────────────────────────────────
ticket_comp = df.groupBy(*LLAVE_TICKET).agg(
    F.sum("item_discount").alias("sum_item"),
    F.max("total_discount").alias("total_disc"),
).withColumn("diff", F.col("total_disc") - F.col("sum_item"))

comp_stats = ticket_comp.agg(
    F.count(F.when(F.col("diff") == 0, F.lit(1))).alias("n_match"),
    F.count(F.when(F.col("diff") != 0, F.lit(1))).alias("n_diff"),
    F.count(F.when(F.col("diff") > 0, F.lit(1))).alias("n_pos"),
    F.count(F.when(F.col("diff") < 0, F.lit(1))).alias("n_neg"),
    F.count(F.lit(1)).alias("n"),
    F.avg("diff").alias("avg_diff"),
    F.percentile("diff", 0.50).alias("med_diff"),
).collect()[0]

print("\n  3. RELACIÓN item_discount vs total_discount")
print("  " + "-" * 58)
n_tk = comp_stats["n"]
print(f"  ¿total_discount = sum(item_discount)?")
print(f"    Coinciden (diff=0):      {comp_stats['n_match']:>10,} ({comp_stats['n_match']/n_tk*100:.1f}%)")
print(f"    Difieren (diff≠0):      {comp_stats['n_diff']:>10,} ({comp_stats['n_diff']/n_tk*100:.1f}%)")
print(f"      diff > 0 (total>sum):  {comp_stats['n_pos']:>10,}")
print(f"      diff < 0 (total<sum):  {comp_stats['n_neg']:>10,}")
print(f"    diff promedio: {float(comp_stats['avg_diff']):.4f}  mediana: {float(comp_stats['med_diff']):.4f}")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 4. Productos con más descuento + evolución mensual
# ──────────────────────────────────────────────────────────
top_disc = (df.filter(F.col("item_discount") > 0)
    .groupBy("menu_item").agg(
        F.sum("item_discount").alias("total_disc"),
        F.count(F.lit(1)).alias("n_lines"),
        F.avg("item_discount").alias("avg_disc"),
    ).orderBy(F.desc("total_disc")).limit(20))

print("\n  4a. TOP 20 PRODUCTOS CON MÁS DESCUENTO")
print("  " + "-" * 58)
display(top_disc)



# ──────────────────────────────────────────────────────────
# 5. Cambios de precio de lista (no son promociones)
# ──────────────────────────────────────────────────────────
price_card = (df.filter(F.col("menu_price") > 0)
    .groupBy("menu_item").agg(
        F.countDistinct("menu_price").alias("n_prices"),
        F.min("menu_price").alias("min_price"),
        F.max("menu_price").alias("max_price"),
    ).filter(F.col("n_prices") > 1)
    .orderBy(F.desc("n_prices")).limit(20))

print("\n  5. CAMBIOS DE PRECIO DE LISTA (no son promociones)")
print("  " + "-" * 58)
display(price_card)

# Historial de precios para top 5 productos con más precios distintos
top_price_products = [r["menu_item"] for r in price_card.limit(5).collect()]
if top_price_products:
    price_hist = (df.filter(
        (F.col("menu_price") > 0) & (F.col("menu_item").isin(top_price_products))
    ).groupBy("menu_item", "menu_price").agg(
        F.min("fecha").alias("primera_fecha"),
        F.max("fecha").alias("ultima_fecha"),
    ).orderBy("menu_item", "primera_fecha"))
    print("\n  Historial de precios (top 5 productos con más cambios):")
    display(price_hist)
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 6. Definición candidata de promoción
# ──────────────────────────────────────────────────────────
print("\n  6. DEFINICIÓN CANDIDATA DE PROMOCIÓN")
print("  " + "-" * 58)
print("  Una línea se considera en promoción si:")
print("    1. item_discount > 0")
print("    2. menu_price > 0 (precio de lista vigente)")
print("    3. No corresponde a un cambio de precio de lista")
print("       (el precio base del producto se mantiene)")
print()
print("  Observaciones:")
print(f"    • {pct_line:.1f}% de las líneas tienen descuento de ítem.")
print(f"    • {pct_ticket:.1f}% de los tickets tienen descuento total.")
if comp_stats["n_match"] > comp_stats["n_diff"]:
    print(f"    • total_discount ≈ sum(item_discount) en {comp_stats['n_match']/n_tk*100:.1f}% de tickets.")
    print("      → total_discount es la suma de los descuentos de línea.")
else:
    print(f"    • total_discount ≠ sum(item_discount) en {comp_stats['n_diff']/n_tk*100:.1f}% de tickets.")
    print("      → total_discount es independiente de los descuentos de línea.")
print("    • Un cambio de precio de lista NO es una promoción.")
print("    • Validar con el cliente si la definición es correcta.")
print("=" * 60)

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Cell 29
# Monthly evolution of discount rate and total discount amount
monthly = (df.withColumn("mes", F.date_format("fecha", "yyyy-MM"))
    .groupBy("mes").agg(
        F.count(F.when(F.col("item_discount") > 0, F.lit(1))).alias("n_disc"),
        F.count(F.lit(1)).alias("n_total"),
        F.sum("item_discount").alias("total_item_disc"),
        F.sum("total_discount").alias("total_discount_sum"),
    ).withColumn("tasa_disc", F.round(F.col("n_disc") / F.col("n_total") * 100, 2))
    .orderBy("mes"))

print("\n  4b. MONTHLY EVOLUTION OF DISCOUNT RATE")
print("  " + "-" * 58)
display(monthly)

# Gráfico de evolución mensual (doble eje) — imagen pequeña, proporción 5:4, legible de lejos
monthly_pd = monthly.toPandas()
fig2, ax2 = plt.subplots(figsize=(6.0, 4.8))
ax2.plot(monthly_pd["mes"], monthly_pd["tasa_disc"], marker="o", markersize=10,
         color=PALETA["promo"], linewidth=3.5, label="% líneas con descuento")
ax2.set_title("% Discount &\ntotal_discount amount by month", fontsize=15, fontweight="bold")
ax2.set_xlabel("Month", fontsize=13)
ax2.set_ylabel("% lines with discount", fontsize=13)
ax2.tick_params(axis="both", labelsize=12)
# Solo 1 de cada 2 meses en el eje X para que sea legible en imagen pequeña
ax2.set_xticks(range(len(monthly_pd)))
ax2.set_xticklabels([m if i % 2 == 0 else "" for i, m in enumerate(monthly_pd["mes"])], rotation=45, fontsize=12)

ax2b = ax2.twinx()
ax2b.plot(monthly_pd["mes"], monthly_pd["total_discount_sum"], marker="s", markersize=9,
          color=PALETA["sin_promo"], linewidth=3.5, label="Monto total_discount ($)")
ax2b.set_ylabel("total_discount amount ($)", fontsize=13)
ax2b.tick_params(axis="y", labelsize=12)

lines1, labels1 = ax2.get_legend_handles_labels()
lines2, labels2 = ax2b.get_legend_handles_labels()
ax2.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=10)
ax2.set_xticklabels([m if i % 2 == 0 else "" for i, m in enumerate(monthly_pd["mes"])], rotation=45, fontsize=12, ha="right")
plt.tight_layout()
plt.show()
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##08. Tendencias de diagnóstico

# COMMAND ----------

# DBTITLE 1,08. Tendencias de diagnóstico
# -*- coding: utf-8 -*-
"""
08 · Tendencias de diagnóstico
──────────────────────────────
1. Líneas, tickets, tiendas y ventas por mes, con líneas/ticket.
2. Ventas por día de la semana y por hora.
3. Saltos alrededor de fechas de cambio de encabezado
   (2025-06-30 y 2026-07-04): posibles cambios de POS.
Solo agregados; nada de gráficas finales.
"""

from pyspark.sql import functions as F

df = spark.table(CACHE_TABLE)

# ──────────────────────────────────────────────────────────
# 1. Volumen mensual: líneas, tickets, tiendas, ventas
# ──────────────────────────────────────────────────────────
monthly = (df.withColumn("mes", F.date_format("fecha", "yyyy-MM"))
    .groupBy("mes").agg(
        F.count(F.lit(1)).alias("n_lineas"),
        F.countDistinct(*LLAVE_TICKET).alias("n_tickets"),
        F.countDistinct("store_id").alias("n_tiendas"),
        F.sum("total").alias("ventas_totales"),
    )
    .withColumn("lineas_por_ticket", F.round(F.col("n_lineas") / F.col("n_tickets"), 2))
    .orderBy("mes"))

print("=" * 60)
print("  08 · TENDENCIAS DE DIAGNÓSTICO")
print("=" * 60)
print("\n  1. VOLUMEN MENSUAL")
print("  " + "-" * 58)
display(monthly)

# Comparativo feb-sep 2025 vs 2026
print("\n  Comparativo feb-sep 2025 vs 2026:")
print("  " + "-" * 58)
cmp = (df.filter(F.col("fecha").between("2025-02-01", "2025-09-30")
                   | F.col("fecha").between("2026-02-01", "2026-09-30"))
    .withColumn("anho", F.date_format("fecha", "yyyy"))
    .groupBy("anho").agg(
        F.count(F.lit(1)).alias("n_lineas"),
        F.countDistinct(*LLAVE_TICKET).alias("n_tickets"),
        F.countDistinct("store_id").alias("n_tiendas"),
        F.sum("total").alias("ventas"),
    ))
cmp_pd = cmp.toPandas()
if len(cmp_pd) >= 2:
    r2025 = cmp_pd[cmp_pd["anho"] == "2025"].iloc[0]
    r2026 = cmp_pd[cmp_pd["anho"] == "2026"].iloc[0]
    for metric in ["n_lineas", "n_tickets", "n_tiendas", "ventas"]:
        v25 = float(r2025[metric])
        v26 = float(r2026[metric])
        pct = (v26 - v25) / v25 * 100 if v25 > 0 else 0
        print(f"  {metric:<14}  2025={v25:>14,.0f}  2026={v26:>14,.0f}  Δ={pct:>+6.1f}%")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 2. Ventas por día de la semana y por hora
# ──────────────────────────────────────────────────────────
print("\n  2a. VENTAS POR DÍA DE LA SEMANA")
print("  " + "-" * 58)
dow = (df.withColumn("dow", F.date_format("fecha", "E"))
    .groupBy("dow").agg(
        F.count(F.lit(1)).alias("n_lineas"),
        F.sum("total").alias("ventas"),
    )
    .withColumn("avg_ventas_dia", F.round(F.col("ventas") / F.col("n_lineas"), 2))
    .orderBy(F.when(F.col("dow") == "Mon", 1)
              .when(F.col("dow") == "Tue", 2)
              .when(F.col("dow") == "Wed", 3)
              .when(F.col("dow") == "Thu", 4)
              .when(F.col("dow") == "Fri", 5)
              .when(F.col("dow") == "Sat", 6)
              .when(F.col("dow") == "Sun", 7)))
display(dow)

# Por hora: begin_time tiene formato "10:02 AM", "1:30 PM", etc.
print("\n  2b. VENTAS POR HORA DEL DÍA")
print("  " + "-" * 58)
hourly = (df.filter(F.col("begin_time").isNotNull())
    .withColumn("hora_str", F.split(F.col("begin_time"), ":")[0])
    .withColumn("is_pm", F.col("begin_time").contains("PM"))
    .withColumn("hora_num", F.col("hora_str").cast("int"))
    .withColumn("hora", F.when(F.col("is_pm") & (F.col("hora_num") < 12), F.col("hora_num") + 12)
                         .when(~F.col("is_pm") & (F.col("hora_num") == 12), F.lit(0))
                         .otherwise(F.col("hora_num")))
    .filter((F.col("hora") >= 0) & (F.col("hora") <= 23))
    .groupBy("hora").agg(
        F.count(F.lit(1)).alias("n_lineas"),
        F.sum("total").alias("ventas"),
    )
    .orderBy("hora"))
display(hourly)
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 3. Saltos alrededor de fechas de cambio de encabezado
# ──────────────────────────────────────────────────────────
# Ventas diarias alrededor de 2025-06-30 y 2026-07-04
print("\n  3. SALTOS ALREDEDOR DE FECHAS DE CAMBIO DE ENCABEZADO")
print("  " + "-" * 58)

for fecha_corte, etiqueta in [("2025-06-30", "2025-06-30"), ("2026-07-04", "2026-07-04")]:
    window_start = F.add_months(F.lit(fecha_corte).cast("date"), -1)
    window_end = F.add_months(F.lit(fecha_corte).cast("date"), 1)
    
    daily = (df.filter(F.col("fecha").between(window_start, window_end))
        .groupBy("fecha").agg(
            F.count(F.lit(1)).alias("n_lineas"),
            F.countDistinct(*LLAVE_TICKET).alias("n_tickets"),
            F.countDistinct("store_id").alias("n_tiendas"),
            F.sum("total").alias("ventas"),
        )
        .withColumn("lineas_por_ticket", F.round(F.col("n_lineas") / F.col("n_tickets"), 2))
        .orderBy("fecha"))
    
    print(f"\n  Ventana ±1 mes alrededor de {etiqueta}:")
    display(daily)

    # Promedio 7 días antes vs 7 días después
    fecha_date = F.lit(fecha_corte).cast("date")
    antes = (df.filter(F.col("fecha").between(F.date_sub(fecha_date, 7), F.date_sub(fecha_date, 1)))
        .groupBy("fecha").agg(
            F.count(F.lit(1)).alias("n_lineas"),
            F.countDistinct(*LLAVE_TICKET).alias("n_tickets"),
            F.sum("total").alias("ventas"),
        ))
    despues = (df.filter(F.col("fecha").between(F.date_add(fecha_date, 1), F.date_add(fecha_date, 7)))
        .groupBy("fecha").agg(
            F.count(F.lit(1)).alias("n_lineas"),
            F.countDistinct(*LLAVE_TICKET).alias("n_tickets"),
            F.sum("total").alias("ventas"),
        ))
    
    a_stats = antes.agg(
        F.avg("n_lineas").alias("avg_lineas"),
        F.avg("n_tickets").alias("avg_tickets"),
        F.avg("ventas").alias("avg_ventas"),
    ).collect()[0]
    d_stats = despues.agg(
        F.avg("n_lineas").alias("avg_lineas"),
        F.avg("n_tickets").alias("avg_tickets"),
        F.avg("ventas").alias("avg_ventas"),
    ).collect()[0]
    
    print(f"\n  Promedio 7 días antes vs 7 días después de {etiqueta}:")
    print(f"  {'Métrica':<16} {'Antes':>14} {'Después':>14} {'Δ%':>8}")
    print("  " + "-" * 56)
    for metric, label in [("avg_lineas", "líneas/día"), ("avg_tickets", "tickets/día"), ("avg_ventas", "ventas/día")]:
        va = float(a_stats[metric]) if a_stats[metric] is not None else 0.0
        vd = float(d_stats[metric]) if d_stats[metric] is not None else 0.0
        pct = (vd - va) / va * 100 if va > 0 else 0
        print(f"  {label:<16} {va:>14,.0f} {vd:>14,.0f} {pct:>+7.1f}%")
    print()

print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 09. Normalización y calidad

# COMMAND ----------

# DBTITLE 1,9. Normalización y calidad de datos
# -*- coding: utf-8 -*-
"""
9 · Normalización y calidad de datos
─────────────────────────────────────
9a. Normalización de base de datos (diagnóstico)
9b. Dimensión de producto
9c. Normalización de texto y categorías
9d. Escala y asimetría (solo para decidir después)
9e. Scorecard de calidad
"""

from pyspark.sql import functions as F
from pyspark.sql import Row

df = spark.table(CACHE_TABLE)
print("=" * 60)
print("  9 · NORMALIZACIÓN Y CALIDAD DE DATOS")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 9a. Normalización de base de datos (diagnóstico)
# ──────────────────────────────────────────────────────────
# Muestra ~50K filas, agrupa por ticket, mide qué campos varían
sample = df.sample(False, 0.0006, seed=SEED).limit(50000)

cols_check = [
    "total", "tax", "total_discount", "store_id", "fecha",
    "transaction_type", "tender_type", "order_voided", "begin_time",
    "quantity", "menu_price", "item_discount", "menu_item", "pos_code",
    "item_voided", "menu_item_ext_ref", "pop", "report_group",
]

var_per_ticket = sample.groupBy(*LLAVE_TICKET).agg(
    F.count(F.lit(1)).alias("n_lines"),
    *[F.countDistinct(c).alias(f"{c}_nd") for c in cols_check],
).filter(F.col("n_lines") > 1)

var_summary = var_per_ticket.agg(
    F.count(F.lit(1)).alias("n_multi"),
    *[F.sum(F.when(F.col(f"{c}_nd") > 1, F.lit(1))).alias(f"{c}_var") for c in cols_check],
).collect()[0]

n_multi = var_summary["n_multi"]
print("\n  9a. NORMALIZACIÓN DE BASE DE DATOS")
print("  " + "-" * 58)
print(f"  Tickets multi-línea en la muestra: {n_multi:,}")
print(f"  Campo que varía dentro del ticket → de LÍNEA")
print(f"  Campo constante dentro del ticket → de TICKET\n")
print(f"  {'Campo':<22} {'Varía en':>10} {'%':>8}  Nivel")
print("  " + "-" * 58)
for c in cols_check:
    n_var = var_summary[f"{c}_var"]
    n_var = n_var if n_var is not None else 0
    pct = n_var / n_multi * 100 if n_multi > 0 else 0
    nivel = "LÍNEA" if pct > 5 else "TICKET"
    print(f"  {c:<22} {n_var:>10,} {pct:>7.1f}%  {nivel}")
print("  " + "-" * 58)
print("  → El notebook 02 debería separar tabla de tickets y de líneas.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 9b. Dimensión de producto (pos_code ↔ menu_item)
# ──────────────────────────────────────────────────────────
names_per_code = (df.groupBy("pos_code")
    .agg(F.countDistinct("menu_item").alias("n_names"))
    .filter(F.col("n_names") > 1)
    .orderBy(F.desc("n_names"))
    .limit(20))

codes_per_name = (df.groupBy("menu_item")
    .agg(F.countDistinct("pos_code").alias("n_codes"))
    .filter(F.col("n_codes") > 1)
    .orderBy(F.desc("n_codes"))
    .limit(20))

n_clean_codes = df.agg(F.countDistinct("pos_code").alias("n")).collect()[0]["n"]
n_clean_names = df.agg(F.countDistinct("menu_item").alias("n")).collect()[0]["n"]

print("\n  9b. DIMENSIÓN DE PRODUCTO")
print("  " + "-" * 58)
print(f"  pos_code distintos:     {n_clean_codes:,}")
print(f"  menu_item distintos:    {n_clean_names:,}")

n_multi_name = names_per_code.count()
n_multi_code = codes_per_name.count()
print(f"  Códigos con >1 nombre:  {n_multi_name}")
print(f"  Nombres con >1 código: {n_multi_code}")

if n_multi_name > 0:
    print("\n  Códigos con varios nombres (top 20):")
    display(names_per_code)
if n_multi_code > 0:
    print("\n  Nombres con varios códigos (top 20):")
    display(codes_per_name)
if n_multi_name == 0 and n_multi_code == 0:
    print("  → Relación pos_code ↔ menu_item es 1:1 (limpia).")
else:
    print("  → Se requiere unificar antes de analizar por producto.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 9c. Normalización de texto y categorías
# ──────────────────────────────────────────────────────────
cat_cols = ["menu_item", "pop", "report_group", "transaction_type", "tender_type", "pos_code"]

def norm_expr(c):
    return F.trim(F.lower(F.regexp_replace(F.col(c), " +", " ")))

before = df.agg(*[F.countDistinct(c).alias(c) for c in cat_cols]).collect()[0]
after = df.agg(*[F.countDistinct(norm_expr(c)).alias(c) for c in cat_cols]).collect()[0]

print("\n  9c. NORMALIZACIÓN DE TEXTO")
print("  " + "-" * 58)
print(f"  {'Columna':<22} {'Antes':>8} {'Después':>8} {'Δ':>6}")
print("  " + "-" * 58)
for c in cat_cols:
    b = before[c] if before[c] is not None else 0
    a = after[c] if after[c] is not None else 0
    delta = b - a
    flag = " ← unificar" if delta > 0 else ""
    print(f"  {c:<22} {b:>8,} {a:>8,} {delta:>5}{flag}")
print("  " + "-" * 58)
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 9d. Escala y asimetría (solo para decidir después)
# ──────────────────────────────────────────────────────────
scale = df.agg(*[expr for c in COLS_NUMERICAS for expr in [
    F.min(c).alias(f"{c}_min"),
    F.max(c).alias(f"{c}_max"),
    F.skewness(c).alias(f"{c}_skew"),
]]).collect()[0]

print("\n  9d. ESCALA Y ASIMETRÍA")
print("  " + "-" * 58)
print(f"  {'Variable':<20} {'Mín':>12} {'Máx':>12} {'Skew':>8}  Observación")
print("  " + "-" * 58)
for c in COLS_NUMERICAS:
    mn = float(scale[f"{c}_min"]) if scale[f"{c}_min"] is not None else 0.0
    mx = float(scale[f"{c}_max"]) if scale[f"{c}_max"] is not None else 0.0
    sk = float(scale[f"{c}_skew"]) if scale[f"{c}_skew"] is not None else 0.0
    obs = "asimétrica" if abs(sk) > 1 else "simétrica"
    print(f"  {c:<20} {mn:>12.2f} {mx:>12.2f} {sk:>8.2f}  {obs}")
print("  " + "-" * 58)
print("  El escalado (z-score, min-max) y log se aplican en el modelado,")
print("  ajustados solo con datos de entrenamiento.")
print("=" * 60)

# ──────────────────────────────────────────────────────────
# 9e. Scorecard de calidad
# ──────────────────────────────────────────────────────────
print("\n  9e. SCORECARD DE CALIDAD")
print("  " + "-" * 58)

all_cols = df.columns

# Completitud: nulos por columna + filas _corrupt
null_exprs = [F.count(F.when(F.col(c).isNull(), F.lit(1))).alias(c) for c in all_cols]
null_exprs.append(F.count(F.when(F.col("_corrupt").isNotNull(), F.lit(1))).alias("_corrupt_n"))
null_exprs.append(F.count(F.lit(1)).alias("n_total"))
null_stats = df.agg(*null_exprs).collect()[0]
n_total = null_stats["n_total"]
n_corrupt = null_stats["_corrupt_n"]

cols_with_nulls = [(c, null_stats[c]) for c in all_cols if null_stats[c] is not None and null_stats[c] > 0]

print("\n  COMPLETITUD")
print(f"  _corrupt (filas con error de casteo): {n_corrupt:,} ({n_corrupt/n_total*100:.3f}%)")
if cols_with_nulls:
    print(f"  Columnas con nulos:")
    for c, cnt in sorted(cols_with_nulls, key=lambda x: -x[1])[:10]:
        print(f"    {c:<25} {cnt:>12,} ({cnt/n_total*100:.2f}%)")
else:
    print("  Sin nulos significativos.")

# Unicidad: llave de línea duplicada
dup_keys = df.groupBy(*LLAVE_LINEA).agg(F.count(F.lit(1)).alias("c")).filter(F.col("c") > 1)
n_dup_keys = dup_keys.count()

print("\n  UNICIDAD")
print(f"  Llaves de línea duplicadas: {n_dup_keys:,}")
if n_dup_keys > 0:
    dup_sample = dup_keys.orderBy(F.desc("c")).limit(10)
    display(dup_sample)

# Consistencia: fecha vs fecha_archivo
n_date_mismatch = df.filter(F.col("fecha") != F.col("fecha_archivo")).count()
print("\n  CONSISTENCIA")
print(f"  fecha ≠ fecha_archivo: {n_date_mismatch:,} filas")

# Total constante por ticket (de 9a)
total_var_raw = var_summary["total_var"] if var_summary["total_var"] is not None else 0
total_var_pct = total_var_raw / n_multi * 100 if n_multi > 0 else 0
print(f"  total varía dentro del ticket: {total_var_raw}/{n_multi} ({total_var_pct:.1f}%)")

# Oportunidad: tiendas que aparecen o desaparecen
store_dates = (df.groupBy("store_id").agg(
    F.min("fecha").alias("primera"),
    F.max("fecha").alias("ultima"),
    F.countDistinct("fecha").alias("n_dias"),
).orderBy("store_id"))
print("\n  OPORTUNIDAD")
print(f"  Tiendas totales: {store_dates.count()}")
print("  Tiendas con <30 días de datos:")
short_stores = store_dates.filter(F.col("n_dias") < 30)
n_short = short_stores.count()
print(f"    {n_short} tiendas")
if n_short > 0:
    display(short_stores.limit(20))

# Precisión: total vs suma de líneas (muestra de tickets)
print("\n  PRECISIÓN")
precision = (df.groupBy(*LLAVE_TICKET).agg(
    F.max("total").alias("total"),
    F.max("tax").alias("tax"),
    F.max("total_discount").alias("total_discount"),
    F.sum(F.col("quantity") * F.col("menu_price")).alias("sum_lines"),
).withColumn("expected", F.col("sum_lines") + F.col("tax") - F.col("total_discount"))
 .withColumn("diff", F.col("total") - F.col("expected")))

prec_stats = precision.agg(
    F.count(F.when(F.col("diff") == 0, F.lit(1))).alias("n_match"),
    F.count(F.when(F.abs(F.col("diff")) < 0.01, F.lit(1))).alias("n_close"),
    F.count(F.when(F.abs(F.col("diff")) >= 0.01, F.lit(1))).alias("n_far"),
    F.count(F.lit(1)).alias("n"),
).collect()[0]

n_p = prec_stats["n"]
print(f"  total = sum(qty×price) + tax - total_discount?")
print(f"    Cuadra exactamente:       {prec_stats['n_match']:>10,} ({prec_stats['n_match']/n_p*100:.1f}%)")
print(f"    Diferencia < $0.01:       {prec_stats['n_close']:>10,} ({prec_stats['n_close']/n_p*100:.1f}%)")
print(f"    Diferencia ≥ $0.01:       {prec_stats['n_far']:>10,} ({prec_stats['n_far']/n_p*100:.1f}%)")
print("  → Si no cuadra, preguntar al cliente la fórmula del total.")

# Scorecard resumen
print("\n  " + "=" * 58)
print("  SCORECARD RESUMEN")
print("  " + "-" * 58)
checks = [
    ("Completitud", "¿Faltan datos?", "WARN" if n_corrupt > 0 or len(cols_with_nulls) > 0 else "PASS"),
    ("Validez", "¿Rango válido?", "WARN" if n_corrupt > 0 else "PASS"),
    ("Unicidad", "¿Duplicados?", "FAIL" if n_dup_keys > 0 else "PASS"),
    ("Consistencia", "¿Coherentes?", "WARN" if n_date_mismatch > 0 or total_var_pct > 1 else "PASS"),
    ("Oportunidad", "¿Cubre periodo?", "WARN" if n_short > 0 else "PASS"),
    ("Estabilidad", "¿Cambió en tiempo?", "WARN"),
    ("Precisión", "¿Refleja realidad?", "WARN" if prec_stats["n_far"] / n_p > 0.05 else "PASS"),
]
print(f"  {'Dimensión':<18} {'Pregunta':<28} {'Estado':>8}")
print("  " + "-" * 58)
for dim, q, estado in checks:
    print(f"  {dim:<18} {q:<28} {estado:>8}")
print("  " + "-" * 58)
print("=" * 60)