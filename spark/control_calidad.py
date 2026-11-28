
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Crear sesion de Spark
spark = SparkSession.builder \
    .appName("Control_Calidad_Homicidios") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

# 2. Rutas
RUTA_RAW = "hdfs://namenode:9000/bigdata/raw/homicidios/fecha_ingesta=2026-11-27"
RUTA_CURADA = "hdfs://namenode:9000/bigdata/curada/homicidios"
RUTA_REPORTE = "/opt/project/evidencias/reporte_calidad_fase6.json"

# 3. Leer datos
raw = spark.read.json(RUTA_RAW)
curada = spark.read.parquet(RUTA_CURADA)

total_raw = raw.count()
total_curado = curada.count()

# 4. Calcular problemas de calidad
ids_nulos = raw.filter(
    col("id_registro").isNull() |
    (col("id_registro") == "")
).count()

duplicados = raw.groupBy("id_registro").count().filter(
    col("id_registro").isNotNull() &
    (col("count") > 1)
).count()

cantidades_invalidas = raw.filter(
    col("payload.cantidad").cast("integer").isNull() |
    (col("payload.cantidad").cast("integer") <= 0)
).count()

fechas_invalidas = raw.filter(
    col("payload.fecha_hecho").isNull()
).count()

departamentos_nulos = raw.filter(
    col("payload.departamento").isNull() |
    (col("payload.departamento") == "")
).count()

# 5. Definir validaciones automaticas
validaciones = {
    "hay_registros": total_raw > 0,
    "sin_ids_nulos": ids_nulos == 0,
    "sin_duplicados": duplicados == 0,
    "cantidades_positivas": cantidades_invalidas == 0,
    "sin_fechas_nulas": fechas_invalidas == 0,
    "sin_departamentos_nulos": departamentos_nulos == 0
}

# 6. Calcular descartados
descartados = total_raw - total_curado

# 7. Construir reporte
reporte = {
    "registros_originales": total_raw,
    "registros_curados": total_curado,
    "registros_descartados": descartados,
    "ids_nulos": ids_nulos,
    "duplicados": duplicados,
    "cantidades_invalidas": cantidades_invalidas,
    "fechas_invalidas": fechas_invalidas,
    "departamentos_nulos": departamentos_nulos,
    "validaciones": validaciones,
    "resultado": "APROBADO" if all(validaciones.values()) else "FALLIDO"
}

# 8. Mostrar reporte
print("\n========== CONTROL DE CALIDAD ==========")

for nombre, resultado in validaciones.items():
    print(nombre, ":", "OK" if resultado else "FALLO")

print("\nRegistros originales:", total_raw)
print("Registros curados:", total_curado)
print("Registros descartados:", descartados)

# 9. Guardar reporte JSON
os.makedirs("/opt/project/evidencias", exist_ok=True)

with open(RUTA_REPORTE, "w", encoding="utf-8") as archivo:
    json.dump(reporte, archivo, indent=4, ensure_ascii=False)

print("\nReporte guardado:", RUTA_REPORTE)
print("Resultado:", reporte["resultado"])

# 10. Detener si falla una validacion
if not all(validaciones.values()):
    spark.stop()
    raise RuntimeError("Proceso detenido: fallo una validacion critica.")

print("\nTodas las validaciones fueron superadas.")

spark.stop()
