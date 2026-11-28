
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct

# 1. Crear sesion de Spark
spark = SparkSession.builder \
    .appName("Reporte_Calidad_Homicidios") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

# 2. Definir rutas
RUTA_RAW = "hdfs://namenode:9000/bigdata/raw/homicidios/fecha_ingesta=2026-11-27"
RUTA_CURADA = "hdfs://namenode:9000/bigdata/curada/homicidios"

# 3. Leer los datos
raw = spark.read.json(RUTA_RAW)
curada = spark.read.parquet(RUTA_CURADA)

# 4. Calcular cantidades
total_original = raw.count()

identificadores_unicos = raw.agg(
    countDistinct("id_registro")
).first()[0]

duplicados = total_original - identificadores_unicos

total_curado = curada.count()

descartados = total_original - total_curado

descartados_por_validacion = identificadores_unicos - total_curado

# 5. Mostrar reporte
print("\n========== REPORTE DE CALIDAD ==========")
print("Registros originales:", total_original)
print("Identificadores unicos:", identificadores_unicos)
print("Duplicados:", duplicados)
print("Registros curados:", total_curado)
print("Descartados por validaciones:", descartados_por_validacion)
print("Total descartados:", descartados)

print("\n========== RESULTADO ==========")
print("Registros almacenados en Parquet:", total_curado)

spark.stop()
