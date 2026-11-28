
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

# 1. Crear la sesion de Spark
spark = SparkSession.builder \
    .appName("Comparacion_MapReduce_Spark") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

# 2. Ruta de los datos originales en HDFS
ruta = (
    "hdfs://namenode:9000/bigdata/raw/"
    "homicidios/fecha_ingesta=2026-11-27"
)

# 3. Leer los archivos JSONL
datos = spark.read.json(ruta)

# 4. Extraer departamento y cantidad
datos_limpios = datos.select(
    col("payload.departamento").alias("departamento"),
    col("payload.cantidad").cast("integer").alias("cantidad")
).filter(
    col("departamento").isNotNull() &
    col("cantidad").isNotNull()
)

# 5. Sumar la cantidad por departamento
resultado = datos_limpios.groupBy("departamento").agg(
    spark_sum("cantidad").alias("total_homicidios")
).orderBy("departamento")

# 6. Mostrar resultados
print("\nRESULTADOS DE PYSPARK")
resultado.show(50, truncate=False)

# 7. Mostrar totales generales
print("Total de registros procesados:", datos_limpios.count())

print(
    "Suma total de cantidades:",
    datos_limpios.agg(
        spark_sum("cantidad")
    ).first()[0]
)

# 8. Cerrar Spark
spark.stop()
