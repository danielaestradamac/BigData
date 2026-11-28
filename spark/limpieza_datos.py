
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, to_date, substring, year
)

# 1. Crear sesion de Spark
spark = SparkSession.builder \
    .appName("Limpieza_Datos_Homicidios") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

# 2. Definir rutas de HDFS
RUTA_RAW = (
    "hdfs://namenode:9000/bigdata/raw/"
    "homicidios/fecha_ingesta=2026-11-27"
)

RUTA_CURADA = (
    "hdfs://namenode:9000/bigdata/curada/homicidios"
)

# 3. Leer los datos originales
datos = spark.read.json(RUTA_RAW)

total_original = datos.count()

print("\nREGISTROS ORIGINALES:", total_original)

# 4. Extraer los campos necesarios
datos = datos.select(
    col("id_registro"),
    col("fecha_ingesta"),
    col("payload.fecha_hecho").alias("fecha_hecho"),
    col("payload.cod_depto").alias("cod_depto"),
    col("payload.departamento").alias("departamento"),
    col("payload.cod_muni").alias("cod_muni"),
    col("payload.municipio").alias("municipio"),
    col("payload.zona").alias("zona"),
    col("payload.sexo").alias("sexo"),
    col("payload.arma_medio").alias("arma_medio"),
    col("payload._modalidad_presunta").alias("modalidad_presunta"),
    col("payload.spoa_caracterizacion").alias("spoa_caracterizacion"),
    col("payload.cantidad").alias("cantidad")
)

# 5. Eliminar duplicados por identificador
datos_sin_duplicados = datos.dropDuplicates(["id_registro"])

total_sin_duplicados = datos_sin_duplicados.count()

duplicados = total_original - total_sin_duplicados

# 6. Corregir formatos y tipos de datos
datos_limpios = datos_sin_duplicados \
    .withColumn("departamento", trim(col("departamento"))) \
    .withColumn("municipio", trim(col("municipio"))) \
    .withColumn(
        "fecha_hecho",
        to_date(substring(col("fecha_hecho"), 1, 10), "yyyy-MM-dd")
    ) \
    .withColumn("cantidad", col("cantidad").cast("integer"))

# 7. Validar campos importantes
datos_validos = datos_limpios.filter(
    col("id_registro").isNotNull() &
    (trim(col("id_registro")) != "") &
    col("fecha_hecho").isNotNull() &
    col("departamento").isNotNull() &
    (col("departamento") != "") &
    (col("cantidad") > 0)
)

total_validos = datos_validos.count()

descartados = total_sin_duplicados - total_validos

# 8. Crear columna de particion por año
datos_curados = datos_validos.withColumn(
    "anio_hecho",
    year(col("fecha_hecho"))
)

# 9. Mostrar resultados de calidad
print("\nREPORTE DE LIMPIEZA")
print("Registros originales:", total_original)
print("Registros sin duplicados:", total_sin_duplicados)
print("Duplicados eliminados:", duplicados)
print("Registros validos:", total_validos)
print("Registros descartados:", descartados)

# 10. Guardar datos en formato Parquet
datos_curados.write \
    .mode("overwrite") \
    .partitionBy("anio_hecho") \
    .parquet(RUTA_CURADA)

print("\nDATOS GUARDADOS CORRECTAMENTE")
print("Ruta:", RUTA_CURADA)

# 11. Cerrar Spark
spark.stop()
