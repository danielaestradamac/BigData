
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import max as spark_max

# Crear sesion de Spark
spark = SparkSession.builder \
    .appName("Crear_Watermark_Homicidios") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

# Leer los datos curados
df = spark.read.parquet(
    "hdfs://namenode:9000/bigdata/curada/homicidios"
)

# Obtener la ultima fecha de los hechos cargados
ultima_fecha = df.select(
    spark_max("fecha_hecho").alias("ultima_fecha")
).first()["ultima_fecha"]

if ultima_fecha is None:
    spark.stop()
    raise RuntimeError("No hay fechas para crear la marca de agua.")

# Guardar la marca de agua
marca_agua = {
    "dataset": "m8fd-ahd9",
    "ultima_fecha_cargada": str(ultima_fecha)
}

ruta = "/opt/project/evidencias/watermark.json"
os.makedirs(os.path.dirname(ruta), exist_ok=True)

with open(ruta, "w", encoding="utf-8") as archivo:
    json.dump(marca_agua, archivo, indent=4, ensure_ascii=False)

print("MARCA DE AGUA CREADA")
print(json.dumps(marca_agua, indent=4, ensure_ascii=False))

spark.stop()
