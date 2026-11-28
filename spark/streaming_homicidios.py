
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# 1. Crear sesion de Spark
spark = SparkSession.builder \
    .appName("Streaming_Homicidios") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Definir la estructura del mensaje JSON
esquema = StructType([
    StructField("fuente", StringType(), True),
    StructField("dataset", StringType(), True),
    StructField("id_registro", StringType(), True),
    StructField("fecha_ingesta", StringType(), True),
    StructField(
        "payload",
        StructType([
            StructField("departamento", StringType(), True)
        ]),
        True
    )
])

# 3. Leer mensajes desde Kafka
kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "datos-homicidios-completo") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "50000") \
    .option("failOnDataLoss", "false") \
    .load()

# 4. Convertir el contenido JSON y conservar
# la marca de tiempo de llegada de Kafka
datos = kafka.select(
    from_json(
        col("value").cast("string"),
        esquema
    ).alias("registro"),
    col("timestamp").alias("tiempo_kafka")
).select(
    "registro.*",
    "tiempo_kafka"
)

# 5. Preparar los datos para el procesamiento
eventos = datos.select(
    col("id_registro"),
    col("payload.departamento").alias("departamento"),
    col("tiempo_kafka").alias("fecha_evento")
).filter(
    col("id_registro").isNotNull() &
    col("departamento").isNotNull() &
    col("fecha_evento").isNotNull()
)

# 6. Aplicar watermark y agrupar por ventanas
resultado = eventos \
    .withWatermark("fecha_evento", "10 minutes") \
    .groupBy(
        window(col("fecha_evento"), "1 minute"),
        col("departamento")
    ) \
    .agg(
        count("id_registro").alias("total_registros")
    )

# 7. Definir checkpoint persistente
CHECKPOINT = "/opt/project/spark/checkpoint_streaming"

os.makedirs(CHECKPOINT, exist_ok=True)

# 8. Iniciar el streaming
consulta = resultado.writeStream \
    .format("console") \
    .outputMode("update") \
    .option("truncate", "false") \
    .option("checkpointLocation", CHECKPOINT) \
    .trigger(processingTime="10 seconds") \
    .start()

print("\nSTREAMING DE HOMICIDIOS INICIADO")
print("Topico: datos-homicidios-completo")
print("Ventana: 1 minuto")
print("Watermark: 10 minutos")
print("Maximo por micro-lote: 50000 mensajes")
print("Checkpoint:", CHECKPOINT)

consulta.awaitTermination()
