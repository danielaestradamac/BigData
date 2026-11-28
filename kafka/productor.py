
import json
from pathlib import Path
from kafka import KafkaProducer

# 1. Configuracion de Kafka
SERVIDOR_KAFKA = "localhost:9092"
TOPICO = "datos-homicidios-completo"

# 2. Ruta del archivo JSONL
ARCHIVO_JSONL = Path(
    "data/raw/fecha_ingesta=2026-11-26/homicidios_completo.jsonl"
)

# 3. Crear el productor
productor = KafkaProducer(
    bootstrap_servers=SERVIDOR_KAFKA,
    key_serializer=lambda clave: clave.encode("utf-8"),
    value_serializer=lambda valor: json.dumps(
        valor, ensure_ascii=False
    ).encode("utf-8"),
    acks="all",
    retries=3
)

# 4. Contador de mensajes
total_enviados = 0

try:
    # 5. Leer el archivo JSONL
    with open(ARCHIVO_JSONL, "r", encoding="utf-8") as archivo:

        for linea in archivo:
            registro = json.loads(linea)

            clave = registro["id_registro"]

            productor.send(
                TOPICO,
                key=clave,
                value=registro
            )

            total_enviados += 1

            if total_enviados % 1000 == 0:
                productor.flush()
                print(f"Mensajes enviados: {total_enviados}")

    # 6. Esperar el envio de todos los mensajes
    productor.flush()

    print("\nEnvio finalizado.")
    print("Total de mensajes enviados:", total_enviados)

finally:
    productor.close()
