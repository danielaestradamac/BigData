
import json
import subprocess
from pathlib import Path
from datetime import datetime
from kafka import KafkaConsumer

# 1. Configuracion de Kafka
SERVIDOR_KAFKA = "localhost:9092"
TOPICO = "datos-homicidios-completo"
GRUPO = "grupo-homicidios-hdfs"

TOTAL_ESPERADO = 346287
TAMANO_LOTE = 1000

# 2. Rutas de almacenamiento
PROYECTO = Path(__file__).resolve().parent.parent

FECHA_INGESTA = datetime.now().strftime("%Y-%m-%d")

CARPETA_LOCAL = (
    PROYECTO / "data" / "raw" / "kafka_batches"
    / f"fecha_ingesta={FECHA_INGESTA}"
)

RUTA_HDFS = (
    f"/bigdata/raw/homicidios/"
    f"fecha_ingesta={FECHA_INGESTA}"
)

CARPETA_LOCAL.mkdir(parents=True, exist_ok=True)

# 3. Crear consumidor
consumidor = KafkaConsumer(
    TOPICO,
    bootstrap_servers=SERVIDOR_KAFKA,
    group_id=GRUPO,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda clave: clave.decode("utf-8"),
    value_deserializer=lambda valor: json.loads(
        valor.decode("utf-8")
    ),
    max_poll_records=TAMANO_LOTE
)

# 4. Funcion para guardar un lote en HDFS
def guardar_lote_en_hdfs(registros, numero_lote):

    nombre_archivo = f"lote_{numero_lote:05d}.jsonl"
    archivo_local = CARPETA_LOCAL / nombre_archivo

    # Guardar los mensajes en formato JSONL
    with open(archivo_local, "w", encoding="utf-8") as archivo:
        for registro in registros:
            archivo.write(
                json.dumps(registro, ensure_ascii=False) + "\n"
            )

    # Crear la carpeta en HDFS
    subprocess.run(
        [
            "docker", "exec", "bigdata-namenode",
            "hdfs", "dfs", "-mkdir", "-p", RUTA_HDFS
        ],
        check=True
    )

    # Copiar el archivo al contenedor NameNode
    subprocess.run(
        [
            "docker", "cp",
            str(archivo_local),
            f"bigdata-namenode:/tmp/{nombre_archivo}"
        ],
        check=True
    )

    # Subir el archivo a HDFS
    subprocess.run(
        [
            "docker", "exec", "bigdata-namenode",
            "hdfs", "dfs", "-put", "-f",
            f"/tmp/{nombre_archivo}",
            f"{RUTA_HDFS}/{nombre_archivo}"
        ],
        check=True
    )

    print(f"Lote {numero_lote} guardado en HDFS.")


# 5. Inicializar contadores
lote = []
numero_lote = 1
total_recibidos = 0
identificadores = set()
duplicados = 0
intentos_sin_mensajes = 0

print("Consumidor conectado.")
print("Topico:", TOPICO)
print("Grupo:", GRUPO)
print("Iniciando transferencia a HDFS...")

try:

    # 6. Leer mensajes de Kafka
    while total_recibidos < TOTAL_ESPERADO:

        registros = consumidor.poll(
            timeout_ms=1000,
            max_records=TAMANO_LOTE
        )

        if not registros:
            intentos_sin_mensajes += 1

            if intentos_sin_mensajes >= 30:
                print("Tiempo de espera agotado.")
                break

            continue

        intentos_sin_mensajes = 0

        for particion, mensajes in registros.items():

            for mensaje in mensajes:

                registro = mensaje.value
                id_registro = registro["id_registro"]

                if id_registro in identificadores:
                    duplicados += 1
                else:
                    identificadores.add(id_registro)

                lote.append(registro)
                total_recibidos += 1

                # Guardar cuando se complete un lote
                if len(lote) >= TAMANO_LOTE:

                    guardar_lote_en_hdfs(lote, numero_lote)

                    # Confirmar offsets despues de guardar
                    consumidor.commit()

                    lote = []
                    numero_lote += 1

        if total_recibidos % 10000 == 0:
            print("Mensajes recibidos:", total_recibidos)

    # 7. Guardar los mensajes restantes
    if lote:

        guardar_lote_en_hdfs(lote, numero_lote)
        consumidor.commit()

    print("\nTransferencia finalizada.")

finally:
    consumidor.close()

# 8. Mostrar resultados
print("\nRESULTADOS")
print("Total esperado:", TOTAL_ESPERADO)
print("Total recibido:", total_recibidos)
print("Identificadores unicos:", len(identificadores))
print("Duplicados:", duplicados)
print("Lotes generados:", numero_lote if total_recibidos else 0)
print("Carpeta HDFS:", RUTA_HDFS)
