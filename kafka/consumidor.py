
import json
from kafka import KafkaConsumer

# 1. Configuracion de Kafka
SERVIDOR_KAFKA = "localhost:9092"
TOPICO = "datos-homicidios-completo"
GRUPO = "grupo-homicidios-completo"

# 2. Cantidad esperada de mensajes
TOTAL_ESPERADO = 346287

# 3. Crear el consumidor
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
    max_poll_records=1000
)

# 4. Inicializar contadores
total_recibidos = 0
identificadores = set()
duplicados = 0
errores_clave = 0
mensajes_por_particion = {}

intentos_sin_mensajes = 0

print("Consumidor conectado.")
print("Topico:", TOPICO)
print("Grupo:", GRUPO)
print("Esperando mensajes...")

try:
    # 5. Leer mensajes de Kafka
    while total_recibidos < TOTAL_ESPERADO:

        registros = consumidor.poll(
            timeout_ms=1000,
            max_records=1000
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
                clave = mensaje.key

                id_registro = registro["id_registro"]

                # Comprobar que la clave coincide con el ID
                if clave != id_registro:
                    errores_clave += 1

                # Detectar identificadores duplicados
                if id_registro in identificadores:
                    duplicados += 1
                else:
                    identificadores.add(id_registro)

                # Contar mensajes por particion
                numero_particion = mensaje.partition

                mensajes_por_particion[numero_particion] = (
                    mensajes_por_particion.get(numero_particion, 0) + 1
                )

                total_recibidos += 1

        if total_recibidos % 10000 == 0:
            print(f"Mensajes recibidos: {total_recibidos}")

    # 6. Confirmar los offsets si se recibieron todos
    if total_recibidos == TOTAL_ESPERADO:
        consumidor.commit()
        print("\nLectura completada.")
    else:
        print("\nLa lectura no alcanzo el total esperado.")

finally:
    # 7. Cerrar el consumidor
    consumidor.close()

# 8. Mostrar resultados
print("\nRESULTADOS DEL CONSUMIDOR")
print("Total esperado:", TOTAL_ESPERADO)
print("Total recibido:", total_recibidos)
print("Identificadores unicos:", len(identificadores))
print("Duplicados:", duplicados)
print("Errores en las claves:", errores_clave)

print("\nMensajes por particion:")

for particion, cantidad in sorted(mensajes_por_particion.items()):
    print(f"Particion {particion}: {cantidad}")

print("\nConsumidor cerrado.")
