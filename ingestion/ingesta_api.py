
import requests
import json

from datetime import datetime
from pathlib import Path
from time import sleep

# 1. Configuracion de la fuente
URL_API = "https://www.datos.gov.co/resource/m8fd-ahd9.json"
DATASET = "m8fd-ahd9"
FUENTE = "Ministerio de Defensa Nacional"

# 2. Configuracion de la descarga
TAMANO_BLOQUE = 1000
MAX_REINTENTOS = 3

# 3. Rutas
RUTA_WATERMARK = Path("evidencias") / "watermark.json"

# 4. Leer la marca de agua
if not RUTA_WATERMARK.exists():
    raise FileNotFoundError("No existe el archivo de marca de agua.")

with open(RUTA_WATERMARK, "r", encoding="utf-8") as archivo:
    marca_agua = json.load(archivo)

ultima_fecha = marca_agua["ultima_fecha_cargada"]

print("Ultima fecha cargada:", ultima_fecha)

# 5. Configurar fecha de ingesta
fecha_ingesta = datetime.now().strftime("%Y-%m-%d")

carpeta_raw = Path("data") / "raw" / f"fecha_ingesta={fecha_ingesta}"
carpeta_raw.mkdir(parents=True, exist_ok=True)

archivo_salida = carpeta_raw / "homicidios_incrementales.jsonl"

# 6. Crear sesion HTTP
sesion = requests.Session()

# 7. Descargar solamente registros nuevos
total_recibidos = 0
offset = 0
detalle_peticiones = []
fechas_recibidas = []

with open(archivo_salida, "w", encoding="utf-8") as archivo:

    while True:

        parametros = {
            "$select": ":id,fecha_hecho,cod_depto,departamento,cod_muni,municipio,zona,sexo,arma_medio,_modalidad_presunta,spoa_caracterizacion,cantidad",
            "$where": f"fecha_hecho > '{ultima_fecha}T00:00:00.000'",
            "$limit": TAMANO_BLOQUE,
            "$offset": offset,
            "$order": "fecha_hecho ASC, :id ASC"
        }

        registros = None
        codigo_http = None

        for intento in range(1, MAX_REINTENTOS + 1):

            try:
                respuesta = sesion.get(
                    URL_API,
                    params=parametros,
                    timeout=60
                )

                codigo_http = respuesta.status_code
                respuesta.raise_for_status()

                registros = respuesta.json()
                break

            except requests.RequestException as error:

                print(f"Error en intento {intento}: {error}")

                if intento < MAX_REINTENTOS:
                    sleep(2 * intento)

        if registros is None:
            raise RuntimeError("No fue posible descargar el bloque.")

        if not registros:
            break

        # 8. Crear el sobre JSON de cada registro
        for registro in registros:

            sobre = {
                "fuente": FUENTE,
                "dataset": DATASET,
                "id_registro": registro[":id"],
                "fecha_ingesta": fecha_ingesta,
                "payload": registro
            }

            archivo.write(
                json.dumps(sobre, ensure_ascii=False) + "\n"
            )

            if registro.get("fecha_hecho"):
                fechas_recibidas.append(
                    registro["fecha_hecho"][:10]
                )

        # 9. Registrar la peticion
        recibidos = len(registros)

        detalle_peticiones.append({
            "offset": offset,
            "limite": TAMANO_BLOQUE,
            "registros_recibidos": recibidos,
            "codigo_http": codigo_http
        })

        total_recibidos += recibidos
        offset += recibidos

        print("Registros nuevos descargados:", total_recibidos)

# 10. Actualizar marca de agua si llegaron registros
if fechas_recibidas:

    nueva_fecha = max(fechas_recibidas)

    marca_agua["ultima_fecha_cargada"] = max(
        ultima_fecha,
        nueva_fecha
    )

    with open(RUTA_WATERMARK, "w", encoding="utf-8") as archivo:
        json.dump(
            marca_agua,
            archivo,
            ensure_ascii=False,
            indent=4
        )

    print("Nueva marca de agua:", marca_agua["ultima_fecha_cargada"])

else:
    print("No se encontraron registros nuevos.")
    print("La marca de agua permanece igual.")

# 11. Crear manifiesto
manifiesto = {
    "fuente": FUENTE,
    "dataset": DATASET,
    "url": URL_API,
    "tipo_carga": "incremental",
    "fecha_desde": ultima_fecha,
    "tamano_bloque": TAMANO_BLOQUE,
    "detalle_peticiones": detalle_peticiones,
    "total_registros": total_recibidos,
    "fecha_ingesta": fecha_ingesta,
    "archivo": str(archivo_salida)
}

archivo_manifiesto = carpeta_raw / "manifiesto_incremental.json"

with open(archivo_manifiesto, "w", encoding="utf-8") as archivo:
    json.dump(
        manifiesto,
        archivo,
        ensure_ascii=False,
        indent=4
    )

print("\nINGESTA INCREMENTAL FINALIZADA")
print("Total de registros nuevos:", total_recibidos)
print("Total de peticiones:", len(detalle_peticiones))
print("Archivo JSONL:", archivo_salida)
print("Manifiesto:", archivo_manifiesto)
print("Marca de agua:", RUTA_WATERMARK)
