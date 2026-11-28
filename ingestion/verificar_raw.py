
import json
from pathlib import Path

ruta = Path("data/raw/fecha_ingesta=2026-11-26/homicidios_completo.jsonl")

identificadores = set()
duplicados = 0
total = 0

with open(ruta, "r", encoding="utf-8") as archivo:
    for linea in archivo:
        registro = json.loads(linea)
        total += 1

        id_registro = registro["id_registro"]

        if id_registro in identificadores:
            duplicados += 1
        else:
            identificadores.add(id_registro)

print("Total de registros:", total)
print("Identificadores únicos:", len(identificadores))
print("Registros duplicados:", duplicados)
