
#!/usr/bin/env python3

import sys
import json

for linea in sys.stdin:

    try:
        registro = json.loads(linea)
        datos = registro["payload"]

        departamento = datos.get("departamento")
        cantidad = datos.get("cantidad")

        if departamento is None or cantidad is None:
            continue

        cantidad = int(cantidad)

        print("{}\t{}".format(departamento, cantidad))

    except (ValueError, KeyError, TypeError):
        continue
