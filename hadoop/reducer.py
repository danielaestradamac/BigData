
#!/usr/bin/env python3

import sys

departamento_actual = None
total_actual = 0

for linea in sys.stdin:

    linea = linea.strip()

    if not linea:
        continue

    try:
        departamento, cantidad = linea.split("\t")
        cantidad = int(cantidad)

        if departamento_actual is not None and departamento != departamento_actual:
            print("{}\t{}".format(departamento_actual, total_actual))
            total_actual = 0

        departamento_actual = departamento
        total_actual += cantidad

    except ValueError:
        continue

if departamento_actual is not None:
    print("{}\t{}".format(departamento_actual, total_actual))
