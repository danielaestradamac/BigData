import requests

url = "https://www.datos.gov.co/resource/m8fd-ahd9.json"

consultas = [
    {
        "$select": "count(*) as total"
    },
    {
        "$select": "count(distinct :id) as ids_unicos"
    },
    {
        "$select": "min(fecha_hecho) as fecha_minima, max(fecha_hecho) as fecha_maxima"
    }
]

for consulta in consultas:
    respuesta = requests.get(url, params=consulta, timeout=30)

    print("\nConsulta:", consulta)
    print("Código HTTP:", respuesta.status_code)

    respuesta.raise_for_status()

    print("Resultado:", respuesta.json())
    