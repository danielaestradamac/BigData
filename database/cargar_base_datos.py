
from pathlib import Path
import sqlite3
import pandas as pd

# 1. Definir las rutas
BASE_PROYECTO = Path(__file__).resolve().parent.parent
RUTA_PARQUET = BASE_PROYECTO / "data" / "curada"
RUTA_BD = BASE_PROYECTO / "database" / "homicidios.db"

# 2. Leer los datos Parquet
print("Leyendo archivos Parquet...")

df = pd.read_parquet(RUTA_PARQUET, engine="pyarrow")

print("Registros leidos:", len(df))

# 3. Preparar los datos
df["fecha_hecho"] = pd.to_datetime(
    df["fecha_hecho"],
    errors="coerce"
)

df["cantidad"] = pd.to_numeric(
    df["cantidad"],
    errors="coerce"
)

df["anio_hecho"] = pd.to_numeric(
    df["anio_hecho"],
    errors="coerce"
).astype("Int64")

df["departamento"] = df["departamento"].astype("string").str.strip()
df["municipio"] = df["municipio"].astype("string").str.strip()
df["sexo"] = df["sexo"].astype("string").str.strip()
df["zona"] = df["zona"].astype("string").str.strip()

# 4. Eliminar duplicados por identificador
df = df.drop_duplicates(
    subset=["id_registro"],
    keep="first"
)

# 5. Crear la conexion SQLite
conexion = sqlite3.connect(RUTA_BD)

try:
    # 6. Guardar la tabla principal
    df.to_sql(
        "homicidios",
        conexion,
        if_exists="replace",
        index=False
    )

    # 7. Crear indice para consultas
    conexion.execute("""
        CREATE INDEX idx_homicidios_departamento
        ON homicidios(departamento)
    """)

    conexion.execute("""
        CREATE INDEX idx_homicidios_anio
        ON homicidios(anio_hecho)
    """)

    # 8. Crear resumen por departamento
    conexion.execute("""
        CREATE TABLE resumen_departamento AS
        SELECT
            departamento,
            SUM(cantidad) AS total_homicidios,
            COUNT(*) AS total_registros
        FROM homicidios
        GROUP BY departamento
        ORDER BY total_homicidios DESC
    """)

    # 9. Crear resumen por año
    conexion.execute("""
        CREATE TABLE resumen_anual AS
        SELECT
            anio_hecho,
            SUM(cantidad) AS total_homicidios,
            COUNT(*) AS total_registros
        FROM homicidios
        GROUP BY anio_hecho
        ORDER BY anio_hecho
    """)

    conexion.commit()

    # 10. Consultar indicadores
    indicadores = pd.read_sql_query("""
        SELECT
            SUM(cantidad) AS total_homicidios,
            COUNT(*) AS total_registros,
            COUNT(DISTINCT departamento) AS departamentos,
            COUNT(DISTINCT anio_hecho) AS anios
        FROM homicidios
    """, conexion)

    print("\n========== INDICADORES ==========")
    print(indicadores.to_string(index=False))

    print("\n========== TOP 10 DEPARTAMENTOS ==========")

    top_departamentos = pd.read_sql_query("""
        SELECT *
        FROM resumen_departamento
        LIMIT 10
    """, conexion)

    print(top_departamentos.to_string(index=False))

    print("\n========== RESULTADO ==========")
    print("Registros almacenados:", len(df))
    print("Base de datos:", RUTA_BD)
    print("Tablas creadas:")
    print("- homicidios")
    print("- resumen_departamento")
    print("- resumen_anual")

finally:
    conexion.close()
