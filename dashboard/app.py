
import sqlite3
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# 1. Configuracion de la pagina
st.set_page_config(
    page_title="Homicidios en Colombia",
    page_icon="📊",
    layout="wide"
)

# 2. Conexion con SQLite
BASE_PROYECTO = Path(__file__).resolve().parent.parent
RUTA_BD = BASE_PROYECTO / "database" / "homicidios.db"

@st.cache_data
def cargar_datos():
    conexion = sqlite3.connect(RUTA_BD)

    try:
        homicidios = pd.read_sql_query(
            "SELECT * FROM homicidios",
            conexion
        )

        departamentos = pd.read_sql_query(
            """
            SELECT departamento, total_homicidios
            FROM resumen_departamento
            ORDER BY total_homicidios DESC
            """,
            conexion
        )

        anual = pd.read_sql_query(
            """
            SELECT anio_hecho, total_homicidios
            FROM resumen_anual
            ORDER BY anio_hecho
            """,
            conexion
        )

        return homicidios, departamentos, anual

    finally:
        conexion.close()


# 3. Cargar informacion
if not RUTA_BD.exists():
    st.error("No se encontro la base de datos SQLite.")
    st.stop()

df, departamentos, anual = cargar_datos()

# 4. Calcular indicadores
total_homicidios = int(df["cantidad"].sum())
total_registros = len(df)
total_departamentos = df["departamento"].nunique()

fecha_corte = pd.to_datetime(
    df["fecha_hecho"],
    errors="coerce"
).max()

fecha_texto = fecha_corte.strftime("%d/%m/%Y")

# 5. Titulo y descripcion
st.title("Homicidios en Colombia")
st.subheader(
    "¿Como se distribuyen y evolucionan los homicidios "
    "por departamento, año y zona?"
)

st.caption(
    f"Fuente: Ministerio de Defensa Nacional | "
    f"Datos Abiertos Colombia | Fecha de corte: {fecha_texto}"
)

st.divider()

# 6. Indicadores principales
st.subheader("Indicadores generales")

col1, col2, col3 = st.columns(3)

col1.metric(
    "Total de homicidios",
    f"{total_homicidios:,}".replace(",", ".")
)

col2.metric(
    "Registros analizados",
    f"{total_registros:,}".replace(",", ".")
)

col3.metric(
    "Departamentos y territorios",
    total_departamentos
)

st.divider()

# 7. Filtros
st.sidebar.header("Filtros")

anios_disponibles = sorted(
    df["anio_hecho"].dropna().astype(int).unique()
)

anio_seleccionado = st.sidebar.selectbox(
    "Seleccionar año",
    ["Todos"] + anios_disponibles
)

datos_filtrados = df.copy()

if anio_seleccionado != "Todos":
    datos_filtrados = datos_filtrados[
        datos_filtrados["anio_hecho"] == anio_seleccionado
    ]

# 8. Grafico de homicidios por departamento
st.subheader("1. Departamentos con mayor numero de homicidios")

top_departamentos = (
    datos_filtrados.groupby("departamento", as_index=False)
    ["cantidad"].sum()
    .sort_values("cantidad", ascending=False)
    .head(10)
    .sort_values("cantidad", ascending=True)
)

fig_departamentos = px.bar(
    top_departamentos,
    x="cantidad",
    y="departamento",
    orientation="h",
    text="cantidad",
    labels={
        "cantidad": "Total de homicidios",
        "departamento": "Departamento"
    },
    title="Top 10 departamentos"
)

fig_departamentos.update_layout(
    yaxis_title="",
    xaxis_title="Total de homicidios"
)

st.plotly_chart(
    fig_departamentos,
    use_container_width=True
)

# 9. Grafico de evolucion anual
st.subheader("2. Evolucion de los homicidios por año")

if anio_seleccionado == "Todos":
    datos_anuales = anual.copy()
else:
    datos_anuales = anual[
        anual["anio_hecho"] == anio_seleccionado
    ].copy()

fig_anual = px.line(
    datos_anuales,
    x="anio_hecho",
    y="total_homicidios",
    markers=True,
    labels={
        "anio_hecho": "Año",
        "total_homicidios": "Total de homicidios"
    },
    title="Evolucion historica"
)

st.plotly_chart(
    fig_anual,
    use_container_width=True
)

# 10. Grafico de distribucion por zona
st.subheader("3. Distribucion de homicidios por zona")

datos_zona = (
    datos_filtrados.groupby("zona", as_index=False)
    ["cantidad"].sum()
)

fig_zona = px.pie(
    datos_zona,
    names="zona",
    values="cantidad",
    hole=0.4,
    title="Participacion por zona"
)

st.plotly_chart(
    fig_zona,
    use_container_width=True
)

# 11. Tabla de departamentos
st.subheader("4. Resumen por departamento")

resumen = (
    datos_filtrados.groupby("departamento", as_index=False)
    ["cantidad"].sum()
    .rename(columns={"cantidad": "total_homicidios"})
    .sort_values("total_homicidios", ascending=False)
)

st.dataframe(
    resumen,
    use_container_width=True,
    hide_index=True
)

# 12. Informacion final
st.divider()

st.caption(
    "Proyecto Pipeline de Datos - Gestion de Datos Masivos G004"
)

st.caption(
    "Procesamiento: Python, Kafka, HDFS, MapReduce y PySpark."
)

st.caption(
    "Almacenamiento de servicio: SQLite."
)
