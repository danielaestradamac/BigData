
# Proyecto Pipeline de Datos: Homicidios en Colombia

**Asignatura:** Gestión de Datos Masivos G004  
**Institución:** Institución Universitaria Pascual Bravo  
**Periodo:** 2026-2

## 1. Descripción del proyecto

Este proyecto busca construir un pipeline de datos masivos utilizando información abierta sobre homicidios en Colombia, publicada por el Ministerio de Defensa Nacional en el portal Datos Abiertos Colombia.

Se utilizan herramientas de procesamiento y almacenamiento de datos para realizar la ingesta, transformación, análisis y visualización de la información.

El pipeline permite procesar datos históricos mediante tecnologías de Big Data y generar indicadores para facilitar el análisis de la distribución y evolución de los homicidios en Colombia.

## 2. Fuente de datos

- **Nombre:** HOMICIDIO.
- **Entidad responsable:** Ministerio de Defensa Nacional.
- **Portal:** Datos Abiertos Colombia.
- **Identificador del conjunto:** `m8fd-ahd9`.
- **Enlace al conjunto:** [HOMICIDIO - Datos Abiertos Colombia](https://www.datos.gov.co/es/Seguridad-y-Defensa/HOMICIDIO/m8fd-ahd9).
- **API:** [https://www.datos.gov.co/resource/m8fd-ahd9.json](https://www.datos.gov.co/resource/m8fd-ahd9.json).
- **Formato de consulta:** JSON.
- **Frecuencia de actualización:** Mensual.
- **Registros consultados:** 346.287.
- **Periodo de los datos comprobado:** 2003-01-01 a 2026-10-31.

### Variables disponibles en la fuente

| Variable | Descripción |
|---|---|
| `:id` | Identificador interno único del registro en Socrata. |
| `fecha_hecho` | Fecha en que ocurrió el hecho. |
| `cod_depto` | Código del departamento. |
| `departamento` | Nombre del departamento. |
| `cod_muni` | Código del municipio. |
| `municipio` | Nombre del municipio. |
| `zona` | Zona donde ocurrió el hecho. |
| `sexo` | Sexo de la víctima. |
| `arma_medio` | Arma o medio utilizado. |
| `_modalidad_presunta` | Modalidad presunta del hecho. |
| `spoa_caracterizacion` | Caracterización según SPOA. |
| `cantidad` | Cantidad de víctimas registrada. |

### Identificador del registro

Se utiliza el identificador interno `:id`, proporcionado por Socrata, como `id_registro`.

En las consultas realizadas a la API se comprobó que los 346.287 registros tienen identificadores distintos, mediante la comparación del total de registros con el conteo de identificadores únicos.

## 3. Pregunta de investigación

¿Cómo ha evolucionado la cantidad de homicidios en Colombia a través del tiempo y cómo se distribuye por departamento y zona geográfica?

## 4. Usuario objetivo

Analistas y responsables de seguridad ciudadana interesados en consultar tendencias y distribución territorial de los homicidios en Colombia.

## 5. Arquitectura del proyecto

Se propone una arquitectura Lambda, que permite trabajar con el procesamiento histórico por lotes y el procesamiento de registros mediante un flujo de datos con Kafka y Spark Structured Streaming.

La arquitectura se organiza mediante las siguientes zonas:

- **Zona Raw:** almacenamiento de los datos originales recibidos desde la API.
- **Zona Curada:** datos limpios y transformados mediante PySpark, almacenados en formato Parquet.
- **Zona de Servicio:** indicadores almacenados en una base de datos para su consulta mediante un tablero.

### Diagrama de arquitectura

```mermaid
flowchart TD
    A["API HOMICIDIO<br/>Datos Abiertos Colombia"]
    A --> B["Python - requests<br/>Ingesta de datos"]
    B --> C["ZONA RAW<br/>Datos originales en JSONL"]
    C --> D["Apache Kafka<br/>Tópico: datos-homicidios-completo<br/>3 particiones"]
    D --> E["HDFS<br/>Almacenamiento distribuido"]
    E --> F["MapReduce<br/>Procesamiento por lotes"]
    E --> G["PySpark<br/>Limpieza y transformación"]
    G --> H["ZONA CURADA<br/>Datos en formato Parquet"]
    D --> I["Spark Structured Streaming<br/>Procesamiento en flujo"]
    H --> J["ZONA DE SERVICIO<br/>Integración de resultados"]
    I --> J
    J --> K["SQLite<br/>Almacenamiento de indicadores"]
    K --> L["Dashboard<br/>Visualización de indicadores"]
```

## 6. Estado del desarrollo

- [x] Selección y comprobación inicial de la fuente de datos.
- [x] Ingesta de datos mediante API.
- [x] Mensajería con Apache Kafka.
- [x] Almacenamiento en HDFS y procesamiento MapReduce.
- [x] Transformación con PySpark y almacenamiento Parquet.
- [x] Validaciones de calidad e idempotencia.
- [x] Procesamiento con Spark Structured Streaming.
- [x] Base de datos, indicadores y tablero.

## Fase 2. Ingesta de datos a la zona Raw

Se desarrolló un script en Python utilizando la librería `requests` para consultar la API del conjunto HOMICIDIO del Ministerio de Defensa Nacional.

La descarga se realizó mediante paginación, utilizando bloques de 1.000 registros y reintentos automáticos ante posibles errores de conexión.

Cada registro se almacenó en formato JSONL mediante un sobre que contiene la fuente, el identificador del conjunto, el identificador del registro, la fecha de ingesta y el registro original dentro de `payload`.

### Resultados de la ingesta

- Total de registros descargados: 346.287.
- Total de peticiones realizadas: 347.
- Tamaño de bloque: 1.000 registros.
- Formato de almacenamiento: JSONL.
- Registros duplicados: 0.
- Identificadores únicos: 346.287.

También se generó un manifiesto JSON con la información de la ejecución y el detalle de las peticiones realizadas a la API.

## Fase 3. Mensajería con Apache Kafka

Se configuró Apache Kafka mediante Docker y se creó el tópico `datos-homicidios-completo` con tres particiones y un factor de replicación de 1.

Se desarrolló un productor en Python utilizando la librería `kafka-python`, encargado de leer los registros del archivo JSONL y enviarlos al tópico. Cada mensaje utiliza el identificador `id_registro` como clave.

También se desarrolló un consumidor en Python perteneciente al grupo `grupo-homicidios-completo`, encargado de recuperar y verificar los mensajes.

### Resultados de la prueba

- Mensajes enviados: 346.287.
- Mensajes recibidos: 346.287.
- Particiones utilizadas: 3.
- Identificadores únicos recibidos: 346.287.
- Mensajes duplicados: 0.
- Errores en las claves: 0.

La distribución de los mensajes entre las tres particiones fue verificada mediante los offsets de Kafka y los resultados del consumidor.

### Tratamiento de mensajes duplicados

Kafka no elimina automáticamente los mensajes duplicados cuando el productor se ejecuta varias veces. Cada nueva ejecución puede publicar nuevamente los mismos registros, aunque utilicen la misma clave.

Para controlar esta situación, se utiliza `id_registro` como identificador único de cada registro. En las etapas posteriores del pipeline se aplica una deduplicación utilizando este identificador.

El consumidor utiliza un grupo propio para controlar sus posiciones de lectura dentro de las particiones.

En la prueba realizada se recibieron 346.287 mensajes, con 346.287 identificadores únicos, cero duplicados y cero errores en las claves.

## Fase 4. HDFS y MapReduce

### Almacenamiento en HDFS

Se almacenaron los 346.287 registros recibidos desde Kafka en HDFS, organizados en 347 archivos JSONL por lotes.

Ruta de almacenamiento:

`/bigdata/raw/homicidios/fecha_ingesta=2026-11-27`

### Procesamiento con Hadoop MapReduce

Se implementaron dos programas en Python:

- **Mapper:** extrae el departamento y la cantidad de homicidios de cada registro.
- **Reducer:** agrupa los registros por departamento y suma el campo `cantidad`.

El procesamiento se ejecutó mediante Hadoop Streaming.

### Resultados

- Registros procesados por Mapper: 346.287.
- Registros recibidos por Reducer: 346.287.
- Resultados agrupados: 33 departamentos.
- Errores de Shuffle: 0.
- Suma total de cantidades: 347.022.

### Comparación con PySpark

Se realizó el mismo cálculo utilizando PySpark sobre los datos originales almacenados en HDFS.

Ambos motores obtuvieron una suma total de 347.022 homicidios.

Esto permite comprobar que el cálculo agregado realizado con MapReduce coincide con el realizado mediante PySpark.

### Herramientas utilizadas

- HDFS para almacenamiento distribuido.
- Hadoop Streaming para ejecutar MapReduce.
- Python para Mapper y Reducer.
- Apache Spark 3.5.9 para la comparación.

## Fase 5. Limpieza y transformación con PySpark

### Transformaciones realizadas
- Eliminación de duplicados mediante el campo id_registro.
- Conversión de fecha_hecho al tipo fecha.
- Conversión de cantidad al tipo numérico entero.
- Eliminación de espacios innecesarios en departamento y municipio.
- Validación de identificadores, fechas, departamentos y cantidades.
- Creación del campo anio_hecho para particionar los datos.

### Decisiones de limpieza y transformación
[Aquí va el texto que estamos preparando sobre cómo se trataron los datos nulos,
los formatos inválidos y por qué se eligió particionar por año.]

### Reporte de calidad

| Indicador | Resultado |
|---|---:|
| Registros originales | 346.287 |
| Identificadores únicos | 346.287 |
| Duplicados | 0 |
| Registros curados | 346.287 |
| Descartados por validaciones | 0 |
| Total descartados | 0 |

### Almacenamiento

Los datos transformados se guardaron en formato Parquet, particionados por año del hecho.

Ruta HDFS:

`/bigdata/curada/homicidios`

Periodo disponible: 2003–2026.

Los 346.287 registros superaron las validaciones implementadas y quedaron almacenados en la zona curada.

### Comparación de almacenamiento JSONL vs Parquet

Se comparó el tamaño de los datos originales en JSONL con los datos transformados y almacenados en Parquet.

| Formato | Tamaño lógico |
|---|---:|
| JSONL (RAW) | 166,4 MB |
| Parquet (CURADA) | 12,8 MB |

La conversión a Parquet permitió reducir el tamaño de almacenamiento aproximadamente un 92,3 %.

Parquet ocupa aproximadamente 13 veces menos espacio que JSONL, lo que demuestra su eficiencia para almacenar datos estructurados y facilitar consultas analíticas.

Nota: se comparó el tamaño lógico reportado por HDFS, sin incluir el espacio adicional utilizado por la replicación de bloques.

## Fase 6. Calidad, marca de agua e idempotencia

Se implementó un programa de control de calidad con PySpark que ejecuta seis validaciones automáticas:

1. Verificar que existan registros.
2. Comprobar que no haya identificadores nulos.
3. Comprobar que no existan identificadores duplicados.
4. Validar que las cantidades sean positivas.
5. Verificar que las fechas no sean nulas.
6. Comprobar que los departamentos no sean nulos.

### Resultados del control de calidad

- Registros originales: 346.287.
- Registros curados: 346.287.
- Duplicados: 0.
- Registros descartados: 0.
- Resultado: APROBADO.

El programa genera un reporte JSON y detiene el proceso si falla alguna validación crítica.

### Marca de agua

Se creó un archivo de marca de agua para registrar la última fecha de los hechos incluidos en la carga procesada.

Este valor queda disponible como referencia para controlar futuras cargas incrementales. La prueba documentada en este proyecto se centra en la repetición idempotente de la transformación.

- Dataset: `m8fd-ahd9`.
- Última fecha cargada: `2026-10-31`.
- Archivo: `evidencias/watermark.json`.

### Prueba de idempotencia

Se ejecutó dos veces el proceso de limpieza utilizando el mismo conjunto de datos.

| Indicador | Primera ejecución | Segunda ejecución |
|---|---:|---:|
| Registros originales | 346.287 | 346.287 |
| Registros curados | 346.287 | 346.287 |
| Duplicados | 0 | 0 |
| Descartados | 0 | 0 |

La segunda ejecución reemplazó la salida anterior mediante el modo `overwrite` de Spark, evitando que se agregaran nuevamente los mismos registros en la salida curada.

Esta prueba demuestra idempotencia de la transformación completa sobre el mismo conjunto de entrada; no equivale por sí sola a demostrar una ingesta incremental de nuevos registros.

Los conteos se mantuvieron iguales después de ambas ejecuciones.

## Fase 7. Streaming con Spark Structured Streaming

Se implementó un proceso de streaming utilizando Apache Spark 3.5.9 y Apache Kafka.

### Configuración

- Tópico: `datos-homicidios-completo`.
- Fuente: Kafka.
- Ventana de procesamiento: 1 minuto.
- Watermark: 10 minutos.
- Máximo por micro-lote: 50.000 mensajes.
- Agrupación: cantidad de registros por departamento.
- Salida: consola.

### Checkpoint y recuperación

Se configuró un checkpoint persistente en:

`spark/checkpoint_streaming`

El directorio contiene las carpetas `offsets`, `commits`, `sources` y `state`, que permiten conservar el progreso de lectura y el estado de las agregaciones.

Se detuvo y reinició Spark utilizando la misma ruta de checkpoint. Se verificó la persistencia de los directorios `offsets`, `commits`, `sources` y `state`.

El checkpoint conserva el progreso y el estado necesarios para la recuperación de la consulta.

### Resultado

El proceso inició correctamente, leyó mensajes desde Kafka y generó agregaciones por departamento y ventana temporal.

La ventana se calcula con la marca de tiempo de llegada del mensaje a Kafka, no con la fecha histórica del homicidio (`fecha_hecho`). Por tanto, esta etapa demuestra procesamiento de flujo y agregación temporal de mensajes, no una serie histórica de hechos.

## Fase 8. Servicio de datos y dashboard

Se implementó una base de datos SQLite para almacenar y consultar los datos curados del proyecto.

**Base de datos:** `database/homicidios.db`

### Tablas creadas

- `homicidios`: almacena los registros procesados.
- `resumen_departamento`: consolida los homicidios por departamento.
- `resumen_anual`: consolida los homicidios por año.

### Indicadores

| Indicador | Resultado |
|---|---:|
| Total de homicidios | 347.022 |
| Registros analizados | 346.287 |
| Departamentos y territorios | 33 |
| Años analizados | 24 |

El total de homicidios corresponde a la suma del campo `cantidad`, mientras que los registros analizados representan el número de filas almacenadas.

### Dashboard

Se desarrolló un tablero interactivo con Streamlit y Plotly, conectado a SQLite.

Incluye:

1. Indicadores generales.
2. Top 10 departamentos con mayor número de homicidios.
3. Evolución histórica por año.
4. Distribución de homicidios por zona.
5. Tabla de resumen por departamento.
6. Filtro interactivo por año.

**Fuente:** Ministerio de Defensa Nacional, Datos Abiertos Colombia.

**Fecha de corte:** 31 de octubre de 2026.

## 9. Estructura del proyecto

```text
BigData/
│
├── dashboard/
│   └── app.py
│
├── data/
│   ├── raw/
│   │   ├── fecha_ingesta=2026-11-26/
│   │   └── kafka_batches/
│   │
│   └── curada/
│       └── particiones Parquet por año
│
├── database/
│   ├── cargar_base_datos.py
│   └── homicidios.db
│
├── evidencias/
│   ├── capturas de ingesta
│   ├── capturas de Kafka
│   ├── capturas de HDFS y MapReduce
│   ├── reportes de calidad
│   ├── capturas de idempotencia
│   ├── capturas de Streaming
│   └── capturas del dashboard
│
├── hadoop/
│   ├── mapper.py
│   └── reducer.py
│
├── ingestion/
│   ├── ingesta_api.py
│   └── verificar_raw.py
│
├── kafka/
│   ├── productor.py
│   ├── consumidor.py
│   └── consumidor_hdfs.py
│
├── spark/
│   ├── comparacion_mapreduce.py
│   ├── control_calidad.py
│   ├── crear_watermark.py
│   ├── limpieza_datos.py
│   ├── reporte_calidad.py
│   └── streaming_homicidios.py
│
├── docker-compose.yml
└── README.md
```

## 10. Ejecución del proyecto

### Requisitos

- Python.
- Docker Desktop.
- Apache Kafka.
- Hadoop HDFS.
- Apache Spark.
- Librerías Python: `requests`, `kafka-python`, `pandas`, `pyarrow`, `streamlit` y `plotly`.

### Instalación de dependencias

Desde la carpeta raíz del proyecto:

```bash
python -m pip install requests kafka-python pandas pyarrow streamlit plotly
```

### Iniciar los servicios Docker

```bash
docker compose up -d
```

### Ejecutar el dashboard

```bash
python -m streamlit run dashboard/app.py
```

El dashboard consulta la base SQLite ubicada en `database/homicidios.db` y se abre normalmente en:

`http://localhost:8501`

## 11. Tecnologías utilizadas

| Tecnología | Uso en el proyecto |
|---|---|
| Python | Ingesta, validación y procesamiento de datos. |
| Requests | Consumo de la API. |
| Apache Kafka | Mensajería y transmisión de registros. |
| Docker | Ejecución de servicios y contenedores. |
| Hadoop HDFS | Almacenamiento distribuido. |
| Hadoop MapReduce | Procesamiento distribuido por lotes. |
| Apache Spark | Limpieza, transformación y streaming. |
| PyArrow | Lectura y escritura de archivos Parquet. |
| SQLite | Almacenamiento de datos e indicadores de servicio. |
| Pandas | Consulta y análisis de datos. |
| Streamlit | Desarrollo del dashboard. |
| Plotly | Visualizaciones interactivas. |
| Git y GitHub | Control de versiones y publicación del proyecto. |

## 12. Conclusiones

El desarrollo permitió construir un pipeline de datos que integra diferentes herramientas para la ingesta, almacenamiento, procesamiento, transformación y visualización de información sobre homicidios en Colombia.

Se procesaron 346.287 registros, conservando sus identificadores únicos y superando las validaciones de calidad implementadas.

La comparación entre MapReduce y PySpark permitió verificar la consistencia del cálculo agregado, obteniendo un total de 347.022 homicidios mediante la suma del campo `cantidad`.

El almacenamiento en formato Parquet redujo significativamente el tamaño de los datos frente al formato JSONL, facilitando su uso en procesos analíticos.

Finalmente, la integración con SQLite y el desarrollo de un dashboard mediante Streamlit y Plotly permitieron presentar indicadores y visualizaciones para analizar la evolución y distribución territorial de los homicidios en Colombia.
