# Pipeline ETL — Tráfico Aéreo en México

Pipeline de datos automatizado que extrae información en tiempo real de todos los aviones que sobrevuelan el espacio aéreo mexicano, la limpia, la transforma y la almacena en PostgreSQL. Orquestado con Apache Airflow y empaquetado con Docker.

## ¿Por qué este proyecto?

Este proyecto nació con un objetivo claro: demostrar habilidades reales de ingeniería de datos construyendo un sistema completo de principio a fin.

No es un tutorial copiado ni un dataset estático de Kaggle. Es un pipeline que se conecta a una API real, lidia con datos sucios, resuelve problemas reales de infraestructura y se ejecuta automáticamente todos los días.

La fuente de datos es la API de **OpenSky Network**, que proporciona información en tiempo real de vuelos a nivel mundial. Cada ejecución captura aproximadamente **1,200 aviones** sobre México, incluyendo su posición, velocidad, altitud, país de origen y más.

## Arquitectura del Pipeline

```
OpenSky API ──→ [Extracción] ──→ [Transformación] ──→ [Carga] ──→ PostgreSQL
                  Python           Pandas               psycopg2
                     │                │                    │
                     └────── Orquestado por Apache Airflow ┘
                                      │
                              Empaquetado con Docker
```

**Flujo de ejecución:**

1. **Extracción** — Se conecta a la API de OpenSky con las coordenadas del espacio aéreo mexicano y descarga los datos crudos en formato JSON.

2. **Transformación** — Toma el JSON crudo y lo limpia: elimina registros sin identificador, quita espacios en callsigns, convierte velocidades de m/s a km/h, altitudes de metros a pies, y timestamps UNIX a fechas legibles.

3. **Carga** — Inserta los datos limpios en PostgreSQL en dos tablas: una de resumen por captura y otra con el detalle de cada vuelo.

## Tecnologías utilizadas

| Tecnología | Uso |
|---|---|
| Python 3.12 | Lenguaje principal |
| Requests | Conexión a la API de OpenSky |
| Pandas | Limpieza y transformación de datos |
| PostgreSQL 16 | Base de datos destino |
| psycopg2 | Conector Python-PostgreSQL |
| Apache Airflow 2.10.5 | Orquestación del pipeline (DAG con schedule diario) |
| Docker + Docker Compose | Empaquetado y despliegue |

## Cómo ejecutar el proyecto

### Requisitos previos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y corriendo

### Pasos

1. Clonar el repositorio:
   ```bash
   git clone https://github.com/TU_USUARIO/pipeline-trafico-aereo.git
   cd pipeline-trafico-aereo
   ```

2. Levantar los contenedores:
   ```bash
   docker compose up --build
   ```

3. Abrir Airflow en el navegador:
   ```
   http://localhost:8080
   ```
   - Usuario: `admin`
   - Contraseña: `admin123`

4. Activar el DAG `pipeline_trafico_aereo` con el switch y ejecutarlo con el botón Play.

5. Las 3 tareas (extraer → transformar → cargar) se ejecutan en orden. Cuando las 3 estén en verde, los datos ya están en PostgreSQL.

### Para apagar todo:

```bash
docker compose down
```

## Estructura del proyecto

```
pipeline-trafico-aereo/
├── Dockerfile                  # Imagen Docker con Airflow y dependencias
├── docker-compose.yml          # Orquestación de contenedores
├── requirements.txt            # Dependencias de Python
├── .env.example                # Plantilla de variables de entorno
├── .gitignore
├── README.md
├── init-sql/
│   └── 01_crear_tablas.sql     # Script SQL que crea las tablas al arrancar
├── src/
│   ├── extract/
│   │   └── extract.py          # Extracción de datos de OpenSky API
│   ├── transform/
│   │   └── transform.py        # Limpieza y transformación con Pandas
│   └── load/
│       └── load.py             # Carga a PostgreSQL
├── airflow/
│   └── dags/
│       └── dag_pipeline.py     # DAG de Airflow con 3 tareas
├── data/                       # Archivos temporales (no se sube a Git)
└── logs/                       # Logs de ejecución (no se sube a Git)
```

## Datos que se capturan

Cada ejecución del pipeline registra por cada avión:

| Campo | Descripción |
|---|---|
| icao24 | Identificador único del avión |
| callsign | Código de vuelo |
| pais_origen | País de registro del avión |
| latitud / longitud | Coordenadas de posición |
| altitud_barometrica | Altitud en metros |
| altitud_pies | Altitud convertida a pies |
| velocidad | Velocidad en m/s |
| velocidad_kmh | Velocidad convertida a km/h |
| en_tierra | Si el avión está en tierra o en vuelo |
| direccion | Rumbo en grados |
| tasa_vertical | Velocidad de ascenso/descenso |
| squawk | Código del transpondedor |

Ejemplo de una captura típica:
- ~1,200 aviones detectados
- ~1,100 en vuelo, ~100 en tierra
- Velocidad promedio: ~550 km/h
- Top países: Estados Unidos, México, Canadá

## Retos encontrados

### 1. La fuente de datos original no funcionaba
El proyecto originalmente usaba la API de precios de gasolina de datos.gob.mx, pero estaba caída. Se evaluaron 6 alternativas (Banxico, criptomonedas, clima, NASA, SpaceX) y se eligió OpenSky por su volumen de datos, actualización en tiempo real y originalidad para un portafolio.

### 2. Datos sucios de verdad
La API devuelve los datos como listas sin nombres de columna, con callsigns llenos de espacios al final, altitudes nulas para aviones en tierra, y valores en unidades poco prácticas (m/s en vez de km/h). Todo esto se resuelve en la fase de transformación.

### 3. Incompatibilidad de tipos NumPy con PostgreSQL
Pandas genera valores `np.float64` que psycopg2 no puede enviar a PostgreSQL. Se resolvió convirtiendo explícitamente con `float()` e `int()` antes de la inserción. Un bug sutil que no aparece hasta que intentas cargar los datos.

### 4. Airflow no corre en Windows
Apache Airflow solo funciona en Linux/Mac. Se resolvió usando WSL2 (Windows Subsystem for Linux) durante el desarrollo, y finalmente se empaquetó todo con Docker para eliminar esta dependencia por completo.

### 5. Conexión entre WSL y PostgreSQL de Windows
Durante el desarrollo, Airflow corría en WSL pero PostgreSQL estaba en Windows. `localhost` dentro de WSL no apunta a Windows. Se tuvo que encontrar la IP correcta del host, configurar `pg_hba.conf`, `postgresql.conf` y crear reglas de firewall. Docker eliminó este problema: todos los servicios corren en la misma red interna.

## Qué aprendí

- A diseñar y construir un pipeline ETL completo desde cero
- A trabajar con APIs reales y manejar sus limitaciones
- A limpiar y transformar datos sucios con Pandas
- A modelar datos y cargarlos a PostgreSQL con control de transacciones
- A orquestar procesos con Apache Airflow (DAGs, tasks, XCom, scheduling)
- A empaquetar un proyecto multi-servicio con Docker y Docker Compose
- A resolver problemas de infraestructura entre Windows, WSL y contenedores

## Autor

**Julián** — Proyecto desarrollado como parte de mi portafolio de ingeniería de datos.
