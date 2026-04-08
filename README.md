# Pipeline ETL — Tráfico Aéreo en México

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)](https://pandas.pydata.org/)

Pipeline ETL que extrae datos en tiempo real de todos los aviones que sobrevuelan el espacio aéreo mexicano desde la API de **OpenSky Network**, los limpia y transforma con Pandas, y los persiste en PostgreSQL. Todo el sistema está orquestado con **Apache Airflow** (DAG con schedule diario) y empaquetado con **Docker Compose** para despliegue reproducible en cualquier entorno.

---

## Contexto

El proyecto se conecta a una API pública en vivo, trata datos sucios reales (callsigns con espacios, valores nulos, unidades poco prácticas, tipos incompatibles entre NumPy y PostgreSQL) y los persiste en un esquema relacional. Cada ejecución captura aproximadamente **1,200 aviones** sobre México con su posición, velocidad, altitud, país de origen y estado de vuelo, generando un registro histórico consultable.

No es un dataset estático ni un tutorial copiado: es un sistema que se ejecuta automáticamente todos los días contra una fuente real, con toda la infraestructura empaquetada y reproducible.

---

## Métricas del Pipeline

| Métrica | Valor |
|---|---|
| Aviones capturados por ejecución | ~1,200 |
| Tareas del DAG | 3 (extract → transform → load) |
| Tablas en PostgreSQL | 2 (resumen de capturas + detalle de vuelos) |
| Frecuencia de ejecución | Diaria (configurable) |
| Servicios Docker | Airflow + PostgreSQL |
| Tiempo por ejecución | ~30 segundos end-to-end |

---

## Arquitectura del Pipeline

```
OpenSky API ──→ [Extract] ──→ [Transform] ──→ [Load] ──→ PostgreSQL
                  Python         Pandas         psycopg2
                     │              │              │
                     └───── Orquestado con Apache Airflow ─────┘
                                    │
                        Empaquetado con Docker Compose
```

### Flujo de ejecución

1. **Extract** — Se conecta a la API de OpenSky con las coordenadas del espacio aéreo mexicano y descarga los datos crudos en formato JSON. La respuesta llega como listas sin nombres de columna, lo que exige mapeo manual al esquema esperado.

2. **Transform** — Limpieza con Pandas: elimina registros sin identificador, normaliza callsigns (elimina espacios residuales), convierte velocidades de m/s a km/h, altitudes de metros a pies, y timestamps UNIX a fechas legibles. Conversión explícita de tipos NumPy (`np.float64` → `float`, `np.int64` → `int`) para compatibilidad con psycopg2.

3. **Load** — Inserción transaccional en PostgreSQL en dos tablas: una de resumen por captura (estadísticas agregadas) y otra con el detalle fila-a-fila de cada vuelo.

---

## Technical Highlights

**Orquestación con Airflow usando DAG de 3 tareas encadenadas**
El pipeline está implementado como un DAG de Airflow con dependencias explícitas (`extract >> transform >> load`). Cada tarea es idempotente y reintentrable, permitiendo recuperarse automáticamente de fallos transitorios de la API externa.

**Empaquetado multi-servicio con Docker Compose**
Todo el sistema (Airflow webserver, scheduler, PostgreSQL) corre en contenedores orquestados con Docker Compose. Esto elimina por completo la dependencia del entorno host y permite que el proyecto se levante en cualquier máquina con un solo `docker compose up --build`.

**Conversión explícita de tipos NumPy → Python nativos**
Pandas genera valores `np.float64` y `np.int64` que psycopg2 no puede enviar directamente a PostgreSQL. Se implementó una capa de conversión explícita con `float()` e `int()` antes de la inserción. Es un bug sutil que solo aparece en runtime al intentar cargar los datos, y demuestra la importancia del manejo estricto de tipos en pipelines de datos.

**Resolución de dependencias de red entre WSL, Windows y contenedores**
Durante el desarrollo, Airflow corría en WSL mientras PostgreSQL estaba en Windows. `localhost` dentro de WSL no apunta al host Windows, lo que requirió configurar IP del host, reglas en `pg_hba.conf`, `postgresql.conf` y firewall. La migración final a Docker Compose eliminó este problema por completo al colocar todos los servicios en una misma red interna.

**Manejo de datos sucios reales**
La API devuelve datos en bruto con múltiples problemas: listas sin nombres de columna, callsigns con padding, altitudes nulas para aviones en tierra, unidades incompatibles. Todo esto se resuelve en la fase de transformación, demostrando manejo de casos reales, no sintéticos.

---

## Cómo ejecutar el proyecto

### Requisitos
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y corriendo

### Pasos

**1. Clonar el repositorio**
```bash
git clone <url-del-repo>
cd pipeline-trafico-aereo
```

**2. Levantar los contenedores**
```bash
docker compose up --build
```

**3. Abrir Airflow en el navegador**
```
http://localhost:8080
```
Credenciales: `admin` / `admin123`

**4. Activar y ejecutar el DAG** `pipeline_trafico_aereo` con el switch y el botón Play.

**5. Verificar resultados** — Las 3 tareas (extract → transform → load) se ejecutan en orden. Cuando estén en verde, los datos están cargados en PostgreSQL.

### Apagar el sistema

```bash
docker compose down
```

---

## Estructura del Proyecto

```
pipeline-trafico-aereo/
├── Dockerfile                  # Imagen Docker con Airflow y dependencias
├── docker-compose.yml          # Orquestación multi-contenedor
├── requirements.txt            # Dependencias Python
├── .env.example                # Plantilla de variables de entorno
├── init-sql/
│   └── 01_crear_tablas.sql     # DDL que se ejecuta al arrancar PostgreSQL
├── src/
│   ├── extract/
│   │   └── extract.py          # Cliente de OpenSky API
│   ├── transform/
│   │   └── transform.py        # Limpieza y transformación con Pandas
│   └── load/
│       └── load.py             # Inserción transaccional en PostgreSQL
├── airflow/dags/
│   └── dag_pipeline.py         # DAG de Airflow (3 tareas encadenadas)
├── data/                       # Archivos temporales (gitignored)
└── logs/                       # Logs de ejecución (gitignored)
```

---

## Stack

| Capa | Tecnología |
|---|---|
| Lenguaje | Python 3.12 |
| Extracción | Requests |
| Transformación | Pandas |
| Base de datos | PostgreSQL 16 |
| Conector BD | psycopg2 |
| Orquestación | Apache Airflow 2.10.5 |
| Infraestructura | Docker + Docker Compose |

---

## Datos Capturados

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
| en_tierra | Booleano: avión en tierra o en vuelo |
| direccion | Rumbo en grados |
| tasa_vertical | Velocidad de ascenso/descenso |
| squawk | Código del transpondedor |

### Muestra típica de una captura

- ~1,200 aviones detectados
- ~1,100 en vuelo, ~100 en tierra
- Velocidad promedio: ~550 km/h
- Top países: Estados Unidos, México, Canadá

---

## Decisiones Técnicas

| Problema | Solución |
|---|---|
| La fuente de datos original (datos.gob.mx) estaba caída | Evaluación de 6 alternativas; OpenSky seleccionada por volumen, actualización en tiempo real y originalidad |
| Datos sucios: listas sin nombres, callsigns con padding, nulls, unidades incompatibles | Capa de transformación con Pandas que normaliza, convierte unidades y descarta registros inválidos |
| Tipos NumPy (`np.float64`) incompatibles con psycopg2 | Conversión explícita a tipos Python nativos antes de la inserción |
| Airflow no corre en Windows nativamente | Desarrollo inicial en WSL2, migración final a Docker Compose para eliminar la dependencia |
| Conexión de red entre WSL y PostgreSQL en Windows host | Configuración de `pg_hba.conf`, `postgresql.conf` y firewall; finalmente resuelto al mover todo a red interna de Docker |

---

## Evidencias

### Airflow — DAG ejecutado exitosamente
Las 3 tareas (extract, transform, load) completadas en verde:

![DAG exitoso](screenshots/airflow_dag_exitoso.png)

### Airflow — Grafo del pipeline
Diagrama del flujo de ejecución:

![Grafo del pipeline](screenshots/Graph.png)

### PostgreSQL — Datos de vuelos cargados
Muestra de los vuelos capturados con todos sus campos:

![Tabla vuelos](screenshots/postgresql_datos.png)

### PostgreSQL — Resumen de capturas
Cada ejecución genera un registro con estadísticas agregadas:

![Tabla capturas](screenshots/tabla_capturas.png)

### PostgreSQL — Ranking de países
Top 10 países con más aviones sobre el espacio aéreo mexicano:

![Ranking países](screenshots/ranking.png)

---

## Licencia

MIT — ver [LICENSE](LICENSE).

---

## Contacto

**Julian Flores Salgado**
Ingeniero en Sistemas Computacionales — Tecnológico Nacional de México
Data Engineer · Python Developer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0077B5?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/julian-salgado-05760834a)
[![Email](https://img.shields.io/badge/Email-D14836?style=for-the-badge&logo=gmail&logoColor=white)](mailto:juliianfs10@gmail.com)
