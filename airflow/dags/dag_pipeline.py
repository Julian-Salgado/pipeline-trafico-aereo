from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Agregar la carpeta del proyecto al PATH de Python
RUTA_PROYECTO = "/mnt/c/Users/julii/Documents/pipeline-trafico-aereo"
sys.path.insert(0, RUTA_PROYECTO)

# Cambiar el directorio de trabajo al proyecto
os.chdir(RUTA_PROYECTO)

from src.extract.extract import extraer_datos
from src.transform.transform import transformar
from src.load.load import cargar


def tarea_extraer(**kwargs):
    """Ejecuta la extracción y pasa el nombre del archivo al siguiente paso."""
    archivo = extraer_datos()
    if archivo is None:
        raise Exception("La extracción falló")

    kwargs["ti"].xcom_push(key="archivo_json", value=archivo)


def tarea_transformar(**kwargs):
    """Toma el archivo JSON y lo transforma."""
    archivo_json = kwargs["ti"].xcom_pull(
        key="archivo_json",
        task_ids="extraer"
    )

    df, resumen = transformar(archivo_json)

    # Buscar el CSV más reciente que se acaba de crear
    import glob
    csvs = glob.glob("data/vuelos_limpios_*.csv")
    ultimo_csv = max(csvs)

    kwargs["ti"].xcom_push(key="archivo_csv", value=ultimo_csv)


def tarea_cargar(**kwargs):
    """Toma el CSV limpio y lo carga a PostgreSQL."""
    archivo_csv = kwargs["ti"].xcom_pull(
        key="archivo_csv",
        task_ids="transformar"
    )

    exito = cargar(archivo_csv)
    if not exito:
        raise Exception("La carga a PostgreSQL falló")


# Argumentos por defecto para todas las tareas del DAG
argumentos_default = {
    "owner": "julian",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# Definir el DAG
with DAG(
    dag_id="pipeline_trafico_aereo",
    default_args=argumentos_default,
    description="Pipeline ETL: extrae datos de OpenSky, limpia y carga a PostgreSQL",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 3, 26),
    catchup=False,
    tags=["pipeline", "trafico_aereo", "opensky"],
) as dag:

    # Tarea 1: Extraer datos de la API
    t1 = PythonOperator(
        task_id="extraer",
        python_callable=tarea_extraer,
    )

    # Tarea 2: Limpiar y transformar
    t2 = PythonOperator(
        task_id="transformar",
        python_callable=tarea_transformar,
    )

    # Tarea 3: Cargar a PostgreSQL
    t3 = PythonOperator(
        task_id="cargar",
        python_callable=tarea_cargar,
    )

    # Definir el orden
    t1 >> t2 >> t3