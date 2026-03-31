from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Ruta del proyecto dentro del contenedor Docker
RUTA_PROYECTO = "/opt/airflow/project"
sys.path.insert(0, RUTA_PROYECTO)

os.chdir(RUTA_PROYECTO)

from src.extract.extract import extraer_datos
from src.transform.transform import transformar
from src.load.load import cargar


def tarea_extraer(**kwargs):
    archivo = extraer_datos()
    if archivo is None:
        raise Exception("La extraccion fallo")
    kwargs["ti"].xcom_push(key="archivo_json", value=archivo)


def tarea_transformar(**kwargs):
    archivo_json = kwargs["ti"].xcom_pull(
        key="archivo_json",
        task_ids="extraer"
    )
    df, resumen = transformar(archivo_json)

    import glob
    csvs = glob.glob("data/vuelos_limpios_*.csv")
    ultimo_csv = max(csvs)
    kwargs["ti"].xcom_push(key="archivo_csv", value=ultimo_csv)


def tarea_cargar(**kwargs):
    archivo_csv = kwargs["ti"].xcom_pull(
        key="archivo_csv",
        task_ids="transformar"
    )
    exito = cargar(archivo_csv)
    if not exito:
        raise Exception("La carga a PostgreSQL fallo")


argumentos_default = {
    "owner": "julian",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="pipeline_trafico_aereo",
    default_args=argumentos_default,
    description="Pipeline ETL: extrae datos de OpenSky, limpia y carga a PostgreSQL",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 3, 26),
    catchup=False,
    tags=["pipeline", "trafico_aereo", "opensky"],
) as dag:

    t1 = PythonOperator(
        task_id="extraer",
        python_callable=tarea_extraer,
    )

    t2 = PythonOperator(
        task_id="transformar",
        python_callable=tarea_transformar,
    )

    t3 = PythonOperator(
        task_id="cargar",
        python_callable=tarea_cargar,
    )

    t1 >> t2 >> t3