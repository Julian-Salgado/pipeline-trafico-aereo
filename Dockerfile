FROM apache/airflow:2.10.5-python3.12

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY src/ /opt/airflow/project/src/
COPY airflow/dags/ /opt/airflow/dags/
COPY .env /opt/airflow/project/.env

WORKDIR /opt/airflow/project