import logging
from datetime import timedelta, datetime

import requests
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


def extract_weather_data(**context):
    token = Variable.get("weather_api")
    api_url = Variable.get("weather_api_url")

    params = {
        "q": "Vladivostok",
        "appid": token,
        "units": "metric",
        "lang": "ru",
    }

    logging.info(f"Request URL: {api_url}")
    logging.info(f"Request params: {params}")

    try:
        response = requests.get(api_url, params=params, timeout=10)
    except requests.RequestException as e:
        raise AirflowSkipException(f"Request failed: {e}")

    logging.info("Response text: %s", response.text)

    if response.status_code != 200:
        raise AirflowSkipException(
            f"OpenWeather API error. "
            f"Status code: {response.status_code}"
        )

    weather_data = response.json()

    if "list" not in weather_data or not weather_data["list"]:
        raise AirflowSkipException("Weather data is empty")

    context["ti"].xcom_push(
        key="weather_raw_data",
        value=weather_data
    )

    logging.info("Weather data successfully extracted")


def transform_weather_data(**context):
    ti = context['ti']
    weather_data = ti.xcom_pull(task_ids='extract_weather', key='weather_raw_data')

    transformed = {
        'city': weather_data['city']['name'],
        'temperature': weather_data['list'][0]['main']['temp'],
        'feels_like': weather_data['list'][0]['main']['feels_like'],
        'humidity': weather_data['list'][0]['main']['humidity'],
        'description': weather_data['list'][0]['weather'][0]['description'],
    }

    logging.info(f"Transformed data: {transformed}")
    return transformed


def load_weather_data(**context):
    ti = context['ti']
    data = ti.xcom_pull(task_ids='transform_weather')
    hook = PostgresHook(postgres_conn_id="weather_postgres")

    hook.run(
        """
        INSERT INTO weather
        (city, temperature, feels_like, humidity)
        VALUES (%s, %s, %s, %s)
        """,
        parameters=(
            data["city"],
            data["temperature"],
            data["feels_like"],
            data["humidity"],
        ),
    )
    return "Data loaded successfully"


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
        dag_id="weather_dag",
        default_args=default_args,
        description="Тестовый DAG для OpenWeather API",
        schedule="* * * * *",
        start_date=datetime(2025, 12, 30), max_active_runs=2,
        catchup=False,
) as dag:
    extract_weather = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather_data,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    transform_weather = PythonOperator(
        task_id="transform_weather",
        python_callable=transform_weather_data,
    )

    load_weather = PythonOperator(
        task_id="load_weather",
        python_callable=load_weather_data,
    )

    trigger_arima = TriggerDagRunOperator(
        task_id=f"trigger_arima_inference",
        trigger_dag_id="weather_arima_inference_dag",
        wait_for_completion=False,
    )

    extract_weather >> transform_weather >> load_weather >> trigger_arima
