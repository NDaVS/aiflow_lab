import math
import pickle
from datetime import datetime

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator


def make_forecast(ti=None, **context):
    hook = PostgresHook(postgres_conn_id="weather_postgres")

    row = hook.get_first("""
        SELECT model_blob, model_name
        FROM weather_models
        WHERE city = 'Владивосток'
          AND target = 'temperature'
        ORDER BY created_at DESC
        LIMIT 1
    """)

    if row is None:
        raise ValueError("No model found")

    model = pickle.loads(row[0])
    model_name = row[1]

    forecast = model.forecast(steps=10)

    ti.xcom_push(key="forecast", value=forecast.tolist())
    ti.xcom_push(key="model_name", value=model_name)


def save_forecast(ti=None, **context):
    hook = PostgresHook(postgres_conn_id="weather_postgres")

    forecast = ti.xcom_pull(task_ids="make_forecast", key="forecast")
    model_name = ti.xcom_pull(task_ids="make_forecast", key="model_name")

    forecast_time = datetime.utcnow()

    for h, value in enumerate(forecast, start=1):
        hook.run("""
            INSERT INTO weather_forecast (
                city,
                target,
                forecast_time,
                horizon,
                predicted_value,
                model_version
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """, parameters=(
            "Владивосток",
            "temperature",
            forecast_time,
            h,
            float(value),
            model_name,
        ))


def evaluate_forecast(**context):
    hook = PostgresHook(postgres_conn_id="weather_postgres")

    forecasts = hook.get_records("""
            SELECT predicted_value
            FROM weather_forecast
            WHERE city = 'Владивосток'
              AND target = 'temperature'
            ORDER BY forecast_time DESC
            LIMIT 10;
        """)

    actuals = hook.get_records("""
            SELECT temperature
            FROM weather
            WHERE city = 'Владивосток'
            ORDER BY "timestamp" DESC
            LIMIT 10;
        """)
    model_name = hook.get_first("""
        SELECT model_version
        FROM weather_forecast
        WHERE city = 'Владивосток'
        ORDER BY forecast_time DESC
        LIMIT 1
    """)[0]

    forecasts = [f[0] for f in forecasts][::-1]
    actuals = [a[0] for a in actuals][::-1]

    if len(forecasts) < 10 or len(actuals) < 10:
        return

    residuals = [a - f for a, f in zip(actuals, forecasts)]

    mae = sum(abs(r) for r in residuals) / 10
    rmse = math.sqrt(sum(r ** 2 for r in residuals) / 10)

    mape_values = [
        abs(r / a) * 100
        for r, a in zip(residuals, actuals)
        if a != 0
    ]
    mape = sum(mape_values) / len(mape_values) if mape_values else None

    hook.run("""
            INSERT INTO weather_forecast_metrics (
                city,
                target,
                model_version,
                calculated_at,
                mae,
                rmse,
                mape
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, parameters=(
        "Владивосток",
        "temperature",
        model_name,
        datetime.utcnow(),
        mae,
        rmse,
        mape,
    ))


with DAG(
        dag_id="weather_arima_inference_dag",
        schedule=None,
        start_date=datetime(2026, 1, 7),
        catchup=False,
        max_active_runs=1,
) as dag:
    make_forecast_task = PythonOperator(
        task_id="make_forecast",
        python_callable=make_forecast,
    )

    save_forecast_task = PythonOperator(
        task_id="save_forecast",
        python_callable=save_forecast,
    )

    evaluate_forecast_task = PythonOperator(
        task_id="evaluate_forecast",
        python_callable=evaluate_forecast,
    )

    make_forecast_task >> save_forecast_task >> evaluate_forecast_task
