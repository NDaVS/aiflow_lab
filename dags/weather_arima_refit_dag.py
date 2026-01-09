import logging
import pickle
from datetime import datetime, timezone

import pandas as pd
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator
from statsmodels.tsa.arima.model import ARIMA


def train_and_save_arima():
    """
    1. Загружает временной ряд из Postgres
    2. Обучает ARIMA
    3. Сохраняет модель в БД
    """

    logging.info("Starting ARIMA retraining job")

    # --- 1. Load data ---
    hook = PostgresHook(postgres_conn_id="weather_postgres")

    df = hook.get_pandas_df(
        """
        SELECT
            timestamp,
            temperature
        FROM weather
        WHERE city = 'Владивосток'
        ORDER BY timestamp
        LIMIT 500
        """
    )

    if df.empty:
        raise ValueError("No data returned from weather table")

    series = df["temperature"]

    logging.info(
        "Loaded %d records. Temperature range: min=%s max=%s",
        len(series),
        series.min(),
        series.max(),
    )

    # --- 2. Train ARIMA ---
    logging.info("Training ARIMA(2,1,2) model")

    model = ARIMA(series, order=(2, 1, 2))
    fitted_model = model.fit()

    logging.info(
        "ARIMA trained successfully. AIC=%.2f, BIC=%.2f",
        fitted_model.aic,
        fitted_model.bic,
    )

    # --- 3. Save model ---
    model_blob = pickle.dumps(fitted_model)

    hook.run(
        """
        INSERT INTO weather_models
        (
            model_name,
            city,
            target,
            order_p,
            order_d,
            order_q,
            trained_until,
            model_blob
        )
        VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s)
        """,
        parameters=(
            f"arima_v1_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}",
            "Владивосток",
            "temperature",
            2,
            1,
            2,
            model_blob,
        ),
    )

    logging.info("Model saved successfully to weather_models table")


with DAG(
        dag_id="weather_arima_refit_dag",
        description="Daily retraining of ARIMA model for weather temperature",
        schedule="0 3 * * *",
        start_date=datetime(2025, 12, 1),
        catchup=False,
        max_active_runs=1,
) as dag:
    retrain_arima = PythonOperator(
        task_id="train_and_save_arima",
        python_callable=train_and_save_arima,
    )

    retrain_arima
