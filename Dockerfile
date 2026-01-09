FROM apache/airflow:3.1.4

USER airflow
RUN pip install --no-cache-dir \
    statsmodels \
    pandas \
    numpy \
    scipy