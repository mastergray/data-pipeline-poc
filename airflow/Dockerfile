FROM apache/airflow:3.4.0-python3.12
RUN pip install --no-cache-dir --constraint "${HOME}/constraints.txt" \
    "apache-airflow==3.4.0" boto3 pyarrow psycopg2-binary
COPY dags/ /opt/weather-dags/
