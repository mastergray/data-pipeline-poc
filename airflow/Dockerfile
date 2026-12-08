FROM apache/airflow:3.4.0-python3.12
RUN pip install --no-cache-dir --constraint "${HOME}/constraints.txt" \
    "apache-airflow==3.4.0" boto3 pyarrow psycopg2-binary
# Keep dbt's Python dependencies separate from the scheduler's pinned environment.
RUN python -m venv /home/airflow/weather-venv && \
    /home/airflow/weather-venv/bin/pip install --no-cache-dir \
        dbt-core==1.10.15 dbt-duckdb==1.10.0 duckdb==1.4.3 && \
    /home/airflow/weather-venv/bin/python -c "import duckdb; duckdb.sql(\"INSTALL httpfs FROM 'https://extensions.duckdb.org'\")"
COPY dags/ /opt/weather-dags/
