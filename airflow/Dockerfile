FROM apache/airflow:3.4.0-python3.12

# Airflow's own environment: the Databricks provider plus what our src/ package needs.
# Installed against Airflow's constraints file so nothing upgrades Airflow by accident.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"

# dbt gets its own virtualenv so its dependencies can't clash with Airflow's.
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /home/airflow/dbt && /home/airflow/dbt/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
