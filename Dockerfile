FROM apache/airflow:2.10.5-python3.11

COPY requirements.txt requirements-dev.txt /tmp/

USER airflow

RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt
