
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.ingestion.ingest import ingest_file
from src.validation.validate import validate_file


FILE_NAME = "yellow_tripdata_2026-01.parquet"


def run_ingestion():
    """Copy the source file into Bronze."""
    result = ingest_file(FILE_NAME)
    print(f"Ingestion completed: {result}")


def run_validation():
    """Validate the Bronze dataset."""
    result = validate_file(FILE_NAME)
    print(f"Validation completed: {result}")


with DAG(
    dag_id="nyc_taxi_ingestion",
    description="Ingest and validate NYC Yellow Taxi monthly data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["nyc-taxi", "ingestion", "bronze"],
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_taxi_data",
        python_callable=run_ingestion,
    )

    validate_task = PythonOperator(
        task_id="validate_taxi_data",
        python_callable=run_validation,
    )

    ingest_task >> validate_task
