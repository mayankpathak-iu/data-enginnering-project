# NYC Taxi Data Engineering & Analytics Platform

This project builds a local batch pipeline for NYC Yellow Taxi trip data. It uses Docker Compose, Apache Airflow, Python, PySpark, Parquet, DuckDB, and PostgreSQL for Airflow metadata.

## Current implementation

- Airflow runs with LocalExecutor and PostgreSQL metadata storage.
- `nyc_taxi_ingestion` copies a source Parquet file into Bronze, then validates its schema, row count, and pickup timestamps.
- Automated pytest coverage uses small synthetic Parquet fixtures in temporary directories. Tests do not use the January 2026 dataset.
- PySpark 4.0.1 and Java 17 are installed in the Airflow image. A local-mode runtime test verifies Spark can aggregate and write synthetic data on ARM64.
- Silver transformations, Gold aggregations, and analytics queries are planned work and are not implemented yet.

## Local setup

The Airflow image uses Python 3.11, PySpark 4.0.1, and Java 17. Build and start the local services with:

```bash
docker compose up -d --build
```

Airflow's web interface is available at `http://localhost:8080`. The project reads configuration from `.env`; keep that file private and do not commit it.

Place the monthly TLC Parquet source file under `data/source/`. Ingestion writes to `data/bronze/`. Local datasets and Airflow logs are excluded from Git.

## Run the pipeline

Trigger `nyc_taxi_ingestion` from the Airflow web interface, or run a one-off DAG test with:

```bash
docker compose exec airflow-scheduler airflow dags test nyc_taxi_ingestion 2026-01-01
```

The current DAG uses `yellow_tripdata_2026-01.parquet`. Ingestion skips an existing Bronze file when its size matches the source and refuses to replace one with a different size.

## Run tests

The Docker image installs the pinned development dependencies from `requirements-dev.txt`. Run the suite inside the scheduler container with:

```bash
docker compose exec airflow-scheduler pytest -v
```

The tests generate their own small synthetic Parquet files and do not read or modify `data/source/` or `data/bronze/`.

## Repository layout

```text
dags/                 Airflow DAG definitions
src/ingestion/        Source-to-Bronze ingestion
src/validation/       Bronze data validation
src/processing/       Planned transformation modules
tests/                Automated tests and synthetic data fixtures
data/source/          Local raw source datasets (Git-ignored)
data/bronze/          Local ingested datasets (Git-ignored)
data/silver/          Planned cleaned datasets
data/gold/            Planned analytics datasets
```

## Current limitations

- The DAG is manually triggered and currently contains ingestion and validation only.
- Bronze idempotency checks file size; it does not verify file contents with a checksum.
- Silver and Gold processing and DuckDB analytics are not yet implemented; the Spark test currently verifies runtime setup only.
