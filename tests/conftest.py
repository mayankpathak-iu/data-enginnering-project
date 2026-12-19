from pathlib import Path

import duckdb
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark_session():
    """Start a small local Spark session for synthetic-data tests."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("nyc-taxi-test")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def parquet_writer():
    """Return a helper that writes tiny synthetic trip datasets to Parquet."""

    def write(path: Path, rows, columns=None):
        connection = duckdb.connect()
        try:
            columns = columns or (
                "tpep_pickup_datetime",
                "tpep_dropoff_datetime",
                "PULocationID",
                "DOLocationID",
                "trip_distance",
                "fare_amount",
                "total_amount",
            )
            values = ", ".join(
                "(" + ", ".join(_sql_value(value) for value in row) + ")"
                for row in rows
            )
            column_list = ", ".join(columns)
            query = f"""
                COPY (
                    SELECT * FROM (VALUES {values}) AS trips ({column_list})
                ) TO '{path.as_posix()}' (FORMAT PARQUET)
            """
            connection.execute(query)
        finally:
            connection.close()
        return path

    return write


def _sql_value(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


@pytest.fixture
def valid_trip_rows():
    return [
        ("2026-01-01 08:00:00", "2026-01-01 08:15:00", 100, 200, 1.2, 10.0, 12.0),
        ("2026-01-02 09:00:00", "2026-01-02 09:20:00", 101, 201, 2.4, 15.0, 18.0),
        ("2026-01-03 10:00:00", "2026-01-03 10:30:00", 102, 202, 3.6, 20.0, 24.0),
    ]
