"""Transform Bronze NYC Yellow Taxi data into a typed Silver dataset."""

from __future__ import annotations

import logging
import shutil
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


logger = logging.getLogger(__name__)

REQUIRED_SOURCE_COLUMNS = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "total_amount",
}

OPTIONAL_SOURCE_COLUMNS = {
    "VendorID": ("vendor_id", "INT"),
    "RatecodeID": ("rate_code_id", "INT"),
    "store_and_fwd_flag": ("store_and_forward_flag", "STRING"),
    "payment_type": ("payment_type_id", "INT"),
}

MONETARY_SOURCE_COLUMNS = {
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "airport_fee": "Airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
}

MONETARY_COLUMNS = (
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
)


def _try_cast(dataframe: DataFrame, source_name: str, target_type: str):
    """Cast a source field without failing on malformed values."""
    if source_name not in dataframe.columns:
        return F.lit(None).cast(target_type)
    return F.expr(f"try_cast(`{source_name}` AS {target_type})")


def _finite_double(expression):
    return (
        expression.isNotNull()
        & ~F.isnan(expression)
        & (F.abs(expression) < F.lit(float("inf")))
    )


def transform_bronze_dataframe(source: DataFrame) -> DataFrame:
    """Standardize fields and add quality indicators without dropping rows."""
    missing_columns = REQUIRED_SOURCE_COLUMNS - set(source.columns)
    if missing_columns:
        raise ValueError(
            "Bronze data is missing required columns: "
            f"{sorted(missing_columns)}"
        )

    pickup_datetime = _try_cast(source, "tpep_pickup_datetime", "TIMESTAMP")
    dropoff_datetime = _try_cast(source, "tpep_dropoff_datetime", "TIMESTAMP")
    passenger_count_raw = _try_cast(source, "passenger_count", "INT")
    distance_raw = _try_cast(source, "trip_distance", "DOUBLE")

    monetary_values = {}
    for column, source_name in MONETARY_SOURCE_COLUMNS.items():
        value = _try_cast(source, source_name, "DOUBLE")
        monetary_values[column] = F.when(
            _finite_double(value), value
        ).otherwise(F.lit(None).cast("DOUBLE"))

    valid_passenger_count = F.coalesce(
        passenger_count_raw.between(1, 6), F.lit(False)
    )
    valid_distance = _finite_double(distance_raw) & (distance_raw >= 0)
    valid_pickup = pickup_datetime.isNotNull()
    valid_dropoff = dropoff_datetime.isNotNull()
    valid_duration = (
        valid_pickup & valid_dropoff & (dropoff_datetime >= pickup_datetime)
    )

    negative_monetary_amount = F.lit(False)
    for value in monetary_values.values():
        negative_monetary_amount = negative_monetary_amount | F.coalesce(
            value < 0, F.lit(False)
        )

    selected = [
        pickup_datetime.alias("pickup_datetime"),
        dropoff_datetime.alias("dropoff_datetime"),
        passenger_count_raw.alias("passenger_count_raw"),
        F.when(valid_passenger_count, passenger_count_raw)
        .otherwise(F.lit(None).cast("INT"))
        .alias("passenger_count"),
        distance_raw.alias("trip_distance_raw_miles"),
        F.when(valid_distance, distance_raw)
        .otherwise(F.lit(None).cast("DOUBLE"))
        .alias("trip_distance_miles"),
        _try_cast(source, "PULocationID", "INT").alias("pickup_location_id"),
        _try_cast(source, "DOLocationID", "INT").alias("dropoff_location_id"),
    ]

    for column in MONETARY_COLUMNS:
        selected.append(monetary_values[column].alias(column))

    for column, (alias, target_type) in OPTIONAL_SOURCE_COLUMNS.items():
        selected.append(_try_cast(source, column, target_type).alias(alias))

    selected.extend(
        [
            F.to_date(pickup_datetime).alias("pickup_date"),
            F.when(
                valid_duration,
                F.unix_timestamp(dropoff_datetime)
                - F.unix_timestamp(pickup_datetime),
            )
            .otherwise(F.lit(None).cast("LONG"))
            .alias("trip_duration_seconds"),
            valid_pickup.alias("is_valid_pickup_datetime"),
            valid_dropoff.alias("is_valid_dropoff_datetime"),
            valid_duration.alias("is_valid_trip_duration"),
            valid_distance.alias("is_valid_trip_distance"),
            valid_passenger_count.alias("is_valid_passenger_count"),
            negative_monetary_amount.alias("has_negative_monetary_amount"),
        ]
    )

    return source.select(*selected)


def transform_bronze_to_silver(
    source_path: str | Path,
    output_path: str | Path,
    spark: SparkSession | None = None,
) -> dict:
    """Read Bronze Parquet and write a Silver directory without replacing it."""
    source_path = Path(source_path)
    output_path = Path(output_path)

    if not source_path.exists():
        raise FileNotFoundError(f"Bronze dataset not found: {source_path}")
    if "bronze" in output_path.parts:
        raise ValueError("Silver output cannot be written under a Bronze path")
    if output_path.exists():
        raise FileExistsError(
            f"Silver output already exists and will not be replaced: {output_path}"
        )

    owns_session = spark is None
    if spark is None:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("nyc-taxi-silver")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    temporary_path = output_path.with_name(
        f".{output_path.name}.tmp-{uuid.uuid4().hex}"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        source = spark.read.parquet(str(source_path))
        source_count = source.count()
        silver = transform_bronze_dataframe(source)
        silver_count = silver.count()
        if silver_count != source_count:
            raise RuntimeError(
                "Silver transformation changed the number of records: "
                f"{source_count} source rows, {silver_count} Silver rows"
            )

        silver.write.mode("errorifexists").parquet(str(temporary_path))
        if output_path.exists():
            raise FileExistsError(
                "Silver output appeared during processing and will not be "
                f"replaced: {output_path}"
            )
        temporary_path.rename(output_path)

        result = {
            "source_path": str(source_path),
            "output_path": str(output_path),
            "total_records": silver_count,
            "status": "SUCCEEDED",
        }
        logger.info("Silver transformation completed: %s", result)
        return result
    except Exception:
        if temporary_path.exists():
            shutil.rmtree(temporary_path)
        raise
    finally:
        if owns_session:
            spark.stop()
