
from pathlib import Path
import duckdb
import logging


PROJECT_ROOT = Path(__file__).resolve().parents[2]
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"

MINIMUM_RECORDS = 1_000_000

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "fare_amount",
    "total_amount"
]


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def validate_file(file_name: str) -> dict:
    """
    Validate a TLC Parquet file in the Bronze layer.

    Checks file existence, schema, record count,
    missing pickup timestamps and timestamp validity.
    """

    file_path = BRONZE_DIR / file_name

    if not file_path.exists():
        raise FileNotFoundError(
            f"Bronze file not found: {file_path}"
        )

    con = duckdb.connect()

    try:
        # Inspect Parquet schema
        schema = con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [str(file_path)]
        ).fetchdf()

        available_columns = set(schema["column_name"])

        missing_columns = (
            set(REQUIRED_COLUMNS) - available_columns
        )

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}"
            )

        # Validate record count and timestamps
        query = """
            SELECT
                COUNT(*) AS total_records,
                COUNT(*) FILTER (
                    WHERE tpep_pickup_datetime IS NULL
                ) AS missing_pickup_timestamps,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(
                        tpep_pickup_datetime AS TIMESTAMP
                    ) IS NULL
                ) AS invalid_pickup_timestamps
            FROM read_parquet(?)
        """

        result = con.execute(
            query, [str(file_path)]
        ).fetchone()

        total_records = result[0]
        missing_timestamps = result[1]
        invalid_timestamps = result[2]

        if total_records < MINIMUM_RECORDS:
            raise ValueError(
                f"Record count below minimum: {total_records}"
            )

        if missing_timestamps > 0:
            raise ValueError(
                f"Missing pickup timestamps: {missing_timestamps}"
            )

        if invalid_timestamps > 0:
            raise ValueError(
                f"Invalid pickup timestamps: {invalid_timestamps}"
            )

        validation_result = {
            "file_name": file_name,
            "total_records": total_records,
            "missing_pickup_timestamps": missing_timestamps,
            "invalid_pickup_timestamps": invalid_timestamps,
            "status": "PASSED"
        }

        logger.info("Validation successful: %s", validation_result)

        return validation_result

    finally:
        con.close()
