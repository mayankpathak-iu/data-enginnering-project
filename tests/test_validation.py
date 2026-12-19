import pytest

from src.validation import validate


@pytest.fixture
def bronze_dir(tmp_path, monkeypatch):
    directory = tmp_path / "bronze"
    directory.mkdir()
    monkeypatch.setattr(validate, "BRONZE_DIR", directory)
    return directory


def test_valid_parquet_dataset_passes(
    bronze_dir, monkeypatch, parquet_writer, valid_trip_rows
):
    file_name = "valid_trips.parquet"
    parquet_writer(bronze_dir / file_name, valid_trip_rows)
    # Keep the fixture small while exercising all validation checks.
    monkeypatch.setattr(validate, "MINIMUM_RECORDS", len(valid_trip_rows))

    result = validate.validate_file(file_name)

    assert result == {
        "file_name": file_name,
        "total_records": 3,
        "missing_pickup_timestamps": 0,
        "invalid_pickup_timestamps": 0,
        "status": "PASSED",
    }


def test_missing_required_columns_are_detected(
    bronze_dir, parquet_writer, valid_trip_rows
):
    rows_without_fare = [row[:5] + row[6:] for row in valid_trip_rows]
    columns_without_fare = (
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "total_amount",
    )
    parquet_writer(
        bronze_dir / "missing_column.parquet",
        rows_without_fare,
        columns=columns_without_fare,
    )

    with pytest.raises(ValueError, match="Missing required columns"):
        validate.validate_file("missing_column.parquet")


def test_fewer_than_one_million_records_are_rejected(
    bronze_dir, parquet_writer, valid_trip_rows
):
    parquet_writer(bronze_dir / "too_few.parquet", valid_trip_rows[:2])

    with pytest.raises(ValueError, match="Record count below minimum: 2"):
        validate.validate_file("too_few.parquet")


def test_missing_pickup_timestamps_are_detected(
    bronze_dir, monkeypatch, parquet_writer, valid_trip_rows
):
    rows = list(valid_trip_rows)
    rows[0] = (None,) + rows[0][1:]
    parquet_writer(bronze_dir / "missing_pickup.parquet", rows)
    monkeypatch.setattr(validate, "MINIMUM_RECORDS", len(rows))

    with pytest.raises(ValueError, match="Missing pickup timestamps: 1"):
        validate.validate_file("missing_pickup.parquet")


def test_invalid_pickup_timestamps_are_detected(
    bronze_dir, monkeypatch, parquet_writer, valid_trip_rows
):
    rows = list(valid_trip_rows)
    rows[0] = ("not-a-timestamp",) + rows[0][1:]
    parquet_writer(bronze_dir / "invalid_pickup.parquet", rows)
    monkeypatch.setattr(validate, "MINIMUM_RECORDS", len(rows))

    with pytest.raises(ValueError, match="Invalid pickup timestamps: 1"):
        validate.validate_file("invalid_pickup.parquet")
