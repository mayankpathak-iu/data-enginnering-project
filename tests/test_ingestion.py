import pytest

from src.ingestion import ingest


@pytest.fixture
def ingestion_dirs(tmp_path, monkeypatch):
    source_dir = tmp_path / "source"
    bronze_dir = tmp_path / "bronze"
    source_dir.mkdir()
    monkeypatch.setattr(ingest, "SOURCE_DIR", source_dir)
    monkeypatch.setattr(ingest, "BRONZE_DIR", bronze_dir)
    return source_dir, bronze_dir


def test_source_file_does_not_exist(ingestion_dirs):
    with pytest.raises(FileNotFoundError, match="Source file not found"):
        ingest.ingest_file("missing.parquet")


def test_empty_source_file_is_rejected(ingestion_dirs):
    source_dir, _ = ingestion_dirs
    (source_dir / "empty.parquet").touch()

    with pytest.raises(ValueError, match="Source file is empty"):
        ingest.ingest_file("empty.parquet")


def test_source_is_copied_to_bronze(
    ingestion_dirs, parquet_writer, valid_trip_rows
):
    source_dir, bronze_dir = ingestion_dirs
    source_file = source_dir / "trips.parquet"
    parquet_writer(source_file, valid_trip_rows)

    result = ingest.ingest_file(source_file.name)

    assert result == bronze_dir / source_file.name
    assert result.read_bytes() == source_file.read_bytes()


def test_identical_existing_bronze_file_is_skipped(
    ingestion_dirs, parquet_writer, valid_trip_rows
):
    source_dir, bronze_dir = ingestion_dirs
    source_file = source_dir / "trips.parquet"
    parquet_writer(source_file, valid_trip_rows)
    bronze_dir.mkdir()
    bronze_file = bronze_dir / source_file.name
    bronze_file.write_bytes(source_file.read_bytes())

    result = ingest.ingest_file(source_file.name)

    assert result == bronze_file
    assert bronze_file.read_bytes() == source_file.read_bytes()


def test_different_size_existing_bronze_file_is_not_overwritten(ingestion_dirs):
    source_dir, bronze_dir = ingestion_dirs
    source_file = source_dir / "trips.parquet"
    source_file.write_bytes(b"new source data")
    bronze_dir.mkdir()
    bronze_file = bronze_dir / source_file.name
    bronze_file.write_bytes(b"old")

    with pytest.raises(FileExistsError, match="different size"):
        ingest.ingest_file(source_file.name)

    assert bronze_file.read_bytes() == b"old"
