from src.ingestion.ingest import ingest_file

result = ingest_file("yellow_tripdata_2026-01.parquet")

print(f"Ingestion successful: {result}")
