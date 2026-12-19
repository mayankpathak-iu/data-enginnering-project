from src.validation.validate import validate_file

result = validate_file("yellow_tripdata_2026-01.parquet")

print("\nValidation Summary")
print("------------------")

for key, value in result.items():
    print(f"{key}: {value}")