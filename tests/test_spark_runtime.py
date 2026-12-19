from pyspark.sql import Row
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType


def test_spark_processes_and_round_trips_synthetic_data(spark_session, tmp_path):
    schema = StructType(
        [
            StructField("pickup_zone_id", IntegerType(), nullable=True),
            StructField("trip_distance", DoubleType(), nullable=True),
        ]
    )
    rows = [
        Row(pickup_zone_id=100, trip_distance=1.5),
        Row(pickup_zone_id=100, trip_distance=2.5),
        Row(pickup_zone_id=200, trip_distance=3.0),
    ]
    trips = spark_session.createDataFrame(rows, schema=schema)

    totals = {
        row.pickup_zone_id: row.total_distance
        for row in trips.groupBy("pickup_zone_id")
        .sum("trip_distance")
        .withColumnRenamed("sum(trip_distance)", "total_distance")
        .collect()
    }
    assert totals == {100: 4.0, 200: 3.0}

    output_path = tmp_path / "synthetic_trips_parquet"
    trips.write.parquet(str(output_path))
    reloaded = spark_session.read.parquet(str(output_path))

    assert reloaded.count() == 3
    assert reloaded.schema == schema
