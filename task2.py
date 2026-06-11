import os
import shutil
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Create a Spark session
spark = (
    SparkSession.builder.appName("RideSharingTask2")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)


# Define the schema for incoming JSON data
schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])

# Read streaming data from socket
stream_host = os.getenv("STREAM_HOST", "localhost")
stream_port = int(os.getenv("STREAM_PORT", "9999"))
raw_stream = (
    spark.readStream.format("socket")
    .option("host", stream_host)
    .option("port", stream_port)
    .load()
)

# Parse JSON data into columns using the defined schema
parsed_stream = (
    raw_stream.select(from_json(col("value"), schema).alias("data"))
    .select("data.*")
)

# Define a function to write each batch to a CSV file
output_dir = os.path.join("outputs", "task_2")
os.makedirs(output_dir, exist_ok=True)

def write_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    aggregated_batch = batch_df.groupBy("driver_id").agg(
        sum("fare_amount").alias("total_fare"),
        avg("distance_km").alias("avg_distance"),
    )
    aggregated_batch.show(truncate=False)

    tmp_dir = os.path.join(output_dir, f".tmp_{batch_id}")
    if os.path.exists(tmp_dir):
        shutil.rmtree(tmp_dir)
    aggregated_batch.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp_dir)
    part_files = [p for p in Path(tmp_dir).iterdir() if p.name.startswith("part-") and p.suffix == ".csv"]
    if part_files:
        target_file = os.path.join(output_dir, f"batch_{batch_id}.csv")
        shutil.move(str(part_files[0]), target_file)
    shutil.rmtree(tmp_dir)

# Use foreachBatch to apply the function to each micro-batch
query = parsed_stream.writeStream.outputMode("append").foreachBatch(write_batch).start()


query.awaitTermination()