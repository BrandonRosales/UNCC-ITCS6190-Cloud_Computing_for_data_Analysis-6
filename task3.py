import os
import shutil
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum, to_timestamp, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# import the necessary libraries.

# Create a Spark session
spark = (
    SparkSession.builder.appName("RideSharingTask3")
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

# Convert timestamp column to TimestampType and add a watermark
stream_with_time = parsed_stream.withColumn("event_time", to_timestamp(col("timestamp"))).withWatermark("event_time", "1 minute")

# Perform windowed aggregation: sum of fare_amount over a 5-minute window sliding by 1 minute
windowed_stream = stream_with_time.groupBy(window(col("event_time"), "5 minutes", "1 minute")).agg(
    sum("fare_amount").alias("total_fare")
)

# Extract window start and end times as separate columns
result_stream = windowed_stream.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("total_fare"),
)

# Define a function to write each batch to a CSV file with column names
output_dir = os.path.join("outputs", "task_3")
os.makedirs(output_dir, exist_ok=True)

def write_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    batch_df.show(truncate=False)

    tmp_dir = os.path.join(output_dir, f".tmp_{batch_id}")
    if os.path.exists(tmp_dir):
        shutil.rmtree(tmp_dir)
    batch_df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp_dir)
    part_files = [p for p in Path(tmp_dir).iterdir() if p.name.startswith("part-") and p.suffix == ".csv"]
    if part_files:
        target_file = os.path.join(output_dir, f"batch_{batch_id}.csv")
        shutil.move(str(part_files[0]), target_file)
    shutil.rmtree(tmp_dir)

# Use foreachBatch to apply the function to each micro-batch
query = result_stream.writeStream.outputMode("update").foreachBatch(write_batch).start()

query.awaitTermination()