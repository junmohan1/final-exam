"""analytics.py — AeroSense Analytical Queries.

Queries the curated and consumption zones with Spark SQL,
demonstrates partition pruning, and exports CSV results.
"""
import os
import time
from pyspark.sql import SparkSession


# Paths

CURATED_PATH = "/tmp/datalake/curated/domain=iot"
CONSUMPTION_PATH = "/tmp/datalake/consumption/use_case=sensor_averages"
OUTPUT_DIR = "/tmp/outputs/analytics"


# Spark Session

spark = SparkSession.builder \
    .appName("AeroSenseAnalytics") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Register tables
curated = spark.read.parquet(CURATED_PATH)
curated.createOrReplaceTempView("sensor_curated")

consumption = spark.read.parquet(CONSUMPTION_PATH)
consumption.createOrReplaceTempView("sensor_consumption")

os.makedirs(OUTPUT_DIR, exist_ok=True)


# Query 1: Top 5 hours with highest anomaly count

print("=" * 60)
print("Query 1: Top 5 hours with highest anomaly count")
print("=" * 60)

q1 = spark.sql("""
    SELECT year, month, day, hour(event_time) AS hour,
           SUM(CAST(is_anomaly AS INT)) AS anomaly_count
    FROM sensor_curated
    GROUP BY year, month, day, hour(event_time)
    ORDER BY anomaly_count DESC
    LIMIT 5
""")
q1.show()
q1.write.mode("overwrite").csv(f"{OUTPUT_DIR}/q1_top_anomaly_hours", header=True)


# Query 2: Per sensor: mean, min, max, stddev, anomaly rate

print("=" * 60)
print("Query 2: Per sensor type statistics")
print("=" * 60)

q2 = spark.sql("""
    SELECT sensor_type,
           COUNT(*) AS total,
           ROUND(AVG(value), 2) AS avg_value,
           ROUND(MIN(value), 2) AS min_value,
           ROUND(MAX(value), 2) AS max_value,
           ROUND(STDDEV(value), 2) AS stddev_value,
           ROUND(100.0 * SUM(CAST(is_anomaly AS INT)) / COUNT(*), 2) AS anomaly_pct
    FROM sensor_curated
    GROUP BY sensor_type
    ORDER BY sensor_type
""")
q2.show()
q2.write.mode("overwrite").csv(f"{OUTPUT_DIR}/q2_sensor_stats", header=True)


# Query 3: Daily evolution of temperature (mean + anomaly count)

print("=" * 60)
print("Query 3: Daily temperature evolution")
print("=" * 60)

q3 = spark.sql("""
    SELECT year, month, day,
           ROUND(AVG(value), 2) AS avg_temp,
           SUM(CAST(is_anomaly AS INT)) AS anomaly_count
    FROM sensor_curated
    WHERE sensor_type = 'temperature'
    GROUP BY year, month, day
    ORDER BY year, month, day
""")
q3.show()
q3.write.mode("overwrite").csv(f"{OUTPUT_DIR}/q3_temp_daily", header=True)


# Query 4: Partition pruning demonstration

print("=" * 60)
print("Query 4: Partition pruning benchmark")
print("=" * 60)

# Full scan baseline
start = time.time()
spark.sql("SELECT COUNT(*) FROM sensor_curated").collect()
full_time = time.time() - start

# Pruned scan: filter on partition column
start = time.time()
spark.sql("""
    SELECT COUNT(*) FROM sensor_curated
    WHERE sensor_type = 'temperature'
""").collect()
pruned_time = time.time() - start

speedup = full_time / pruned_time if pruned_time > 0 else 0

print(f"Full table scan:      {full_time:.3f}s")
print(f"Pruned (temperature): {pruned_time:.3f}s")
print(f"Speedup factor:       {speedup:.1f}x")

# Save benchmark results
benchmark_df = spark.createDataFrame(
    [("full_scan", full_time), ("pruned_temperature", pruned_time)],
    ["query", "time_seconds"]
)
benchmark_df.write.mode("overwrite").csv(f"{OUTPUT_DIR}/q4_partition_pruning", header=True)


# Done

print("=" * 60)
print(f"All results saved to {OUTPUT_DIR}")
spark.stop()