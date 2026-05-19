"""spark_pipeline.py — AeroSense Spark Structured Streaming Pipeline.

Consumes sensor-events from Kafka, processes events through
Raw -> Curated -> Consumption zones, and writes to the data lake.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, expr, window,
    year, month, dayofmonth, hour, avg, min, max, count, sum
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, BooleanType
)


# Paths and config

LAKE_ROOT = "/tmp/datalake"
RAW_PATH = f"{LAKE_ROOT}/raw/source=kafka/topic=sensor-events"
CURATED_PATH = f"{LAKE_ROOT}/curated/domain=iot"
CONSUMPTION_PATH = f"{LAKE_ROOT}/consumption/use_case=sensor_averages"

CKPT_RAW = "/tmp/spark-checkpoint/raw"
CKPT_CURATED = "/tmp/spark-checkpoint/curated"
CKPT_CONSUMPTION = "/tmp/spark-checkpoint/consumption"

KAFKA_BROKERS = "kafka1:29092,kafka2:29092,kafka3:29092"
TOPIC = "sensor-events"


# Schema

SENSOR_SCHEMA = StructType([
    StructField("sensor", StringType(), False),
    StructField("value", DoubleType(), False),
    StructField("unit", StringType(), True),
    StructField("timestamp", LongType(), False),
    StructField("source", StringType(), True),
    StructField("anomaly", BooleanType(), True),
])


# Spark Session

spark = SparkSession.builder \
    .appName("AeroSensePipeline") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# Read Kafka Stream

print("[1/4] Reading Kafka stream...")
raw_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()


# Parse JSON

print("[2/4] Parsing JSON payload...")
parsed = raw_kafka.select(
    from_json(col("value").cast("string"), SENSOR_SCHEMA).alias("d"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("ingestion_ts"),
).select(
    col("d.sensor").alias("sensor_type"),
    col("d.value"),
    col("d.unit"),
    col("d.timestamp"),
    col("d.source"),
    to_timestamp(expr("d.timestamp / 1000")).alias("event_time"),
    col("kafka_partition"),
    col("kafka_offset"),
    col("ingestion_ts"),
).filter(col("sensor_type").isNotNull()) \
 .filter(col("value").isNotNull())


# Validation & Anomaly Detection

print("[3/4] Validating and detecting anomalies...")
validated = parsed.filter(
    ((col("sensor_type") == "temperature") & col("value").between(-50, 100)) |
    ((col("sensor_type") == "humidity") & col("value").between(0, 100)) |
    ((col("sensor_type") == "pressure") & col("value").between(500, 1100))
).withColumn("is_anomaly",
    ((col("sensor_type") == "temperature") & (col("value") > 35)) |
    ((col("sensor_type") == "humidity") & (col("value") > 90)) |
    ((col("sensor_type") == "pressure") & ((col("value") < 990) | (col("value") > 1030)))
)


# Windowed Aggregation

windowed = validated \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(window(col("event_time"), "5 minutes"), col("sensor_type")) \
    .agg(
        avg("value").alias("avg_value"),
        min("value").alias("min_value"),
        max("value").alias("max_value"),
        count("value").alias("observation_count"),
        sum(col("is_anomaly").cast("int")).alias("anomaly_count"),
    )


# Write: Raw Zone (JSON, partitioned by ingestion time)

raw_for_lake = raw_kafka.select(
    col("value").cast("string").alias("raw_json"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("ingestion_ts"),
    year(col("timestamp")).alias("year"),
    month(col("timestamp")).alias("month"),
    dayofmonth(col("timestamp")).alias("day"),
    hour(col("timestamp")).alias("hour"),
)

query_raw = raw_for_lake.writeStream \
    .outputMode("append") \
    .format("json") \
    .option("path", RAW_PATH) \
    .option("checkpointLocation", CKPT_RAW) \
    .partitionBy("year", "month", "day", "hour") \
    .trigger(processingTime="30 seconds") \
    .start()


# Write: Curated Zone (Parquet + Snappy, partitioned by event time)

curated = validated.select(
    col("sensor_type"), col("value"), col("unit"),
    col("source"), col("is_anomaly"), col("event_time"),
    year("event_time").alias("year"),
    month("event_time").alias("month"),
    dayofmonth("event_time").alias("day"),
)

query_curated = curated.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", CURATED_PATH) \
    .option("checkpointLocation", CKPT_CURATED) \
    .option("compression", "snappy") \
    .partitionBy("sensor_type", "year", "month", "day") \
    .trigger(processingTime="30 seconds") \
    .start()


# Write: Consumption Zone (Parquet, aggregated)

query_consumption = windowed.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", CONSUMPTION_PATH) \
    .option("checkpointLocation", CKPT_CONSUMPTION) \
    .partitionBy("sensor_type") \
    .trigger(processingTime="30 seconds") \
    .start()


# Wait

print("[4/4] Pipeline running. Ctrl+C to stop.")
print(f"  Raw:  {RAW_PATH}")
print(f"  Curated: {CURATED_PATH}")
print(f"  Consumption: {CONSUMPTION_PATH}")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Stopping all queries...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()