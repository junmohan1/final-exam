"""kafka_utils.py — Kafka producer and Parquet-based latest-reading helper."""
from kafka import KafkaProducer
from pyspark.sql import SparkSession
import json

KAFKA_BROKERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "sensor-events"
CURATED_PATH = "/tmp/datalake/curated/domain=iot"


def _get_spark():
    return SparkSession.builder \
        .appName("SensorAPI") \
        .master("local[1]") \
        .config("spark.sql.shuffle.partitions", "3") \
        .getOrCreate()


def get_latest_readings(sensor_type: str, n: int = 1):
    """Return the n most recent records from the Parquet curated zone."""
    try:
        spark = _get_spark()
        df = spark.read.parquet(CURATED_PATH)
        df.createOrReplaceTempView("sensor_curated")

        result = spark.sql(f"""
            SELECT sensor_type AS sensor, value, unit, event_time AS timestamp, source, is_anomaly AS anomaly
            FROM sensor_curated
            WHERE sensor_type = '{sensor_type}'
            ORDER BY event_time DESC
            LIMIT {n}
        """)
        return [row.asDict() for row in result.collect()]
    except Exception as e:
        print(f"Error in get_latest_readings: {e}")
        return []


def publish_reading(reading: dict):
    """Publish a reading dict to Kafka."""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )

    future = producer.send(
        topic=TOPIC,
        key=reading.get("sensor"),
        value=reading,
    )
    metadata = future.get(timeout=10)
    producer.close()

    return {
        "partition": metadata.partition,
        "offset": metadata.offset,
    }