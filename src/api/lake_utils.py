"""lake_utils.py — Parquet data lake query helpers."""
from pyspark.sql import SparkSession

CURATED_PATH = "/tmp/datalake/curated/domain=iot"
CONSUMPTION_PATH = "/tmp/datalake/consumption/use_case=sensor_averages"


def _get_spark():
    return SparkSession.builder \
        .appName("SensorAPI") \
        .master("local[1]") \
        .config("spark.sql.shuffle.partitions", "3") \
        .getOrCreate()


def get_sensor_types():
    try:
        spark = _get_spark()
        df = spark.read.parquet(CURATED_PATH)
        types = [r.sensor_type for r in df.select("sensor_type").distinct().collect()]
        return sorted(types)
    except Exception:
        return ["humidity", "pressure", "temperature"]


def get_statistics(sensor_type: str, days: int = 7):
    try:
        spark = _get_spark()
        df = spark.read.parquet(CONSUMPTION_PATH)
        df.createOrReplaceTempView("sensor_consumption")

        result = spark.sql(f"""
            SELECT *
            FROM sensor_consumption
            WHERE sensor_type = '{sensor_type}'
            ORDER BY sensor_type
            LIMIT {days}
        """)
        return [row.asDict() for row in result.collect()]
    except Exception:
        return []


def get_anomalies(sensor_type: str = None, limit: int = 10):
    try:
        spark = _get_spark()
        df = spark.read.parquet(CURATED_PATH)
        df.createOrReplaceTempView("sensor_curated")

        where = ""
        if sensor_type:
            where = f"WHERE sensor_type = '{sensor_type}'"

        result = spark.sql(f"""
            SELECT sensor_type, value, unit, event_time, source
            FROM sensor_curated
            {where}
              AND is_anomaly = true
            ORDER BY event_time DESC
            LIMIT {limit}
        """)
        return [row.asDict() for row in result.collect()]
    except Exception:
        return []