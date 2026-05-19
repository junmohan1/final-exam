# Architecture Document

## Pipeline Flow
1. **producer.py** generates realistic sensor readings (temperature/humidity/pressure) with 10% anomaly injection rate.
2. Events are published to **Kafka topic sensor-events** (3 partitions, RF=3) keyed by sensor type.
3. **spark_pipeline.py** (Structured Streaming) reads from Kafka and writes to three data lake zones:
   - Raw: JSON, partitioned by ingestion time (year/month/day/hour)
   - Curated: Parquet+Snappy, partitioned by sensor_type/year/month/day (event time)
   - Consumption: Parquet, windowed 5-min aggregates, partitioned by sensor_type
4. **analytics.py** runs Spark SQL on the curated zone with partition pruning.
5. **REST API** (Flask) exposes 6 endpoints reading from Kafka and the Parquet data lake.

## Component Details
- **Kafka:** 3 brokers in KRaft mode, no ZooKeeper dependency
- **Spark:** Local mode (local[*]), checkpointing enabled for all 3 sinks
- **Data Lake:** Hive-style partitioning on local filesystem (/tmp/datalake)
- **API:** Flask 3.1.3, runs inside Kafka container for data lake filesystem access