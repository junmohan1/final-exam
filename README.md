 AeroSense Data Engineering Platform

 Overview
End-to-end IoT sensor data platform for the Big Data Engineering final exam. Covers: generation -> Kafka ingestion -> Spark processing -> data lake storage -> REST API exposure -> consumption.

Technologies: Apache Kafka 3.7.0 (KRaft, 3 brokers), PySpark 3.5.3 (Structured Streaming), Parquet + Snappy, Flask 3.1.3, Docker Compose.

 Architecture

Producer -> Kafka (3 brokers) -> Spark Streaming -> Raw Zone (JSON) + Curated Zone (Parquet) -> Consumption Zone (aggregates) -> REST API

 Instructions

 Prerequisites
- Docker Desktop 20.10+
- Python 3.9+

 Setup & Execution

```bash
 1. Start Kafka
docker compose up -d

 2. Create virtual environment
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt

 3. Create topic
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 --create --topic sensor-events --partitions 3 --replication-factor 3

 4. Run producer
python src/producer.py --count 200 --rate 50

 5. Install PySpark in container & copy spark pipeline
docker exec -u root kafka1 python3 -m venv /tmp/venv
docker exec -u root kafka1 /tmp/venv/bin/pip install pyspark==3.5.3 -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn
docker exec -u root kafka1 /tmp/venv/bin/pip install flask kafka-python-ng -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn
docker cp src/spark_pipeline.py kafka1:/tmp/spark_pipeline.py
docker exec kafka1 /tmp/venv/bin/python /tmp/spark_pipeline.py

 6. Run analytics queries
docker cp src/analytics.py kafka1:/tmp/analytics.py
docker exec kafka1 /tmp/venv/bin/python /tmp/analytics.py

 7. Copy API to container & run
docker cp api kafka1:/tmp/api
docker exec kafka1 /tmp/venv/bin/python -c "import sys; sys.path.insert(0,'/tmp'); from api.app import app; app.run(host='0.0.0.0',port=5000)"

 8. Test API (inside container)
docker exec kafka1 sh /tmp/test_curl_clean.sh


Technical Choices
Partitioning strategy for the curated zone
Choice: Partition by sensor_type/year/month/day based on event time. 
sensor_type is the outermost partition because it is the most frequent query filter 
("give me all temperature readings"). Event time partitioning aligns with business 
questions about when measurements occurred. 

The raw zone uses ingestion time (year/month/day/hour) for pipeline monitoring; 
the consumption zone is partitioned only by sensor_type because its aggregates are 
time‑windowed and do not require daily partitions.

Alternatives considered: 
- Partitioning curated zone by ingestion time (rejected because business queries 
  ask about measurement time, not server receive time)
- Adding hour granularity to curated zone (rejected because data volume per sensor 
  type per day is small enough for single Parquet file reads)

Spark Structured Streaming outputMode
Choice: append mode for all three sinks. This is the only mode compatible with Parquet and JSON file sinks. update mode is not supported by Parquet (only by console and memory sinks). complete mode would rewrite the entire result table on every trigger, which is unacceptable for unbounded streaming data and incompatible with file sinks.

Replication factor and min.insync.replicas
Choice: Replication factor = 3, min.insync.replicas = 2. This ensures each message exists on at least 2 brokers before the producer considers it acknowledged. A single broker failure cannot cause data loss. The cluster remains writable with 1 broker down and readable with 2 brokers down. This is the standard production configuration recommended by Confluent and the Kafka documentation.

Event time vs ingestion time across zones
Choice: Raw zone uses ingestion time; Curated and Consumption zones use event time. The raw zone answers "when did this data arrive?" for pipeline monitoring and SLA tracking. The curated zone answers "when did this measurement happen?" for business analytics. A gap between the two indicates pipeline latency or backpressure issues.

Delivery semantics
Choice: At-least-once end-to-end. The producer uses acks=all with retries=5, ensuring messages are persisted. Spark Structured Streaming with checkpointing provides exactly-once processing from Kafka to Parquet sinks through offset tracking and idempotent writes. The REST API consumer uses auto_offset_reset=earliest and enable_auto_commit=True, which can produce duplicates on crash recovery. For exactly-once, transactional commits across Kafka offset and downstream writes would be needed.

Results
Analytics Queries
Q1 (Top anomaly hours): All 73 anomalies occurred in 2026-05-19 hour=0 (test data batch)

Q2 (Per sensor stats): pressure anomaly rate 48.19%, temperature 26.74%, humidity 12.35%

Q3 (Temperature daily): avg 31.3 degC, 23 anomalies

Q4 (Partition pruning): 1.3x speedup on 3-sensor dataset; 100-1000x expected at production scale

API Endpoints
All 6 endpoints functional (tested via curl inside container):

GET /health (200)

GET /sensors (200)

GET /sensors/{type}/latest (200)

GET /sensors/{type}/stats?days=N (200, real Parquet data)

GET /anomalies?sensor={type}&limit=N (200, real Parquet data)

POST /readings (201, Kafka write confirmed)

Known limitations
1. API runs inside container: The Flask app requires manual startup inside the Kafka container to access the `/tmp/datalake/` filesystem. In production, the API would run as a separate Docker service with a shared volume mount.
2. Spark session per request: The `lake_utils.py` and `kafka_utils.py` helpers create a new SparkSession on each endpoint call, adding ~5-10 seconds of latency. A production implementation would use a long-lived SparkSession or connection pool.
3. Single-batch test data: All test data falls in one hour window. Production would show multi-day trends.


