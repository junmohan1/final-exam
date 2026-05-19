Reflection Questions

Q1: Pipeline crash after raw zone write but before curated zone write — impact and prevention

Impact: The raw zone contains the original JSON payload (immutable, append-only), so no data is permanently lost. The curated and consumption zones are simply missing the records from the incomplete micro-batch. On restart, Spark's checkpointing mechanism reads the last committed Kafka offsets. Since the curated zone write never completed, those offsets were not committed. Spark will re-read and re-process the affected records from Kafka, writing them to curated and consumption zones. This provides exactly-once semantics at the sink level: records are never duplicated in the curated zone because Spark atomically commits both the output files and the offsets together.

Checkpoint strategy: Each sink has an independent checkpoint directory (`/tmp/spark-checkpoint/raw`, `/tmp/spark-checkpoint/curated`, `/tmp/spark-checkpoint/consumption`). The checkpoint stores the Kafka source offsets and the sink commit log. If the curated zone write fails, its checkpoint retains the last successful offset. On restart, Spark resumes from that offset, re-processing only the uncommitted data. The raw zone checkpoint is unaffected because its write succeeded and its offsets were committed independently.



Q2: Scaling to 50,000 messages/second — bottlenecks and fixes

First bottleneck: Kafka producer throughput. A single Python producer with `linger_ms=10` and `batch_size=32768` can achieve ~10,000-50,000 messages/second depending on message size. At 50,000/s with 200-byte messages, the producer would saturate. Fix: Increase `batch_size` to 131072 (128 KB) and `linger_ms` to 20-50. Use multiple producer instances with `--source` identifying each instance.

Second bottleneck: Spark micro-batch processing. With `trigger(processingTime="30 seconds")`, each micro-batch processes ~1.5 million records. The current `local[]` mode uses a single machine. Fix: Deploy Spark on a cluster (YARN/Kubernetes) with at least 4-8 executors. Reduce trigger interval to 5-10 seconds for lower latency. Increase `spark.sql.shuffle.partitions` to match the executor count.

Third bottleneck: Parquet file writes. Writing many small Parquet files per micro-batch creates metadata overhead. Fix: Use `coalesce()` before writes to control file count. Implement a periodic compaction job to merge small files.



Q3: Kafka vs Parquet data lake as source of truth — comparison

Kafka as source of truth:
- Advantages: Real-time access to latest data, natural ordering by offset, configurable retention (time or size), replay capability from any offset.
- Drawbacks: Not designed for analytical queries (no column pruning, no predicate pushdown). Reading historical data requires scanning all messages sequentially. Storage cost is higher (no columnar compression). Retention is finite; old data is deleted.
- Best for: Real-time dashboards, alerting, operational monitoring, data that is primarily accessed within minutes to days.

Parquet data lake as source of truth:
- Advantages: Columnar storage with compression (5-10x smaller than JSON), predicate pushdown via row group statistics, partition pruning, SQL query support (Spark, Hive, Athena, Presto). Infinite retention at low cost (object storage). Schema evolution support.
- Drawbacks: Not real-time (batch-oriented reads). Requires ETL/ELT pipeline to populate. Higher latency for latest data (micro-batch or batch).
- Best for: Historical analysis, regulatory compliance, data science, BI reporting, any query spanning days to years.

Recommendation: Kafka is the source of truth for operational data (minutes to days); the Parquet data lake is the source of truth for analytical data (days to years). Both complement each other in the Kappa architecture.



Q4: Sensor emitting aberrant values for 2 hours — detection and isolation

Detection: The pipeline detects aberrant values through the `is_anomaly` column in `spark_pipeline.py`. Three rules are applied:
- temperature > 35 degC
- humidity > 90%
- pressure < 990 hPa or > 1030 hPa

The `anomalies` API endpoint (`GET /api/v1/anomalies?sensor=temperature&limit=100`) returns recent anomalous readings. The consumption zone's windowed aggregation tracks `anomaly_count` per 5-minute window and sensor type. A sudden spike in `anomaly_count` triggers operational investigation.

Isolation without deletion:
1. The `is_anomaly` flag is stored as a boolean column in the curated zone. Aberrant records are never deleted—they remain in the raw zone (immutable JSON) and curated zone with their anomaly flag set to true.
2. To exclude aberrant data from analysis, add `WHERE is_anomaly = false` to queries. The raw data is preserved for root cause analysis.
3. A quarantine pattern could be added: write records with `is_anomaly = true` to a separate `quarantine/` directory in the data lake, keeping the main curated zone clean while preserving aberrant records for investigation.



Q5: Adding a new sensor type `co2` — required changes

Files to modify:

1. `src/producer.py` — Add `"co2"` to `SENSOR_TYPES` list, add realistic ranges (e.g., 400-2000 ppm) to `REALISTIC_RANGES` and anomaly ranges to `ANOMALY_RANGES`, add `"co2": "ppm"` to `UNITS`.

2. `src/spark_pipeline.py` — Add validation rule for co2 in the `validated` filter (e.g., `co2.between(300, 5000)`). Add anomaly detection rule (e.g., `co2 > 2000`).

3. `api/app.py` — Add `"co2"` to `VALID_SENSORS` set.

4. `api/lake_utils.py` — No changes needed (uses dynamic `sensor_type` parameter).

5. `api/kafka_utils.py` — No changes needed (uses dynamic `sensor_type` parameter).

6. `src/analytics.py` — No changes needed (queries use `WHERE sensor_type = ...` dynamically).

7. `docs/architecture.md` — Update sensor types list.

Total: 3 code files + 1 documentation file.