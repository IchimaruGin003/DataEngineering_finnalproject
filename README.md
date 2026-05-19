# IoT Sensor Data Engineering Platform

## Overview
This project implements an end-to-end data engineering platform for IoT sensor data as required by the final exam (XICS404). The platform ingests sensor readings (temperature, humidity, pressure) from a Kafka topic, processes them with Spark Structured Streaming, writes to a three‑zone data lake (raw, curated, consumption), exposes analytical results via a REST API, and executes SQL queries for reporting.

**Technologies used:** Docker (Kafka 3‑broker cluster), Apache Spark 3.5.8 (PySpark), Kafka Python client, Flask 3.0, Pandas.

## Architecture
Producer (Python) → Kafka (topic: sensor-events, 3 partitions, RF=3)
↓
Spark Structured Streaming
├─ Parse JSON
├─ Validate & detect anomalies
├─ 5‑min window aggregates (watermark 2 min)
└─ Triple write
↓
Data Lake (local /tmp/datalake/)
├─ raw (JSON, partitioned by ingestion time)
├─ curated (Parquet, partitioned by sensor_type/date)
└─ consumption (Parquet, partitioned by sensor_type/year/month)
↓
Analytics (Spark SQL) & REST API (Flask)

## Instructions

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Java 11
- Apache Spark 3.5.8 (with Hadoop 3.3.4) – provided via `spark-submit`

### Installation
1. Clone repository
2. `docker compose up -d`
3. `pip install -r requirements.txt`

### Execution
1. Create Kafka topic: `docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --create --topic sensor-events --partitions 3 --replication-factor 3`
2. Run producer: `python src/producer.py --count 500 --rate 10 --source site-A-rack-12`
3. Run Spark pipeline: `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/spark_pipeline.py`
4. Run analytics: `spark-submit src/analytics.py`
5. Start API: `python api/app.py`
6. Test API: `bash tests/test_curl_commands.sh`

## Technical Choices

### Partitioning strategy for curated zone
We partition by sensor_type, then by year/month/day (event time). This allows fast filtering by sensor and date range (partition pruning). Alternatives like single‑level partitioning or ingestion‑time partitioning would either mix sensors (inefficient for per‑sensor queries) or ignore event time semantics (wrong for windowed aggregates).

### Spark Structured Streaming outputMode
We use append mode for both raw/curated writes and the aggregated consumption zone. Append only adds new rows, which is natural for watermark‑based aggregations and avoids stateful updates. Complete mode would rewrite the entire result table each batch – unnecessary and heavy. Update mode would modify previous windows, but our windows do not change after watermark passes.

### Replication factor and min.insync.replicas
We set replication‑factor=3 and min.insync.replicas=2. This balances durability and availability: the topic can tolerate one broker failure without data loss (ISR >= 2). A lower replication factor (e.g., 1) would risk data loss; min.insync.replicas=1 would allow writes even when only the leader is alive but could lose acks.

### event_time vs ingestion_time
We use event_time (timestamp from the sensor) for windowing and partitioning. This respects the real physical time of measurements, which is crucial for anomaly detection and trend analysis. A 2‑minute watermark handles late‑arriving data (e.g., network delays). Using ingestion_time would break time‑based semantics if data is delayed or replayed.

### End-to-end delivery semantics
We achieve at‑least‑once semantics. Kafka producer uses acks=all and retries=5 to ensure messages are committed to all in‑sync replicas. Spark’s checkpointing and idempotent sinks (Parquet) guarantee that each micro‑batch is processed at least once. Exactly‑once would require transactional sinks and coordination (e.g., WAL + idempotent writes), which we omitted for simplicity but can be added with foreachBatch and additional deduplication.

## Results
![image-20260519105349401](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105349401.png)

![image-20260519105358725](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105358725.png)

![image-20260519105405478](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105405478.png)

![image-20260519105415401](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105415401.png)



![image-20260519105446889](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105446889.png)

![image-20260519105459070](C:\Users\Ichimaru Gin\AppData\Roaming\Typora\typora-user-images\image-20260519105459070.png)



## Limitations and Improvements

- **Checkpoint recovery**: The pipeline recovers from checkpoint, but a crash after raw write but before curated write would lose the curated batch. A transactional sink (e.g., two‑phase commit) would solve this.

- **Scalability**: With 50k msg/s, the single Spark driver and local disk I/O will bottleneck. We would move to a distributed cluster (HDFS or cloud storage) and increase parallelism.

- **API performance**: Currently reads raw JSON files for each request – inefficient for large datasets. We would pre‑aggregate statistics into a dedicated table or use Spark SQL on the curated zone.

- **Monitoring**: No dashboards. Adding Prometheus + Grafana would give real‑time visibility.

- **Exactly‑once**: Implement idempotent writes and use Kafka transactions for end‑to‑end exactly‑once.

  