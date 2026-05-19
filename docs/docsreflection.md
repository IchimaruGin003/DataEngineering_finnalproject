# Reflection Questions (Simple Answers)

## 1. Pipeline crashes after writing to raw zone but before curated zone. Impact and solution?

If the pipeline crashes after raw zone but before curated zone, the data is still in raw JSON files. No data is lost because raw zone keeps everything. When the pipeline restarts, checkpointing tells Spark to reprocess the same batch from Kafka. The curated zone will be written again (Parquet write is safe, it just adds new files). To prevent this problem, we can use checkpointing properly – we already have separate checkpoint folders for raw/curated and consumption. So the pipeline will recover and finish the work.

## 2. Scaling producer to 50,000 messages per second. First bottlenecks? Fixes?

First bottlenecks would be:

- **Kafka disk and network** – one computer may not handle that many messages. Fix: use faster disks, or run Kafka on multiple machines.
- **Spark pipeline** – running on one machine will be slow. Fix: use more Spark workers (cluster mode), increase memory, and process smaller batches.
- **Data lake writing** – writing many small files to local disk is slow. Fix: use HDFS or cloud storage, and write bigger files by increasing batch time.

Short term: I would increase `maxOffsetsPerTrigger` to handle more messages per batch and add more CPU cores. Long term: move to cloud or distributed cluster.

## 3. Kafka as source of truth vs Parquet data lake. When to use each?

**Kafka good for:** short-term data (days), real-time streaming, many consumers. It is fast but hard to run big SQL queries.
**Parquet good for:** long-term storage (months), big analytics, cheap storage. It is slow for real-time but great for Spark SQL.

**Kafka drawbacks:** expensive to keep data for long, cannot do complex queries.
**Parquet drawbacks:** not real-time, needs separate pipeline to write data.

In our project, Kafka is just a buffer, and the data lake is the permanent source of truth for reports.

## 4. Sensor breaks and emits bad values for 2 hours. How to detect and isolate without deleting?

**Detection:** Our Spark pipeline already has `is_anomaly` flag that marks values outside normal ranges (e.g., temperature >35°C). If a sensor is broken, many of its readings will be flagged as anomalies. We can also check if >50% of readings from that sensor are anomalies in a short time – then we know it is broken.

**Isolation (without deleting):** We do not delete any data. Instead, we can:

- In SQL queries, add `WHERE is_anomaly = false` to ignore bad data.
- Create a separate table or view that excludes that sensor for the bad time period.
- Keep the original data so we can investigate later.

Our `is_anomaly` column makes this easy.

## 5. Adding a new sensor type `co2`. What files to change?

I need to change these files:

1. **`src/producer.py`** – add `"co2"` to the list of sensors, define its range (400-2000 ppm) and anomaly threshold (>1500 ppm).
2. **`src/spark_pipeline.py`** – add a new rule for anomaly detection: if sensor is `co2` and value > 1500, set `is_anomaly = true`. Also add outlier filtering to keep values between 400 and 2000.
3. **`api/app.py`** and **`api/lake_utils.py`** – add `"co2"` to `ALLOWED_SENSORS` so the API accepts it.
4. **`README.md`** – update the list of sensor types in documentation.

No changes needed in Kafka or the data lake structure, because partitioning is based on `sensor_type` and Spark will automatically create new folders for `co2`. The analytics queries will also include `co2` automatically because they group by `sensor_type`.