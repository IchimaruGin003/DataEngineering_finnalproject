#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("SensorDataPipeline") \
    .getOrCreate()

# 定义 JSON schema
schema = StructType([
    StructField("sensor", StringType()),
    StructField("value", DoubleType()),
    StructField("unit", StringType()),
    StructField("timestamp", LongType()),   # 毫秒时间戳
    StructField("source", StringType()),
    StructField("anomaly", BooleanType())
])

# 从 Kafka 读取
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sensor-events") \
    .option("startingOffsets", "latest") \
    .load()

# 解析 JSON
parsed = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 添加事件时间戳列（转换为 timestamp 类型）
parsed = parsed.withColumn("event_ts", (col("timestamp") / 1000).cast("timestamp"))

# 添加独立异常检测标志（考试规则）
parsed = parsed.withColumn("is_anomaly",
    when((col("sensor") == "temperature") & (col("value") > 35), True)
    .when((col("sensor") == "humidity") & (col("value") > 90), True)
    .when((col("sensor") == "pressure") & ((col("value") < 990) | (col("value") > 1030)), True)
    .otherwise(False)
)

# 添加分区列（基于事件时间）
parsed = parsed.withColumn("year", year(col("event_ts"))) \
               .withColumn("month", month(col("event_ts"))) \
               .withColumn("day", dayofmonth(col("event_ts"))) \
               .withColumn("hour", hour(col("event_ts")))

# 为 raw zone 保留原始 JSON 字符串
kafka_df = kafka_df.withColumn("raw_json", col("value").cast("string"))

# 定义写入 raw 和 curated 的函数
def write_raw_curated(batch_df, epoch_id):
    # Raw zone: 原始 JSON 字符串，按 ingestion 时间分区（使用 processing_time）
    if batch_df.count() > 0:
        # 获取当前处理时间
        batch_df.withColumn("proc_year", year(current_timestamp())) \
                .withColumn("proc_month", month(current_timestamp())) \
                .withColumn("proc_day", dayofmonth(current_timestamp())) \
                .withColumn("proc_hour", hour(current_timestamp())) \
                .select("raw_json") \
                .write \
                .mode("append") \
                .format("text") \
                .partitionBy("proc_year", "proc_month", "proc_day", "proc_hour") \
                .save("/tmp/datalake/raw/source=kafka/topic=sensor-events")
        
        # Curated zone: 清洗后的 Parquet，按 sensor_type/event_date 分区
        batch_df.select(
            col("value"), col("unit"), col("event_ts").alias("timestamp"),
            col("source"), col("anomaly"), col("is_anomaly"),
            col("sensor").alias("sensor_type"),
            col("year"), col("month"), col("day")
        ).write \
            .mode("append") \
            .format("parquet") \
            .option("compression", "snappy") \
            .partitionBy("sensor_type", "year", "month", "day") \
            .save("/tmp/datalake/curated/domain=iot")

# 流式写入 raw + curated
query_raw_curated = parsed.select("*", kafka_df["raw_json"]) \
    .writeStream \
    .foreachBatch(write_raw_curated) \
    .option("checkpointLocation", "./checkpoints/raw_curated") \
    .trigger(processingTime="10 seconds") \
    .start()

# 窗口聚合：5分钟窗口，2分钟 watermark
windowed = parsed.withWatermark("event_ts", "2 minutes") \
    .groupBy(
        window(col("event_ts"), "5 minutes"),
        col("sensor").alias("sensor_type")
    ) \
    .agg(
        mean("value").alias("mean_value"),
        min("value").alias("min_value"),
        max("value").alias("max_value"),
        count("*").alias("obs_count"),
        sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count")
    ) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("sensor_type"),
        col("mean_value"), col("min_value"), col("max_value"),
        col("obs_count"), col("anomaly_count")
    ) \
    .withColumn("year", year(col("window_start"))) \
    .withColumn("month", month(col("window_start")))

# 写入 consumption zone
query_consumption = windowed.writeStream \
    .format("parquet") \
    .option("compression", "snappy") \
    .option("path", "/tmp/datalake/consumption/use_case=sensor_averages") \
    .partitionBy("sensor_type", "year", "month") \
    .option("checkpointLocation", "./checkpoints/consumption") \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start()

query_raw_curated.awaitTermination()
query_consumption.awaitTermination()