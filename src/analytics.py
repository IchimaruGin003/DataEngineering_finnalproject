#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import time
import os

spark = SparkSession.builder \
    .appName("SensorAnalytics") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

CURATED_PATH = "file:///E:/tmp/datalake/curated/domain=iot"
OUTPUT_DIR = "outputs/analytics"
os.makedirs(OUTPUT_DIR, exist_ok=True)

print("Reading curated data...")
df = spark.read.parquet(CURATED_PATH)
df.createOrReplaceTempView("sensor_readings")

# 查询1: 异常最多的前5小时
print("\n=== Query 1: Top 5 hours with highest anomalies ===")
q1 = """
    SELECT 
        date_trunc('hour', timestamp) as hour,
        COUNT(*) as anomaly_count
    FROM sensor_readings
    WHERE is_anomaly = true
    GROUP BY hour
    ORDER BY anomaly_count DESC
    LIMIT 5
"""
df1 = spark.sql(q1)
df1.show()
df1.write.csv(f"{OUTPUT_DIR}/query1.csv", header=True, mode="overwrite")

# 查询2: 每个传感器的全局统计
print("\n=== Query 2: Global statistics per sensor ===")
q2 = """
    SELECT 
        sensor_type,
        AVG(value) as mean_value,
        MIN(value) as min_value,
        MAX(value) as max_value,
        STDDEV(value) as stddev_value,
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as anomaly_rate_percent
    FROM sensor_readings
    GROUP BY sensor_type
"""
df2 = spark.sql(q2)
df2.show()
df2.write.csv(f"{OUTPUT_DIR}/query2.csv", header=True, mode="overwrite")

# 查询3: 温度传感器的每日演化
print("\n=== Query 3: Daily evolution for temperature sensor ===")
q3 = """
    SELECT 
        DATE(timestamp) as day,
        AVG(value) as mean_temp,
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) as anomaly_count
    FROM sensor_readings
    WHERE sensor_type = 'temperature'
    GROUP BY day
    ORDER BY day
"""
df3 = spark.sql(q3)
df3.show()
df3.write.csv(f"{OUTPUT_DIR}/query3.csv", header=True, mode="overwrite")

# 查询4: 分区裁剪演示
print("\n=== Query 4: Partition pruning demonstration ===")
# 获取一个分区
part_row = spark.sql("SELECT DISTINCT year, month, day FROM sensor_readings LIMIT 1").collect()[0]
y, m, d = part_row["year"], part_row["month"], part_row["day"]

start = time.time()
count_all = spark.sql("SELECT COUNT(*) FROM sensor_readings").collect()[0][0]
t_all = time.time() - start

start = time.time()
count_part = spark.sql(f"SELECT COUNT(*) FROM sensor_readings WHERE year={y} AND month={m} AND day={d}").collect()[0][0]
t_part = time.time() - start

speedup = t_all / t_part if t_part > 0 else 0
print(f"Count all: {count_all}, time: {t_all:.3f}s")
print(f"Count filtered (year={y},month={m},day={d}): {count_part}, time: {t_part:.3f}s")
print(f"Speedup: {speedup:.2f}x")
with open(f"{OUTPUT_DIR}/query4.txt", "w") as f:
    f.write(f"All: {count_all} ({t_all:.3f}s)\nFiltered: {count_part} ({t_part:.3f}s)\nSpeedup: {speedup:.2f}x\n")

spark.stop()