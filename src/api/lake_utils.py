from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc
import os

# Initialize Spark once (lazy)
_spark = None

def get_spark():
    global _spark
    if _spark is None:
        _spark = SparkSession.builder \
            .appName("API-DataLakeReader") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()
    return _spark

def get_latest_reading(sensor_type):
    spark = get_spark()
    curated_path = "/tmp/datalake/curated/domain=iot/"
    df = spark.read.parquet(curated_path)
    latest = df.filter(col("sensor_type") == sensor_type) \
               .orderBy(desc("timestamp")) \
               .limit(1) \
               .select("value", "unit", "timestamp", "source", "anomaly", "is_anomaly") \
               .toPandas()
    if latest.empty:
        return None
    return latest.iloc[0].to_dict()

def get_daily_stats(sensor_type, days):
    spark = get_spark()
    curated_path = "/tmp/datalake/curated/domain=iot/"
    df = spark.read.parquet(curated_path).filter(col("sensor_type") == sensor_type)
    # Filter by last N days based on timestamp
    from pyspark.sql.functions import current_date, date_diff, to_date
    df_filtered = df.filter(date_diff(current_date(), to_date(col("timestamp"))) <= days)
    # Compute daily aggregates
    daily_stats = df_filtered.groupBy(to_date("timestamp").alias("date")).agg(
        avg("value").alias("avg_value"),
        min("value").alias("min_value"),
        max("value").alias("max_value"),
        sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count")
    ).orderBy("date")
    return daily_stats.toPandas().to_dict(orient="records")

def get_recent_anomalies(sensor_type, limit):
    spark = get_spark()
    curated_path = "/tmp/datalake/curated/domain=iot/"
    df = spark.read.parquet(curated_path)
    if sensor_type:
        df = df.filter(col("sensor_type") == sensor_type)
    anomalies = df.filter(col("is_anomaly") == True) \
                  .orderBy(desc("timestamp")) \
                  .limit(limit) \
                  .select("sensor_type", "value", "unit", "timestamp", "source") \
                  .toPandas()
    return anomalies.to_dict(orient="records")