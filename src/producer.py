import argparse
import json
import random
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

#1. 传感器配置（考试指定范围）
SENSOR_CONFIG = {
    "temperature": {"min": 15.0, "max": 45.0, "unit": "C", "anomaly_thresh": 35.0},
    "humidity": {"min": 30.0, "max": 95.0, "unit": "%", "anomaly_thresh": 90.0},
    "pressure": {"min": 980.0, "max": 1040.0, "unit": "hPa", "anomaly_thresh": (990.0, 1030.0)}
}
SENSOR_TYPES = list(SENSOR_CONFIG.keys())
ANOMALY_RATIO = 0.1  # 10%异常值（考试要求）

# 2. Kafka生产者配置
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
PRODUCER_CONFIG = {
    "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",  # 考试要求
    "retries": 5,  # 考试要求
    "max_in_flight_requests_per_connection": 1,  # 考试要求
    "linger_ms": 5,  # 合理吞吐量配置
    "batch_size": 16384,  # 合理吞吐量配置
    "value_serializer": lambda v: json.dumps(v).encode("utf-8"),
    "key_serializer": lambda k: k.encode("utf-8")  # key为传感器类型（考试要求）
}

#3. 生成传感器数据
def generate_sensor_data(sensor_type: str, source: str) -> dict:
    config = SENSOR_CONFIG[sensor_type]
    # 生成正常值
    value = random.uniform(config["min"], config["max"])
    # 10%概率生成异常值
    is_anomaly = random.random() < ANOMALY_RATIO
    if is_anomaly:
        if sensor_type == "pressure":
            # 压力异常：<990 或 >1030
            value = random.uniform(config["min"], config["anomaly_thresh"][0]) if random.random() < 0.5 else random.uniform(config["anomaly_thresh"][1], config["max"])
        else:
            # 温度/湿度异常：超过阈值
            value = random.uniform(config["anomaly_thresh"], config["max"])
    
    # 严格匹配考试JSON schema
    return {
        "sensor": sensor_type,
        "value": round(value, 2),
        "unit": config["unit"],
        "timestamp": int(time.time() * 1000),  # 毫秒级时间戳
        "source": source,
        "anomaly": is_anomaly
    }

#4. 主函数：发送数据到Kafka
def main():
    # 解析命令行参数（考试要求：--count --rate --source）
    parser = argparse.ArgumentParser(description="IoT Sensor Data Producer for Kafka")
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce")
    parser.add_argument("--rate", type=int, default=10, help="Events per second")
    parser.add_argument("--source", type=str, default="site-A-rack-12", help="Sensor source site")
    args = parser.parse_args()

    # 初始化生产者
    producer = KafkaProducer(**PRODUCER_CONFIG)
    print(f"Producer started | Target: sensor-events | Count: {args.count} | Rate: {args.rate}/s")

    # 发送数据
    try:
        for i in range(args.count):
            # 随机选择传感器类型
            sensor_type = random.choice(SENSOR_TYPES)
            # 生成数据
            data = generate_sensor_data(sensor_type, args.source)
            # 发送：key=sensor_type，value=JSON数据
            future = producer.send(topic="sensor-events", key=sensor_type, value=data)
            # 同步确认发送结果
            future.get(timeout=10)
            # 控制发送速率
            time.sleep(1 / args.rate)
            # 进度打印
            if (i + 1) % 20 == 0:
                print(f"Sent {i+1}/{args.count} events")
    except KafkaError as e:
        print(f"Kafka Error: {e}")
    finally:
        producer.flush()  # 考试要求：退出前flush
        producer.close()
        print("Producer stopped gracefully")

if __name__ == "__main__":
    main()