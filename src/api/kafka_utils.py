from kafka import KafkaProducer
import json
from datetime import datetime

def get_kafka_producer():
    return KafkaProducer(
        bootstrap_servers='localhost:9092',
        acks='all',
        retries=5,
        max_in_flight_requests_per_connection=1,
        key_serializer=lambda k: k.encode('utf-8'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def send_reading(sensor_type, value, unit, source, timestamp=None):
    if timestamp is None:
        timestamp = datetime.now().isoformat()
    # Determine anomaly flag based on same rule as producer (optional)
    anomaly = False
    if sensor_type == 'temperature' and value > 35:
        anomaly = True
    elif sensor_type == 'humidity' and value > 90:
        anomaly = True
    elif sensor_type == 'pressure' and (value < 990 or value > 1030):
        anomaly = True
    message = {
        'sensor': sensor_type,
        'value': value,
        'unit': unit,
        'timestamp': timestamp,
        'source': source,
        'anomaly': anomaly
    }
    producer = get_kafka_producer()
    future = producer.send('sensor-events', key=sensor_type, value=message)
    producer.flush()
    producer.close()
    return future.get()