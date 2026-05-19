from flask import Flask, request, jsonify
from kafka_utils import send_reading
from lake_utils import get_latest_reading, get_daily_stats, get_recent_anomalies
import logging

app = Flask(__name__)

# Allowed sensor types
ALLOWED_SENSORS = {"temperature", "humidity", "pressure"}
# Units mapping
UNITS = {"temperature": "C", "humidity": "%", "pressure": "hPa"}

# Custom error handlers
@app.errorhandler(404)
def not_found(e):
    return jsonify({"error": "Resource not found", "status": 404}), 404

@app.errorhandler(405)
def method_not_allowed(e):
    return jsonify({"error": "Method not allowed", "status": 405}), 405

@app.errorhandler(500)
def internal_error(e):
    app.logger.error(f"Internal error: {e}")
    return jsonify({"error": "Internal server error", "status": 500}), 500

# Helper for consistent success response
def success_response(data, status=200):
    return jsonify({"status": "success", "data": data}), status

# 1. Health check
@app.route("/api/v1/health", methods=["GET"])
def health():
    return success_response({"message": "API is healthy"})

# 2. List sensor types
@app.route("/api/v1/sensors", methods=["GET"])
def list_sensors():
    return success_response({"sensor_types": list(ALLOWED_SENSORS)})

# 3. Latest reading for a sensor type
@app.route("/api/v1/sensors/<string:sensor_type>/latest", methods=["GET"])
def latest_reading(sensor_type):
    if sensor_type not in ALLOWED_SENSORS:
        return jsonify({"error": "Invalid sensor type", "status": 400}), 400
    reading = get_latest_reading(sensor_type)
    if reading is None:
        return jsonify({"error": "No data found for this sensor", "status": 404}), 404
    return success_response(reading)

# 4. Daily stats for a sensor type, with days parameter
@app.route("/api/v1/sensors/<string:sensor_type>/stats", methods=["GET"])
def daily_stats(sensor_type):
    if sensor_type not in ALLOWED_SENSORS:
        return jsonify({"error": "Invalid sensor type", "status": 400}), 400
    days_str = request.args.get("days", "7")
    try:
        days = int(days_str)
        if days < 1 or days > 90:
            raise ValueError
    except ValueError:
        return jsonify({"error": "days must be an integer between 1 and 90", "status": 400}), 400
    stats = get_daily_stats(sensor_type, days)
    return success_response({"sensor_type": sensor_type, "days": days, "stats": stats})

# 5. Recent anomalies, optionally filtered by sensor and limit
@app.route("/api/v1/anomalies", methods=["GET"])
def anomalies():
    sensor = request.args.get("sensor")
    if sensor and sensor not in ALLOWED_SENSORS:
        return jsonify({"error": "Invalid sensor type", "status": 400}), 400
    limit_str = request.args.get("limit", "100")
    try:
        limit = int(limit_str)
        if limit <= 0:
            raise ValueError
    except ValueError:
        return jsonify({"error": "limit must be a positive integer", "status": 400}), 400
    anomaly_list = get_recent_anomalies(sensor, limit)
    return success_response({"anomalies": anomaly_list})

# 6. Publish a reading to Kafka
@app.route("/api/v1/readings", methods=["POST"])
def publish_reading():
    data = request.get_json()
    if not data:
        return jsonify({"error": "Request body must be JSON", "status": 400}), 400
    # Validate required fields
    required = ["sensor_type", "value", "source"]
    for field in required:
        if field not in data:
            return jsonify({"error": f"Missing field: {field}", "status": 400}), 400
    sensor_type = data["sensor_type"]
    if sensor_type not in ALLOWED_SENSORS:
        return jsonify({"error": "Invalid sensor_type", "status": 422}), 422
    value = data["value"]
    try:
        value = float(value)
        # Validate range (optional business validation)
        ranges = {"temperature": (15, 45), "humidity": (30, 95), "pressure": (980, 1040)}
        if not (ranges[sensor_type][0] <= value <= ranges[sensor_type][1]):
            # Out-of-range is allowed but will be flagged as anomaly; not a validation error.
            pass
    except (TypeError, ValueError):
        return jsonify({"error": "value must be a number", "status": 400}), 400
    source = data["source"]
    unit = data.get("unit", UNITS[sensor_type])  # optional, use default if missing
    timestamp = data.get("timestamp")  # optional, will be set server side if None
    try:
        send_reading(sensor_type, value, unit, source, timestamp)
        return jsonify({"status": "success", "message": "Reading published", "data": {"sensor_type": sensor_type, "value": value}}), 201
    except Exception as e:
        app.logger.error(f"Failed to send to Kafka: {e}")
        return jsonify({"error": "Could not publish reading", "status": 500}), 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)