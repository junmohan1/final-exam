"""app.py — AeroSense Sensor Data REST API.

Exposes sensor data via Flask REST endpoints.
"""
from flask import Flask, jsonify, request, abort
from datetime import datetime, timezone
from src.api.kafka_utils import get_latest_readings, publish_reading
from src.api.lake_utils import get_statistics, get_sensor_types, get_anomalies

app = Flask(__name__)

API_VERSION = "1.0"
API_PREFIX = "/api/v1"
VALID_SENSORS = {"temperature", "humidity", "pressure"}



# Health Check

@app.route(f"{API_PREFIX}/health")
def health():
    return jsonify({
        "status": "ok",
        "version": API_VERSION,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "aerosense-api",
    }), 200



# GET /api/v1/sensors

@app.route(f"{API_PREFIX}/sensors")
def list_sensors():
    try:
        sensor_types = get_sensor_types()
        return jsonify({
            "status": "success",
            "count": len(sensor_types),
            "data": sensor_types,
        }), 200
    except Exception as exc:
        app.logger.error("list_sensors error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve sensor list.",
        }), 500



# GET /api/v1/sensors/<type>/latest

@app.route(f"{API_PREFIX}/sensors/<sensor_type>/latest")
def latest_reading(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Unknown sensor type '{sensor_type}'. Valid types: {sorted(VALID_SENSORS)}",
        }), 404

    try:
        reading = get_latest_readings(sensor_type, n=1)
        if not reading:
            return jsonify({
                "status": "error",
                "message": f"No readings available for sensor '{sensor_type}'.",
            }), 404
        return jsonify({
            "status": "success",
            "data": reading[0],
        }), 200
    except Exception as exc:
        app.logger.error("latest_reading error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve latest reading.",
        }), 500



# GET /api/v1/sensors/<type>/stats?days=N

@app.route(f"{API_PREFIX}/sensors/<sensor_type>/stats")
def sensor_stats(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Unknown sensor type '{sensor_type}'.",
        }), 404

    try:
        days = int(request.args.get("days", 7))
        if days < 1 or days > 90:
            raise ValueError("days must be between 1 and 90")
    except (ValueError, TypeError) as exc:
        return jsonify({
            "status": "error",
            "message": f"Invalid 'days' parameter: {exc}",
        }), 400

    try:
        stats = get_statistics(sensor_type, days=days)
        return jsonify({
            "status": "success",
            "sensor_type": sensor_type,
            "days": days,
            "count": len(stats),
            "data": stats,
        }), 200
    except Exception as exc:
        app.logger.error("sensor_stats error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve statistics.",
        }), 500



# GET /api/v1/anomalies?sensor=<type>&limit=N

@app.route(f"{API_PREFIX}/anomalies")
def list_anomalies():
    sensor_type = request.args.get("sensor")
    if sensor_type and sensor_type not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Unknown sensor type '{sensor_type}'.",
        }), 404

    try:
        limit = int(request.args.get("limit", 10))
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
    except (ValueError, TypeError) as exc:
        return jsonify({
            "status": "error",
            "message": f"Invalid 'limit' parameter: {exc}",
        }), 400

    try:
        anomalies = get_anomalies(sensor_type=sensor_type, limit=limit)
        return jsonify({
            "status": "success",
            "count": len(anomalies),
            "data": anomalies,
        }), 200
    except Exception as exc:
        app.logger.error("list_anomalies error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve anomalies.",
        }), 500



# POST /api/v1/readings

REQUIRED_FIELDS = {"sensor", "value"}

@app.route(f"{API_PREFIX}/readings", methods=["POST"])
def create_reading():
    body = request.get_json(silent=True)
    if body is None:
        return jsonify({
            "status": "error",
            "message": "Request body must be valid JSON.",
        }), 400

    missing = REQUIRED_FIELDS - set(body.keys())
    if missing:
        return jsonify({
            "status": "error",
            "message": f"Missing required fields: {missing}",
        }), 400

    sensor = body["sensor"]
    if sensor not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Invalid sensor type '{sensor}'.",
        }), 422

    try:
        value = float(body["value"])
    except (ValueError, TypeError):
        return jsonify({
            "status": "error",
            "message": "'value' must be a number.",
        }), 422

    reading = {
        "sensor": sensor,
        "value": value,
        "unit": body.get("unit", ""),
        "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
        "source": body.get("source", "api-v1"),
        "anomaly": False,
    }

    try:
        metadata = publish_reading(reading)
        return jsonify({
            "status": "success",
            "message": "Reading published to Kafka.",
            "data": {
                "reading": reading,
                "partition": metadata["partition"],
                "offset": metadata["offset"],
            },
        }), 201
    except Exception as exc:
        app.logger.error("create_reading error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to publish reading.",
        }), 500



# Global Error Handlers

@app.errorhandler(404)
def not_found(error):
    return jsonify({
        "status": "error", "code": 404,
        "message": "The requested resource was not found.",
    }), 404

@app.errorhandler(405)
def method_not_allowed(error):
    return jsonify({
        "status": "error", "code": 405,
        "message": "HTTP method not allowed for this endpoint.",
    }), 405

@app.errorhandler(500)
def internal_error(error):
    return jsonify({
        "status": "error", "code": 500,
        "message": "An internal server error occurred.",
    }), 500



# Entry Point

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)