"""
Flask REST API for the AeroSense IoT data platform.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

from flask import Flask, jsonify, request

from kafka_utils import latest_reading, publish_reading, recent_anomalies
from lake_utils import daily_stats, list_sensor_types


API_PREFIX = "/api/v1"
VALID_SENSORS = {"temperature", "humidity", "pressure"}
UNITS = {"temperature": "C", "humidity": "%", "pressure": "hPa"}

app = Flask(__name__)
app.logger.setLevel(logging.INFO)


def response(status: str, data=None, message: str | None = None, code: int = 200):
    body = {"status": status}
    if message is not None:
        body["message"] = message
    if data is not None:
        body["data"] = data
    return jsonify(body), code


def parse_int_parameter(name: str, default: int, minimum: int, maximum: int) -> tuple[int | None, tuple | None]:
    raw = request.args.get(name, str(default))
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None, response("error", message=f"Query parameter '{name}' must be an integer.", code=400)
    if value < minimum or value > maximum:
        return None, response("error", message=f"Query parameter '{name}' must be between {minimum} and {maximum}.", code=400)
    return value, None


def detected_anomaly(sensor: str, value: float) -> bool:
    return (
        (sensor == "temperature" and value > 35.0)
        or (sensor == "humidity" and value > 90.0)
        or (sensor == "pressure" and (value < 990.0 or value > 1030.0))
    )


@app.get(f"{API_PREFIX}/health")
def health():
    return response(
        "success",
        data={
            "service": "aerosense-api",
            "version": "1.0",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    )


@app.get(f"{API_PREFIX}/sensors")
def sensors():
    try:
        sensors_from_lake = list_sensor_types()
    except Exception as exc:
        app.logger.exception("Failed to load sensor list: %s", exc)
        return response("error", message="Failed to load sensor list from data lake.", code=500)

    data = sensors_from_lake or sorted(VALID_SENSORS)
    return response("success", data={"count": len(data), "items": data})


@app.get(f"{API_PREFIX}/sensors/<sensor_type>/latest")
def latest(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return response("error", message=f"Unknown sensor type '{sensor_type}'.", code=404)

    try:
        reading = latest_reading(sensor_type)
    except Exception as exc:
        app.logger.exception("Failed to read latest Kafka message: %s", exc)
        return response("error", message="Failed to read from Kafka.", code=500)

    if reading is None:
        return response("error", message=f"No Kafka reading found for sensor '{sensor_type}'.", code=404)
    return response("success", data=reading)


@app.get(f"{API_PREFIX}/sensors/<sensor_type>/stats")
def stats(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return response("error", message=f"Unknown sensor type '{sensor_type}'.", code=404)

    days, error = parse_int_parameter("days", default=7, minimum=1, maximum=90)
    if error:
        return error

    try:
        records = daily_stats(sensor_type, days)
    except Exception as exc:
        app.logger.exception("Failed to read statistics from data lake: %s", exc)
        return response("error", message="Failed to read statistics from the data lake.", code=500)

    if not records:
        return response("error", message=f"No statistics found for sensor '{sensor_type}'.", code=404)
    return response("success", data={"sensor_type": sensor_type, "days": days, "items": records})


@app.get(f"{API_PREFIX}/anomalies")
def anomalies():
    sensor_type = request.args.get("sensor")
    if sensor_type and sensor_type not in VALID_SENSORS:
        return response("error", message=f"Unknown sensor type '{sensor_type}'.", code=400)

    limit, error = parse_int_parameter("limit", default=20, minimum=1, maximum=200)
    if error:
        return error

    try:
        items = recent_anomalies(sensor_type=sensor_type, limit=limit)
    except Exception as exc:
        app.logger.exception("Failed to read anomalies from Kafka: %s", exc)
        return response("error", message="Failed to read anomalies from Kafka.", code=500)

    return response("success", data={"count": len(items), "items": items})


@app.post(f"{API_PREFIX}/readings")
def create_reading():
    body = request.get_json(silent=True)
    if body is None:
        return response("error", message="Request body must be valid JSON.", code=400)

    missing = {"sensor", "value"} - set(body)
    if missing:
        return response("error", message=f"Missing required fields: {sorted(missing)}.", code=400)

    sensor = body.get("sensor")
    if sensor not in VALID_SENSORS:
        return response("error", message=f"Invalid sensor type '{sensor}'.", code=422)

    try:
        value = float(body.get("value"))
    except (TypeError, ValueError):
        return response("error", message="'value' must be numeric.", code=422)

    source = str(body.get("source", "api-client")).strip()
    if not source:
        return response("error", message="'source' must not be empty.", code=422)

    reading = {
        "sensor": sensor,
        "value": round(value, 2),
        "unit": body.get("unit", UNITS[sensor]),
        "timestamp": int(body.get("timestamp", time.time() * 1000)),
        "source": source,
        "anomaly": detected_anomaly(sensor, value),
    }

    try:
        metadata = publish_reading(reading)
    except Exception as exc:
        app.logger.exception("Failed to publish Kafka reading: %s", exc)
        return response("error", message="Failed to publish reading to Kafka.", code=500)

    return response("success", data={"reading": reading, "kafka": metadata}, code=201)


@app.errorhandler(404)
def not_found(error):
    del error
    return response("error", message="The requested resource was not found.", code=404)


@app.errorhandler(405)
def method_not_allowed(error):
    del error
    return response("error", message="HTTP method not allowed for this endpoint.", code=405)


@app.errorhandler(500)
def internal_error(error):
    app.logger.exception("Unhandled server error: %s", error)
    return response("error", message="An internal server error occurred.", code=500)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)

