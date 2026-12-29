import json
import logging
import os
from datetime import datetime, timezone
import requests
from confluent_kafka import Producer

# Configure standard timestamped logging for easier debugging in terminal & Airflow
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# Read config from env vars so the same code works locally and inside Docker
BROKER_URL = os.getenv("KAFKA_BROKER", "localhost:19092")
RAW_TOPIC = "raw_air_quality_telemetry"
DLQ_TOPIC = "aqi_dead_letter"
API_URL = "https://" + "air-quality-api." + "open-meteo.com" + "/v1/air-quality"

# Target urban monitoring coordinates across MMR, Delhi, and Bengaluru
MONITORED_CITIES = [
    {"city": "Mumbai", "state": "Maharashtra", "lat": 19.0760, "lon": 72.8777},
    {"city": "Mira-Bhayandar", "state": "Maharashtra", "lat": 19.2952, "lon": 72.8544},
    {"city": "Thane", "state": "Maharashtra", "lat": 19.2183, "lon": 72.9781},
    {"city": "Navi Mumbai", "state": "Maharashtra", "lat": 19.0330, "lon": 73.0297},
    {"city": "Delhi", "state": "Delhi", "lat": 28.6139, "lon": 77.2090},
    {"city": "Bengaluru", "state": "Karnataka", "lat": 12.9716, "lon": 77.5946},
]


def on_delivery(err, msg):
    # Asynchronous callback triggered once Kafka broker acknowledges or rejects a message
    if err:
        log.error("Delivery failed for %s: %s", msg.key(), err)
    else:
        log.info("Published %s -> %s [partition %d]", msg.key().decode(), msg.topic(), msg.partition())


def fetch_reading(loc: dict) -> dict:
    # Query live pollutant concentrations (ug/m3) in IST timezone
    params = {
        "latitude": loc["lat"],
        "longitude": loc["lon"],
        "current": "pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone,us_aqi",
        "timezone": "Asia/Kolkata",
    }
    resp = requests.get(API_URL, params=params, timeout=10)
    resp.raise_for_status()
    current = resp.json().get("current", {})

    # Flatten API response and attach UTC ingestion audit timestamp
    return {
        "city": loc["city"],
        "state": loc["state"],
        "latitude": loc["lat"],
        "longitude": loc["lon"],
        "measurement_time": current.get("time"),
        "pm2_5": current.get("pm2_5"),
        "pm10": current.get("pm10"),
        "co": current.get("carbon_monoxide"),
        "no2": current.get("nitrogen_dioxide"),
        "so2": current.get("sulphur_dioxide"),
        "o3": current.get("ozone"),
        "reference_us_aqi": current.get("us_aqi"),
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def main():
    producer = Producer({"bootstrap.servers": BROKER_URL})

    for loc in MONITORED_CITIES:
        # Use city name as partition key so all events for a city stay ordered
        key = loc["city"].encode("utf-8")
        try:
            payload = fetch_reading(loc)
            producer.produce(
                RAW_TOPIC,
                key=key,
                value=json.dumps(payload).encode("utf-8"),
                callback=on_delivery,
            )
        except Exception as err:
            # Isolate failed API calls in a dead-letter topic instead of crashing the batch
            log.warning("Routing %s to DLQ due to error: %s", loc["city"], err)
            dlq_payload = {
                "city": loc["city"],
                "error": str(err),
                "failed_at_utc": datetime.now(timezone.utc).isoformat(),
            }
            producer.produce(DLQ_TOPIC, key=key, value=json.dumps(dlq_payload).encode("utf-8"))

    # Block until all queued messages are flushed to the broker
    producer.flush()


if __name__ == "__main__":
    main()
