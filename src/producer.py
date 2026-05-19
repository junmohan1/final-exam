"""producer.py — Aerospense IoT Sensor Event Producer.

Generates temperature, humidity, and pressure readings with realistic
random values and publishes them to the sensor-events Kafka topic.

Usage:
    python src/producer.py --count 200 --rate 10 --source site-A-rack-12
"""
import argparse
import json
import random
import time
import sys
from datetime import datetime, timezone
from kafka import KafkaProducer


# Constants

SENSOR_TYPES = ["temperature", "humidity", "pressure"]

REALISTIC_RANGES = {
    "temperature": (15.0, 45.0),
    "humidity": (30.0, 95.0),
    "pressure": (980.0, 1040.0),
}

ANOMALY_RANGES = {
    "temperature": (50.0, 80.0),
    "humidity": (96.0, 100.0),
    "pressure": (900.0, 970.0),
}

UNITS = {
    "temperature": "C",
    "humidity": "%",
    "pressure": "hPa",
}

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
TOPIC = "sensor-events"



# Argument parsing

def parse_args():
    parser = argparse.ArgumentParser(
        description="AeroSense IoT sensor event producer"
    )
    parser.add_argument(
        "--count", type=int, default=200,
        help="Number of events to produce (default: 200)"
    )
    parser.add_argument(
        "--rate", type=float, default=10.0,
        help="Events per second (default: 10)"
    )
    parser.add_argument(
        "--source", type=str, default="site-A-rack-12",
        help="Source identifier (default: site-A-rack-12)"
    )
    return parser.parse_args()



# Producer factory

def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        linger_ms=10,
        batch_size=32768,
    )



# Message generation

def generate_reading(source: str) -> dict:
    sensor_type = random.choice(SENSOR_TYPES)
    is_anomaly = random.random() < 0.1  # 10% anomaly rate

    if is_anomaly:
        lo, hi = ANOMALY_RANGES[sensor_type]
    else:
        lo, hi = REALISTIC_RANGES[sensor_type]

    value = round(random.uniform(lo, hi), 2)
    unit = UNITS[sensor_type]
    timestamp = int(datetime.now(timezone.utc).timestamp() * 1000)

    return {
        "sensor": sensor_type,
        "value": value,
        "unit": unit,
        "timestamp": timestamp,
        "source": source,
        "anomaly": is_anomaly,
    }



# Main

def main():
    args = parse_args()
    producer = create_producer()
    delay = 1.0 / args.rate

    print(f"Producer started: count={args.count}, rate={args.rate}/s, "
          f"source={args.source}")
    print(f"Sending to topic '{TOPIC}' on {BOOTSTRAP_SERVERS}")

    try:
        for i in range(args.count):
            reading = generate_reading(args.source)
            future = producer.send(
                topic=TOPIC,
                key=reading["sensor"],
                value=reading,
            )
            metadata = future.get(timeout=10)
            print(
                f"[{i+1:4d}/{args.count}] "
                f"partition={metadata.partition} offset={metadata.offset:5d} "
                f"sensor={reading['sensor']:12s} value={reading['value']:7.2f} "
                f"{'⚠ ANOMALY' if reading['anomaly'] else ''}"
            )
            time.sleep(delay)

    except KeyboardInterrupt:
        print("\nInterrupted by user.")
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        producer.flush()
        producer.close()
        print(f"Producer closed. {args.count} events sent.")


if __name__ == "__main__":
    main()