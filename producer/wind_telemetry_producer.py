import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "telemetry.turbines")
TURBINE_IDS = [f"HYWIND-{i:02d}" for i in range(1, 13)]

running = True

def shutdown_handler(signum, frame):
    global running
    print("\n[INFO] Shutdown signal received. Flushing remaining Kafka messages...")
    running = False

signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)

def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERROR] Message delivery failed: {err}", file=sys.stderr)

def compute_turbine_power_kw(wind_speed_ms: float, rated_kw: float = 8000.0) -> float:
    if wind_speed_ms < 3.0 or wind_speed_ms > 25.0:
        return 0.0
    if wind_speed_ms >= 12.0:
        return round(rated_kw + random.uniform(-45.0, 45.0), 2)
    ratio = (wind_speed_ms - 3.0) / (12.0 - 3.0)
    power = rated_kw * (ratio ** 3)
    return round(max(0.0, power + random.uniform(-30.0, 30.0)), 2)

def generate_event(turbine_id: str, recent_events_buffer: list) -> dict:
    if recent_events_buffer and random.random() < 0.02:
        duplicate = random.choice(recent_events_buffer).copy()
        duplicate["is_replayed_debug"] = True
        return duplicate

    now_utc = datetime.now(timezone.utc)
    if random.random() < 0.03:
        event_ts = now_utc - timedelta(minutes=random.randint(10, 45))
    else:
        event_ts = now_utc

    wind_speed = round(random.triangular(2.0, 26.5, 10.5), 2)
    active_power = compute_turbine_power_kw(wind_speed)

    if random.random() < 0.015:
        gearbox_temp = round(random.uniform(86.0, 98.5), 1)
        status_code = "WARN_THERMAL_HIGH"
    elif wind_speed > 25.0:
        gearbox_temp = round(random.uniform(55.0, 68.0), 1)
        status_code = "STORM_CUTOUT"
    elif active_power == 0.0:
        gearbox_temp = round(random.uniform(38.0, 48.0), 1)
        status_code = "IDLE_LOW_WIND"
    else:
        gearbox_temp = round(random.uniform(58.0, 76.0), 1)
        status_code = "OPERATIONAL"

    event = {
        "event_id": str(uuid.uuid4()),
        "turbine_id": turbine_id,
        "event_timestamp": event_ts.isoformat(),
        "wind_speed_ms": wind_speed,
        "active_power_kw": active_power,
        "rotor_rpm": round((wind_speed / 12.0) * 10.5, 2) if active_power > 0 else 0.0,
        "gearbox_temp_c": gearbox_temp,
        "subsea_cable_temp_c": round(random.uniform(11.5, 19.8), 2),
        "status_code": status_code,
    }

    recent_events_buffer.append(event)
    if len(recent_events_buffer) > 200:
        recent_events_buffer.pop(0)

    return event

def main():
    conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "offshore-wind-scada-simulator",
        "acks": "all",
        "compression.type": "snappy",
        "linger.ms": 50,
    }

    producer = Producer(conf)
    recent_events_buffer = []
    sent_count = 0

    print(f"[INFO] Streaming telemetry to Kafka ({BOOTSTRAP_SERVERS}) -> topic '{TOPIC_NAME}'...")

    while running:
        for turbine_id in TURBINE_IDS:
            event = generate_event(turbine_id, recent_events_buffer)
            producer.produce(
                topic=TOPIC_NAME,
                key=turbine_id.encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_callback,
            )
            sent_count += 1

        producer.poll(0)
        if sent_count % 120 == 0:
            print(f"[INFO] Published {sent_count} telemetry events...")
        time.sleep(1.0)

    producer.flush(timeout=10)
    print(f"[INFO] Clean shutdown complete. Total events published: {sent_count}")

if __name__ == "__main__":
    main()
