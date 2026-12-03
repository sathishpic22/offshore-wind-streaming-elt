import gzip
import json
import os
import random
import signal
import sys
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from snowflake.ingest import SimpleIngestManager, StagedFile

TURBINE_IDS = [f"HYWIND-{i:02d}" for i in range(1, 13)]
BATCH_MAX_SECONDS = 10.0

running = True


def shutdown_handler(signum, frame):
    global running
    print("\n[INFO] Stopping streamer after current batch...")
    running = False


signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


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


def load_private_keys(key_path: str) -> tuple[bytes, str]:
    with open(key_path, "rb") as key_file:
        p_key = serialization.load_pem_private_key(
            key_file.read(),
            password=None,
            backend=default_backend(),
        )
    der_bytes = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    pem_str = p_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    return der_bytes, pem_str


def main():
    account = os.environ["SNOWFLAKE_ACCOUNT"]
    user = os.environ["SNOWFLAKE_USER"]
    warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
    database = os.getenv("SNOWFLAKE_DATABASE", "WIND_TELEMETRY_DB")
    schema = "RAW"
    stage = "TURBINE_EVENTS_STAGE"
    pipe = f"{database}.{schema}.TURBINE_TELEMETRY_PIPE"
    key_path = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH", "secrets/rsa_key.p8")

    private_key_der, private_key_pem = load_private_keys(key_path)

    sf_conn = snowflake.connector.connect(
        account=account,
        user=user,
        private_key=private_key_der,
        role="LOADER_ROLE",
        warehouse=warehouse,
        database=database,
        schema=schema,
    )

    host = f"{account.lower().replace('_', '-')}.snowflakecomputing.com"
    ingest_manager = SimpleIngestManager(
        account=account,
        host=host,
        user=user,
        pipe=pipe,
        private_key=private_key_pem,
    )

    print(f"[INFO] Streaming micro-batches directly to {pipe} (Press Ctrl+C to stop)...")
    recent_buffer = []
    batch = []
    batch_start = time.monotonic()

    try:
        while running:
            for turbine_id in TURBINE_IDS:
                batch.append(generate_event(turbine_id, recent_buffer))
            time.sleep(1.0)

            if time.monotonic() - batch_start >= BATCH_MAX_SECONDS:
                ts_label = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
                filename = f"telemetry_{ts_label}_{len(batch)}.ndjson.gz"

                with tempfile.TemporaryDirectory() as tmp_dir:
                    local_path = Path(tmp_dir) / filename
                    with gzip.open(local_path, "wt", encoding="utf-8") as gz_file:
                        for rec in batch:
                            gz_file.write(json.dumps(rec) + "\n")

                    put_sql = f"PUT file://{local_path.as_posix()} @{database}.{schema}.{stage} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
                    with sf_conn.cursor() as cur:
                        cur.execute(put_sql)

                    response = ingest_manager.ingest_files([StagedFile(filename, None)])
                    if response.get("responseCode") == "SUCCESS":
                        print(f"[INFO] Streamed {len(batch)} events -> {filename} (Snowpipe triggered)")
                    else:
                        print(f"[ERROR] Snowpipe rejected batch: {response}", file=sys.stderr)

                batch.clear()
                batch_start = time.monotonic()
    finally:
        sf_conn.close()
        print("[INFO] Streamer closed cleanly.")


if __name__ == "__main__":
    main()