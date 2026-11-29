import gzip
import json
import os
import signal
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import snowflake.connector
from confluent_kafka import Consumer, KafkaError
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from snowflake.ingest import SimpleIngestManager, StagedFile

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "telemetry.turbines")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "snowpipe-live-streamer")

SNOWFLAKE_ACCOUNT = os.environ["SNOWFLAKE_ACCOUNT"]
SNOWFLAKE_USER = os.environ["SNOWFLAKE_USER"]
SNOWFLAKE_PASSWORD = os.environ["SNOWFLAKE_PASSWORD"]
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE", "LOADER_ROLE")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "WIND_TELEMETRY_DB")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "RAW")
SNOWFLAKE_STAGE = os.getenv("SNOWFLAKE_STAGE", "TURBINE_EVENTS_STAGE")
SNOWFLAKE_PIPE = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.TURBINE_TELEMETRY_PIPE"
PRIVATE_KEY_PATH = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH", "/secrets/rsa_key.p8")

BATCH_MAX_RECORDS = int(os.getenv("BATCH_MAX_RECORDS", "500"))
BATCH_MAX_SECONDS = float(os.getenv("BATCH_MAX_SECONDS", "10.0"))

running = True

def shutdown_handler(signum, frame):
    global running
    print("\n[INFO] Shutdown signal received. Finishing current micro-batch...")
    running = False

signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)

def load_private_key_pem(key_path: str) -> str:
    with open(key_path, "rb") as key_file:
        p_key = serialization.load_pem_private_key(
            key_file.read(),
            password=None,
            backend=default_backend(),
        )
    return p_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")

def get_snowflake_connection():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        role=SNOWFLAKE_ROLE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )

def get_snowpipe_manager(private_key_pem: str) -> SimpleIngestManager:
    account_clean = SNOWFLAKE_ACCOUNT.lower().replace("_", "-")
    host = f"{account_clean}.snowflakecomputing.com"
    return SimpleIngestManager(
        account=SNOWFLAKE_ACCOUNT,
        host=host,
        user=SNOWFLAKE_USER,
        pipe=SNOWFLAKE_PIPE,
        private_key=private_key_pem,
    )

def flush_batch_to_snowpipe(records: list[dict], sf_conn, ingest_manager: SimpleIngestManager) -> bool:
    if not records:
        return True

    ts_label = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
    filename = f"telemetry_{ts_label}_{len(records)}.ndjson.gz"

    with tempfile.TemporaryDirectory() as tmp_dir:
        local_path = Path(tmp_dir) / filename
        with gzip.open(local_path, "wt", encoding="utf-8") as gz_file:
            for record in records:
                gz_file.write(json.dumps(record) + "\n")

        put_sql = f"PUT file://{local_path.as_posix()} @{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{SNOWFLAKE_STAGE} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
        with sf_conn.cursor() as cur:
            cur.execute(put_sql)

        staged_file = StagedFile(filename, None)
        response = ingest_manager.ingest_files([staged_file])

        if response.get("responseCode") != "SUCCESS":
            print(f"[ERROR] Snowpipe ingest API rejected batch: {response}", file=sys.stderr)
            return False

        print(f"[INFO] Streamed {len(records)} events -> {filename} (Snowpipe triggered)")
        return True

def main():
    private_key_pem = load_private_key_pem(PRIVATE_KEY_PATH)
    sf_conn = get_snowflake_connection()
    ingest_manager = get_snowpipe_manager(private_key_pem)

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": KAFKA_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])

    print(f"[INFO] Listening to Kafka '{KAFKA_TOPIC}' -> streaming to {SNOWFLAKE_PIPE}...")

    batch: list[dict] = []
    batch_start = time.monotonic()

    try:
        while running:
            msg = consumer.poll(timeout=0.5)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[WARN] Kafka consumer error: {msg.error()}", file=sys.stderr)
                else:
                    payload = json.loads(msg.value().decode("utf-8"))
                    batch.append(payload)

            elapsed = time.monotonic() - batch_start
            if batch and (len(batch) >= BATCH_MAX_RECORDS or elapsed >= BATCH_MAX_SECONDS):
                success = flush_batch_to_snowpipe(batch, sf_conn, ingest_manager)
                if success:
                    consumer.commit(asynchronous=False)
                    batch.clear()
                    batch_start = time.monotonic()
                else:
                    time.sleep(2.0)

        if batch and flush_batch_to_snowpipe(batch, sf_conn, ingest_manager):
            consumer.commit(asynchronous=False)

    finally:
        consumer.close()
        sf_conn.close()
        print("[INFO] Kafka-to-Snowpipe consumer stopped cleanly.")

if __name__ == "__main__":
    main()
