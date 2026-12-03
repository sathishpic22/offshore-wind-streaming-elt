# Offshore Wind Real-Time Streaming ELT Pipeline (Snowflake + Snowpipe + dbt Core)

End-to-end streaming data engineering pipeline simulating 12 North Sea floating wind turbines (`HYWIND-01` to `HYWIND-12`), ingesting compressed micro-batches via the **Snowpipe REST API**, capturing changes with **Snowflake `APPEND_ONLY` CDC Streams**, and transforming telemetry into 15-minute operational KPI marts using **dbt Core** and **GitHub Actions CI/CD**.

---

## Architecture

```text
+-----------------------------------+      +------------------------------------+
|  Python SCADA Telemetry Streamer  |      |        Snowflake Cloud DW          |
|  - 12 Hywind 8MW Turbines         |      |                                    |
|  - Cubic Power Curve Simulation   |      |  [Internal Stage (.ndjson.gz)]    |
|  - 2% Duplicate & 3% Late Events  |      |                 |                  |
+-----------------+-----------------+      |                 v                  |
                  |                        |  [Snowpipe REST API Ingestion]     |
                  | RSA Key-Pair Auth      |                 |                  |
                  | (JWT / Service User)   |                 v                  |
                  +----------------------->|  [RAW.TURBINE_TELEMETRY_RAW]     |
                                           |         (VARIANT Landing)          |
                                           |                 |                  |
                                           |                 v                  |
                                           |  [APPEND_ONLY CDC Stream]          |
                                           +-----------------+------------------+
                                                             |
                                                             v
+-----------------------------------+      +------------------------------------+
|       GitHub Actions CI/CD        |      |      dbt Core Transformations      |
|  - Python Syntax Validation       |      |  1. STAGING: stg_turbine_telemetry |
|  - dbt parse DAG Verification     |      |     (CDC delta + QUALIFY dedup)    |
|  - SQLFluff Snowflake Linting     |      |  2. ANALYTICS: dim_turbines        |
+-----------------------------------+      |  3. ANALYTICS: fct_turbine_15min   |
                                           |     (Incremental MERGE KPI Mart)   |
                                           +------------------------------------+
```

---

## Key Engineering Highlights

* **Zero-Password Service Authentication:** Authenticates a dedicated Snowflake `SERVICE` user (`WIND_STREAMER_SVC`) via 2048-bit RSA key-pair JWT signing for both Snowpipe REST ingestion and dbt transformations, bypassing human SSO/MFA friction.
* **Schema-on-Read & Change Data Capture (CDC):** Lands raw gzipped NDJSON telemetry into a Snowflake `VARIANT` table (`TURBINE_TELEMETRY_RAW`) and tracks incremental inserts automatically using an `APPEND_ONLY` Snowflake Stream (`TURBINE_TELEMETRY_CDC_STREAM`).
* **Idempotent Stream Deduplication:** Handles realistic SCADA network anomalies—including 2% duplicate packet replays and 3% out-of-order late arrivals—using `QUALIFY ROW_NUMBER()` window deduplication and incremental `MERGE` strategies in dbt Core.
* **Automated Data Quality & CI:** Enforces `unique` and `not_null` schema contracts on staging and mart models via `dbt build`, paired with automated `dbt parse` and `sqlfluff` checks on GitHub Actions.
* **Least-Privilege RBAC:** Separates ingestion privileges (`LOADER_ROLE`) from transformation and analytics privileges (`TRANSFORMER_ROLE`).

---

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Ingestion** | Python (`snowflake-ingest`, `cryptography`) | Generates turbine SCADA telemetry and triggers Snowpipe REST API micro-batches |
| **Cloud Warehouse** | Snowflake (`VARIANT`, Snowpipe, Streams, RBAC) | Serverless ingestion, schema-on-read storage, and `APPEND_ONLY` CDC |
| **Transformation** | dbt Core (`dbt-snowflake`) | Incremental `MERGE` models, `QUALIFY` deduplication, and schema tests |
| **CI/CD** | GitHub Actions (`dbt parse`, `sqlfluff`) | Automated syntax, DAG, and Snowflake SQL style checks on push/PR |

---

## Repository Structure

```text
├── .github/workflows/
│   └── dbt_ci.yml                                # GitHub Actions CI (dbt parse + SQLFluff)
├── dbt_project/
│   ├── macros/
│   │   └── generate_schema_name.sql              # Clean STAGING & ANALYTICS schema routing
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml                       # Snowflake CDC Stream source definition
│   │   │   └── stg_turbine_telemetry.sql         # Incremental CDC consumer + QUALIFY dedup
│   │   └── marts/
│   │       ├── dim_turbines.sql                  # 12-turbine North Sea asset dimension
│   │       ├── fct_turbine_15min_performance.sql # 15-min capacity factor & thermal KPIs
│   │       └── schema.yml                        # Automated dbt data quality tests
│   ├── dbt_project.yml
│   └── profiles.yml
├── producer/
│   └── direct_snowpipe_streamer.py               # Python telemetry generator + Snowpipe REST client
├── .gitignore                                    # Excludes .env, secrets/, and .venv/
└── README.md
```

---

## Quickstart & Setup Guide

### 1. Generate 2048-Bit RSA Keys Locally
```bash
mkdir -p secrets
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out secrets/rsa_key.p8 -nocrypt
openssl rsa -in secrets/rsa_key.p8 -pubout -out secrets/rsa_key.pub

# Print single-line public key for Snowflake
grep -v "BEGIN PUBLIC KEY" secrets/rsa_key.pub | grep -v "END PUBLIC KEY" | tr -d '\n'; echo ""
```

### 2. Provision Snowflake Objects & Service User
Run the following DDL in **Snowsight** (replace `PASTE_SINGLE_LINE_PUBLIC_KEY` with the key generated above):

```sql
USE ROLE ACCOUNTADMIN;

-- 1. Database & Schemas
CREATE DATABASE IF NOT EXISTS WIND_TELEMETRY_DB;
CREATE SCHEMA IF NOT EXISTS WIND_TELEMETRY_DB.RAW;
CREATE SCHEMA IF NOT EXISTS WIND_TELEMETRY_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS WIND_TELEMETRY_DB.ANALYTICS;

-- 2. RBAC Roles
CREATE ROLE IF NOT EXISTS LOADER_ROLE;
CREATE ROLE IF NOT EXISTS TRANSFORMER_ROLE;

GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE LOADER_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE TRANSFORMER_ROLE;
GRANT USAGE ON DATABASE WIND_TELEMETRY_DB TO ROLE LOADER_ROLE;
GRANT USAGE ON DATABASE WIND_TELEMETRY_DB TO ROLE TRANSFORMER_ROLE;

GRANT ALL PRIVILEGES ON SCHEMA WIND_TELEMETRY_DB.RAW TO ROLE LOADER_ROLE;
GRANT USAGE ON SCHEMA WIND_TELEMETRY_DB.RAW TO ROLE TRANSFORMER_ROLE;
GRANT ALL PRIVILEGES ON SCHEMA WIND_TELEMETRY_DB.STAGING TO ROLE TRANSFORMER_ROLE;
GRANT ALL PRIVILEGES ON SCHEMA WIND_TELEMETRY_DB.ANALYTICS TO ROLE TRANSFORMER_ROLE;

-- 3. Stage, Raw Landing Table, Snowpipe & CDC Stream
USE SCHEMA WIND_TELEMETRY_DB.RAW;

CREATE OR REPLACE FILE FORMAT NDJSON_GZ_FORMAT
  TYPE = 'JSON'
  COMPRESSION = 'GZIP';

CREATE OR REPLACE STAGE TURBINE_EVENTS_STAGE
  FILE_FORMAT = NDJSON_GZ_FORMAT;

CREATE OR REPLACE TABLE TURBINE_TELEMETRY_RAW (
  INGESTED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  SOURCE_FILE STRING,
  PAYLOAD VARIANT
) CHANGE_TRACKING = TRUE;

CREATE OR REPLACE PIPE TURBINE_TELEMETRY_PIPE AS
  COPY INTO WIND_TELEMETRY_DB.RAW.TURBINE_TELEMETRY_RAW (SOURCE_FILE, PAYLOAD)
  FROM (
    SELECT METADATA$FILENAME, $1
    FROM @WIND_TELEMETRY_DB.RAW.TURBINE_EVENTS_STAGE
  )
  FILE_FORMAT = (FORMAT_NAME = 'WIND_TELEMETRY_DB.RAW.NDJSON_GZ_FORMAT');

CREATE OR REPLACE STREAM TURBINE_TELEMETRY_CDC_STREAM
  ON TABLE WIND_TELEMETRY_DB.RAW.TURBINE_TELEMETRY_RAW
  APPEND_ONLY = TRUE;

GRANT OPERATE, MONITOR ON PIPE TURBINE_TELEMETRY_PIPE TO ROLE LOADER_ROLE;
GRANT SELECT ON TABLE TURBINE_TELEMETRY_RAW TO ROLE TRANSFORMER_ROLE;
GRANT SELECT ON STREAM TURBINE_TELEMETRY_CDC_STREAM TO ROLE TRANSFORMER_ROLE;

-- 4. Dedicated Service User (RSA Key-Pair Auth)
CREATE OR REPLACE USER WIND_STREAMER_SVC
  TYPE = SERVICE
  DEFAULT_ROLE = LOADER_ROLE
  DEFAULT_WAREHOUSE = COMPUTE_WH
  RSA_PUBLIC_KEY = 'PASTE_SINGLE_LINE_PUBLIC_KEY';

GRANT ROLE LOADER_ROLE TO USER WIND_STREAMER_SVC;
GRANT ROLE TRANSFORMER_ROLE TO USER WIND_STREAMER_SVC;
```

### 3. Configure Local Python Environment
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install snowflake-connector-python snowflake-ingest cryptography dbt-snowflake
```

Create a `.env` file in the root directory (ignored by Git):
```env
SNOWFLAKE_ACCOUNT=YOUR_ACCOUNT
SNOWFLAKE_USER=WIND_STREAMER_SVC
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=WIND_TELEMETRY_DB
SNOWFLAKE_PRIVATE_KEY_PATH=secrets/rsa_key.p8
```

### 4. Stream Live Telemetry to Snowpipe
```bash
set -a && source .env && set +a
python3 producer/direct_snowpipe_streamer.py
```

### 5. Run Incremental CDC Transformations & Data Quality Tests
```bash
cd dbt_project
dbt build --profiles-dir .
```

### 6. Verify Transformed KPIs in Snowsight
```sql
USE ROLE TRANSFORMER_ROLE;
USE WAREHOUSE COMPUTE_WH;

SELECT *
FROM WIND_TELEMETRY_DB.ANALYTICS.FCT_TURBINE_15MIN_PERFORMANCE
ORDER BY capacity_factor_pct DESC
LIMIT 12;
```

---

