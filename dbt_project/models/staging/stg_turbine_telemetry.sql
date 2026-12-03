{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='merge'
    )
}}

WITH stream_delta AS (
    SELECT
        PAYLOAD:event_id::STRING AS event_id,
        PAYLOAD:turbine_id::STRING AS turbine_id,
        PAYLOAD:event_timestamp::TIMESTAMP_TZ AS event_timestamp,
        PAYLOAD:wind_speed_ms::FLOAT AS wind_speed_ms,
        PAYLOAD:active_power_kw::FLOAT AS active_power_kw,
        PAYLOAD:rotor_rpm::FLOAT AS rotor_rpm,
        PAYLOAD:gearbox_temp_c::FLOAT AS gearbox_temp_c,
        PAYLOAD:subsea_cable_temp_c::FLOAT AS subsea_cable_temp_c,
        PAYLOAD:status_code::STRING AS status_code,
        INGESTED_AT AS ingested_at
    FROM {{ source('raw_wind', 'TURBINE_TELEMETRY_CDC_STREAM') }}
    WHERE METADATA$ACTION = 'INSERT'
      AND PAYLOAD:event_id IS NOT NULL
)

SELECT *
FROM stream_delta
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY event_id
    ORDER BY ingested_at DESC
) = 1