{{
    config(
        materialized='incremental',
        unique_key=['turbine_id', 'window_start_utc'],
        incremental_strategy='merge'
    )
}}

WITH telemetry AS (
    SELECT *
    FROM {{ ref('stg_turbine_telemetry') }}
    {% if is_incremental() %}
        WHERE event_timestamp >= DATEADD('hour', -2, (SELECT MAX(this_tbl.window_start_utc) FROM {{ this }} AS this_tbl))
    {% endif %}
)

SELECT
    t.turbine_id,
    d.wind_farm_name,
    TIME_SLICE(t.event_timestamp::TIMESTAMP_NTZ, 15, 'MINUTE') AS window_start_utc,
    COUNT(*) AS sample_count,
    ROUND(AVG(t.wind_speed_ms), 2) AS avg_wind_speed_ms,
    ROUND(AVG(t.active_power_kw), 2) AS avg_active_power_kw,
    ROUND((AVG(t.active_power_kw) / d.rated_capacity_kw) * 100, 2) AS capacity_factor_pct,
    ROUND(MAX(t.gearbox_temp_c), 1) AS max_gearbox_temp_c,
    COUNT_IF(t.status_code = 'WARN_THERMAL_HIGH') AS thermal_warning_count
FROM telemetry AS t
INNER JOIN {{ ref('dim_turbines') }} AS d
    ON t.turbine_id = d.turbine_id
GROUP BY
    t.turbine_id,
    d.wind_farm_name,
    TIME_SLICE(t.event_timestamp::TIMESTAMP_NTZ, 15, 'MINUTE'),
    d.rated_capacity_kw
