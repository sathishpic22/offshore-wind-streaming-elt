SELECT
    ROW_NUMBER() OVER (ORDER BY SEQ4()) AS turbine_key,
    'HYWIND-' || LPAD(ROW_NUMBER() OVER (ORDER BY SEQ4())::STRING, 2, '0') AS turbine_id,
    'Hywind Tampen North Sea' AS wind_farm_name,
    'Siemens Gamesa SG 8.0-167 DD' AS turbine_model,
    8000.0 AS rated_capacity_kw,
    167.0 AS rotor_diameter_m
FROM TABLE(GENERATOR(ROWCOUNT => 12))
