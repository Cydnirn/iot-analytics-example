-- Athena Queries – IoT Analytics
--
-- After the Glue ETL job has registered the cleaned_iot table in the
-- Glue Data Catalog, run these queries in the Athena console.
--
-- No manual CREATE TABLE is needed — the Glue job creates it automatically.

-- Preview the first 10 rows
SELECT * FROM iot_db.cleaned_iot LIMIT 10;

-- Count readings per device
SELECT device_id, COUNT(*) AS readings
FROM iot_db.cleaned_iot
GROUP BY device_id
ORDER BY readings DESC;

-- Min / max / avg temperature per device
SELECT
    device_id,
    ROUND(MIN(temperature), 2) AS min_temp_c,
    ROUND(MAX(temperature), 2) AS max_temp_c,
    ROUND(AVG(temperature), 2) AS avg_temp_c
FROM iot_db.cleaned_iot
GROUP BY device_id;

-- Min / max / avg humidity per device
SELECT
    device_id,
    ROUND(MIN(humidity), 2) AS min_humidity_pct,
    ROUND(MAX(humidity), 2) AS max_humidity_pct,
    ROUND(AVG(humidity), 2) AS avg_humidity_pct
FROM iot_db.cleaned_iot
GROUP BY device_id;

-- Readings above temperature threshold (35°C)
SELECT device_id, timestamp, temperature, humidity
FROM iot_db.cleaned_iot
WHERE temperature > 35
ORDER BY timestamp DESC
LIMIT 20;
