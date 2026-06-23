
SELECT
    zone_id,
    COUNT(*)                              AS congested_windows,
    ROUND(AVG(avg_speed), 1)              AS avg_speed_when_congested,
    SUM(vehicle_ping_count)               AS total_vehicle_pings
FROM smart_city.fact_congestion_window
WHERE is_congested = TRUE
  AND window_start >= DATEADD(day, -1, GETDATE())
GROUP BY zone_id
ORDER BY congested_windows DESC
LIMIT 10;
SELECT
    weather_condition,
    COUNT(*)                                            AS total_events,
    SUM(CASE WHEN has_incident THEN 1 ELSE 0 END)       AS incident_events,
    ROUND(
        100.0 * SUM(CASE WHEN has_incident THEN 1 ELSE 0 END) / COUNT(*),
        2
    )                                                    AS incident_rate_pct
FROM smart_city.fact_vehicle_events
WHERE weather_condition IS NOT NULL
GROUP BY weather_condition
ORDER BY incident_rate_pct DESC;
SELECT
    hour,
    ROUND(AVG(speed), 1)   AS avg_speed,
    COUNT(*)               AS event_count
FROM smart_city.fact_vehicle_events
GROUP BY hour
ORDER BY hour;

SELECT
    c.zone_id,
    ROUND(AVG(c.avg_speed), 1)   AS avg_speed,
    ROUND(AVG(c.avg_aqi), 1)     AS avg_aqi,
    c.is_congested
FROM smart_city.fact_congestion_window c
GROUP BY c.zone_id, c.is_congested
ORDER BY avg_aqi DESC
LIMIT 15;

SELECT
    v.device_id,
    v.brand,
    v.model,
    v.first_seen_at,
    v.last_seen_at,
    COUNT(f.vehicle_event_id)     AS total_events,
    ROUND(AVG(f.speed), 1)        AS avg_speed
FROM smart_city.dim_vehicle v
LEFT JOIN smart_city.fact_vehicle_events f
    ON v.device_id = f.device_id
GROUP BY v.device_id, v.brand, v.model, v.first_seen_at, v.last_seen_at
ORDER BY total_events DESC;
