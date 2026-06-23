
CREATE SCHEMA IF NOT EXISTS smart_city;
CREATE TABLE IF NOT EXISTS smart_city.dim_vehicle (
    device_id      VARCHAR(64)  NOT NULL PRIMARY KEY,
    brand          VARCHAR(32),
    model          VARCHAR(32),
    first_seen_at  TIMESTAMP,
    last_seen_at   TIMESTAMP
)
DISTSTYLE ALL
SORTKEY (device_id);
CREATE TABLE IF NOT EXISTS smart_city.dim_zone (
    zone_id        VARCHAR(32)  NOT NULL PRIMARY KEY,  
    center_lat     DECIMAL(9,6),
    center_lon     DECIMAL(9,6)
)
DISTSTYLE ALL
SORTKEY (zone_id);

CREATE TABLE IF NOT EXISTS smart_city.dim_weather_condition (
    weather_condition  VARCHAR(16) NOT NULL PRIMARY KEY
)
DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS smart_city.fact_vehicle_events (
    vehicle_event_id   VARCHAR(64)   NOT NULL,
    device_id          VARCHAR(64)   NOT NULL,
    event_time         TIMESTAMP     NOT NULL,
    zone_id            VARCHAR(32),
    latitude           DECIMAL(9,6),
    longitude          DECIMAL(9,6),
    speed              DECIMAL(6,2),
    temperature         DECIMAL(5,2),
    weather_condition  VARCHAR(16),
    precipitation       DECIMAL(6,2),
    aqi                DECIMAL(6,2),
    incident_type      VARCHAR(16),
    incident_status    VARCHAR(16),
    has_incident        BOOLEAN,
    year               SMALLINT,
    month              SMALLINT,
    day                SMALLINT,
    hour               SMALLINT
)
DISTKEY(device_id)
SORTKEY(event_time);

CREATE TABLE IF NOT EXISTS smart_city.fact_congestion_window (
    zone_id              VARCHAR(32)   NOT NULL,
    window_start         TIMESTAMP     NOT NULL,
    window_end           TIMESTAMP     NOT NULL,
    avg_speed            DECIMAL(6,2),
    vehicle_ping_count   INTEGER,
    incident_count       INTEGER,
    avg_aqi              DECIMAL(6,2),
    is_congested         BOOLEAN,
    year                 SMALLINT,
    month                SMALLINT,
    day                  SMALLINT,
    hour                 SMALLINT
)
DISTKEY(zone_id)
SORTKEY(window_start);
