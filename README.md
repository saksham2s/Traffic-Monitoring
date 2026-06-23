# Real-Time Smart City Vehicle Monitoring Pipeline

## The problem this solves

A traffic control center (or a connected-vehicle platform) needs to know
**right now** — not tomorrow in a report — when traffic is congesting in a
zone, and whether that congestion correlates with bad weather or an active
emergency incident. Acting on this within minutes (re-timing traffic lights,
alerting drivers, routing emergency response) requires a real-time pipeline,
not a nightly batch job.

This project simulates a small fleet of connected vehicles streaming
telemetry (GPS, speed, weather, traffic camera, emergency incidents), and
builds a pipeline that:
1. Processes that data **in real time** to flag congestion as it happens.
2. Lands an **enriched, query-ready dataset** in a data warehouse for
   historical analysis (e.g. "do incidents correlate with rain?").

## Architecture

```
main.py (5 simulated vehicles, multi-threaded)
   │  produces JSON events
   ▼
Apache Kafka (5 topics: vehicle, gps, traffic, weather, emergency)
   │
   ▼
Spark Structured Streaming (jobs/spark-city.py)
   │  - parses JSON into typed schemas
   │  - stream-stream join: enrich vehicle pings with weather + incidents
   │  - windowed aggregation: avg speed per zone per 2-min window (congestion)
   │  - partitions output by year/month/day/hour
   │
   ├──────────────► Kafka topic "traffic_alerts" ───► alert_consumer.py
   │                 (emergency incidents +              (real-time console
   │                  congestion flags, published          consumer — prints
   │                  the moment they're detected)          alerts as they arrive)
   │
   ▼
Amazon S3 (raw/bronze zone — Parquet)
   │
   ▼
AWS Glue Crawler (catalogs schema + partitions)
   │
   ▼
AWS Glue ETL job (glue/glue_etl_job.py)
   │  - dedups on vehicle_event_id
   │  - splits wide enriched data into a star schema
   │  - bulk-loads into Redshift via the Glue Redshift connector (COPY)
   ▼
Amazon Redshift (curated star schema — redshift/redshift_schema.sql)
   ├── dim_vehicle, dim_zone, dim_weather_condition
   ├── fact_vehicle_events       (event grain)
   └── fact_congestion_window    (2-min window grain, pre-aggregated)
        │
        ▼
   redshift/analysis_queries.sql — congestion hotspots, weather/incident
   correlation, time-of-day patterns, fleet summary
```

### 1. Prerequisites
- Docker + Docker Compose
- Python 3.10+

### 2. Setup
```bash
cp .env.example .env
pip install -r requirements.txt
```

### 3. Start the infrastructure (Kafka + Spark cluster)
```bash
docker-compose up -d
```
Check the Spark master UI at http://localhost:9090 — you should see 2
workers registered.

### 4. Start the vehicle simulator (produces to Kafka)
```bash
python main.py
```
You should see logs like `[VEH-0-DELKOL] Starting journey: Delhi -> Kolkata`.

### 5. Start the Spark Streaming job
In a new terminal:
```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark/jobs/spark-city.py
```
Output lands in `./output/data/enriched_vehicle_events/` and
`./output/data/congestion_aggregates/`, partitioned by date/hour.

### 6. Watch real-time alerts
In another new terminal (on your host machine, not inside Docker):
```bash
python alert_consumer.py
```
You should see `[EMERGENCY]` and `[CONGESTION]` lines printing within
seconds of Spark detecting them — this is the real-time consumer that
demonstrates the streaming layer is doing more than just feeding an
hourly batch job.
