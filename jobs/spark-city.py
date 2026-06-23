
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, expr, window, avg, count, when,
    to_timestamp, lit, to_json, struct, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

import os
from dotenv import load_dotenv
load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker:29092')
ALERT_TOPIC = os.getenv('ALERT_TOPIC', 'traffic_alerts')

OUTPUT_MODE = os.getenv('OUTPUT_MODE', 'local')
LOCAL_OUTPUT_PATH = "/opt/spark/jobs/output/data"
LOCAL_CHECKPOINT_PATH = "/opt/spark/jobs/output/checkpoints"
S3_BUCKET_NAME = os.getenv('S3_BUCKET_NAME', 'my-smart-city-bucket')
S3_OUTPUT_PATH = f"s3a://{S3_BUCKET_NAME}/raw"
S3_CHECKPOINT_PATH = f"s3a://{S3_BUCKET_NAME}/checkpoints"


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("SmartCityStreamProcessor")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262"
        )
        .config("spark.sql.shuffle.partitions", "1")
    )

    # -------------------------------------------------------------------
    # AWS / S3 CONFIG — COMMENTED OUT FOR NOW (local-first development).
    # -------------------------------------------------------------------
    # Uncomment this block once OUTPUT_MODE = 's3' and your .env has real
    # AWS credentials. This tells Spark's Hadoop S3A connector how to
    # authenticate and which S3 endpoint behavior to use.
    #
    # builder = (
    #     builder
    #     .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID"))
    #     .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY"))
    #     .config("spark.hadoop.fs.s3a.endpoint", f"s3.{os.getenv('AWS_REGION', 'ap-south-1')}.amazonaws.com")
    #     .config("spark.hadoop.fs.s3a.aws.credentials.provider",
    #             "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    #     # Recommended by AWS for S3A in recent Hadoop versions — uses the
    #     # faster, more memory-efficient committer for writing output files.
    #     .config("spark.hadoop.fs.s3a.committer.name", "directory")
    #     .config("spark.sql.sources.commitProtocolClass",
    #             "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
    #     .config("spark.sql.parquet.output.committer.class",
    #             "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter")
    # )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # Spark's default INFO logging is very noisy
    return spark

location_schema = StructType([
    StructField("Latitude", DoubleType()),
    StructField("Longitude", DoubleType()),
])

vehicle_schema = StructType([
    StructField("id", StringType()),
    StructField("deviceId", StringType()),
    StructField("timestamp", StringType()),
    StructField("location", location_schema),
    StructField("speed", DoubleType()),
    StructField("direction", StringType()),
    StructField("Brand", StringType()),
    StructField("model", StringType()),
    StructField("year", StringType()),
])

gps_schema = StructType([
    StructField("id", StringType()),
    StructField("deviceId", StringType()),
    StructField("timestamp", StringType()),
    StructField("speed", DoubleType()),
    StructField("direction", StringType()),
    StructField("vehicleType", StringType()),
])

traffic_schema = StructType([
    StructField("id", StringType()),
    StructField("deviceId", StringType()),
    StructField("cameraId", StringType()),
    StructField("timestamp", StringType()),
    StructField("location", location_schema),
    StructField("snapshot", StringType()),
])

weather_schema = StructType([
    StructField("id", StringType()),
    StructField("deviceId", StringType()),
    StructField("timestamp", StringType()),
    StructField("location", location_schema),
    StructField("temperature", DoubleType()),
    StructField("weather_condition", StringType()),
    StructField("precipitation", DoubleType()),
    StructField("windSpeed", DoubleType()),
    StructField("AQI", DoubleType()),
])

emergency_schema = StructType([
    StructField("id", StringType()),
    StructField("deviceId", StringType()),
    StructField("timestamp", StringType()),
    StructField("location", location_schema),
    StructField("incident_id", StringType()),
    StructField("type", StringType()),
    StructField("status", StringType()),
    StructField("description", StringType()),
])


def read_kafka_topic(spark, topic, schema):
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .selectExpr("CAST(value AS STRING) as json_value")
        .select(from_json(col("json_value"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
    )

    return parsed_df


def bucket_into_zone(df):
   
    return df.withColumn(
        "zone",
        expr("concat(round(location.Latitude, 1), '_', round(location.Longitude, 1))")
    )


def main():
    spark = create_spark_session()
    vehicle_df = read_kafka_topic(spark, "vehicle_data", vehicle_schema)
    weather_df = read_kafka_topic(spark, "weather_data", weather_schema)
    emergency_df = read_kafka_topic(spark, "emg_data", emergency_schema)
    vehicle_wm = vehicle_df.withWatermark("event_time", "2 minutes")
    weather_wm = weather_df.withWatermark("event_time", "2 minutes")
    emergency_wm = emergency_df.withWatermark("event_time", "2 minutes")
    enriched_df = (
        vehicle_wm.alias("v")
        .join(
            weather_wm.alias("w"),
            expr("""
                v.deviceId = w.deviceId AND
                w.event_time BETWEEN v.event_time - interval 2 minutes
                                  AND v.event_time + interval 2 minutes
            """),
            "leftOuter"
        )
        .join(
            emergency_wm.alias("e"),
            expr("""
                v.deviceId = e.deviceId AND
                e.event_time BETWEEN v.event_time - interval 2 minutes
                                  AND v.event_time + interval 2 minutes
            """),
            "leftOuter"
        )
        .select(
            col("v.id").alias("vehicle_event_id"),
            col("v.deviceId").alias("device_id"),
            col("v.event_time"),
            col("v.location"),
            col("v.speed"),
            col("v.Brand").alias("brand"),
            col("v.model").alias("model"),
            col("w.temperature"),
            col("w.weather_condition"),
            col("w.precipitation"),
            col("w.AQI"),
            col("e.type").alias("incident_type"),
            col("e.status").alias("incident_status"),
            when(col("e.incident_id").isNotNull(), lit(True))
                .otherwise(lit(False)).alias("has_incident"),
        )
    )

    enriched_df = bucket_into_zone(enriched_df)
    congestion_df = (
        enriched_df
        .groupBy(
            window(col("event_time"), "2 minutes"),
            col("zone")
        )
        .agg(
            avg("speed").alias("avg_speed"),
            count("*").alias("vehicle_ping_count"),
            count(when(col("has_incident"), True)).alias("incident_count"),
            avg("AQI").alias("avg_aqi"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("zone"),
            col("avg_speed"),
            col("vehicle_ping_count"),
            col("incident_count"),
            col("avg_aqi"),
            when((col("avg_speed") < 20) & (col("vehicle_ping_count") >= 3), lit(True))
                .otherwise(lit(False)).alias("is_congested"),
        )
    )
    incident_alerts = (
        enriched_df
        .filter(col("has_incident") == True)
        .select(
            lit("incident").alias("alert_type"),
            col("device_id"),
            col("zone"),
            col("event_time").alias("alert_time"),
            col("incident_type").alias("detail"),
            col("location.Latitude").alias("latitude"),
            col("location.Longitude").alias("longitude"),
        )
    )

    congestion_alerts = (
        congestion_df
        .filter(col("is_congested") == True)
        .select(
            lit("congestion").alias("alert_type"),
            lit(None).cast(StringType()).alias("device_id"),  # not vehicle-specific
            col("zone"),
            col("window_start").alias("alert_time"),
            # Build a short human-readable detail string from the metrics
            # that triggered this alert, e.g. "avg_speed=14.2, vehicles=5"
            expr("concat('avg_speed=', round(avg_speed,1), ', vehicles=', vehicle_ping_count)").alias("detail"),
            lit(None).cast(DoubleType()).alias("latitude"),   # zone-level, no single point
            lit(None).cast(DoubleType()).alias("longitude"),
        )
    )
    alerts_df = incident_alerts.unionByName(congestion_alerts)
    if OUTPUT_MODE == "s3":
        enriched_output_path = f"{S3_OUTPUT_PATH}/enriched_vehicle_events"
        enriched_checkpoint_path = f"{S3_CHECKPOINT_PATH}/enriched_vehicle_events"
        congestion_output_path = f"{S3_OUTPUT_PATH}/congestion_aggregates"
        congestion_checkpoint_path = f"{S3_CHECKPOINT_PATH}/congestion_aggregates"
    else:
        enriched_output_path = f"{LOCAL_OUTPUT_PATH}/enriched_vehicle_events"
        enriched_checkpoint_path = f"{LOCAL_CHECKPOINT_PATH}/enriched_vehicle_events"
        congestion_output_path = f"{LOCAL_OUTPUT_PATH}/congestion_aggregates"
        congestion_checkpoint_path = f"{LOCAL_CHECKPOINT_PATH}/congestion_aggregates"
    enriched_with_partitions = (
        enriched_df
        .withColumn("year", expr("year(event_time)"))
        .withColumn("month", expr("month(event_time)"))
        .withColumn("day", expr("day(event_time)"))
        .withColumn("hour", expr("hour(event_time)"))
    )

    congestion_with_partitions = (
        congestion_df
        .withColumn("year", expr("year(window_start)"))
        .withColumn("month", expr("month(window_start)"))
        .withColumn("day", expr("day(window_start)"))
        .withColumn("hour", expr("hour(window_start)"))
    )
    enriched_query = (
        enriched_with_partitions.writeStream
        .format("parquet")
        .option("path", enriched_output_path)
        .option("checkpointLocation", enriched_checkpoint_path)
        .partitionBy("year", "month", "day", "hour")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )
    congestion_query = (
        congestion_with_partitions.writeStream
        .format("parquet")
        .option("path", congestion_output_path)
        .option("checkpointLocation", congestion_checkpoint_path)
        .partitionBy("year", "month", "day", "hour")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )
    if OUTPUT_MODE == "s3":
        alert_checkpoint_path = f"{S3_CHECKPOINT_PATH}/traffic_alerts"
    else:
        alert_checkpoint_path = f"{LOCAL_CHECKPOINT_PATH}/traffic_alerts"

    alert_query = (
        alerts_df
        .select(to_json(struct(
            col("alert_type"), col("device_id"), col("zone"),
            col("alert_time"), col("detail"), col("latitude"), col("longitude"),
        )).alias("value"))
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", ALERT_TOPIC)
        .option("checkpointLocation", alert_checkpoint_path)
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("Streaming queries started. Waiting for data... (Ctrl+C to stop)")
    print(f"  Enriched vehicle events -> {enriched_output_path}")
    print(f"  Congestion aggregates   -> {congestion_output_path}")
    print(f"  Traffic alerts          -> Kafka topic '{ALERT_TOPIC}'")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
