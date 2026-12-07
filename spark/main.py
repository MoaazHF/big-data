import argparse
import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType,
    TimestampType,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Job A: Rolling MPG and Idling Analytics"
    )
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers",
    )
    parser.add_argument(
        "--clean-topic",
        default=os.getenv("KAFKA_CLEAN_TOPIC", "fleet.telemetry.clean"),
        help="Input Kafka topic for cleaned telemetry",
    )
    parser.add_argument(
        "--checkpoint-base",
        default=os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/checkpoints/job_a"),
        help="Base checkpoint directory for Spark Structured Streaming",
    )
    parser.add_argument(
        "--watermark-delay",
        default=os.getenv("WATERMARK_DELAY", "30 seconds"),
        help="Event-time watermark delay (e.g., '30 seconds')",
    )
    parser.add_argument(
        "--mpg-window",
        default=os.getenv("MPG_WINDOW_DURATION", "5 minutes"),
        help="Sliding window duration for MPG",
    )
    parser.add_argument(
        "--mpg-slide",
        default=os.getenv("MPG_SLIDE_DURATION", "1 minute"),
        help="Sliding interval for MPG",
    )
    parser.add_argument(
        "--idle-window",
        default=os.getenv("IDLE_WINDOW_DURATION", "1 minute"),
        help="Tumbling window duration for idling seconds",
    )
    parser.add_argument(
        "--jdbc-url",
        default=os.getenv(
            "POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/fleet_db"
        ),
        help="PostgreSQL JDBC URL",
    )
    parser.add_argument(
        "--jdbc-user",
        default=os.getenv("POSTGRES_USER", "fleet_user"),
        help="PostgreSQL username",
    )
    parser.add_argument(
        "--jdbc-password",
        default=os.getenv("POSTGRES_PASSWORD", "fleet_pass"),
        help="PostgreSQL password",
    )
    parser.add_argument(
        "--mpg-table",
        default=os.getenv("MPG_TABLE", "vehicle_mpg_window"),
        help="Target PostgreSQL table for MPG windows",
    )
    parser.add_argument(
        "--idle-table",
        default=os.getenv("IDLE_TABLE", "vehicle_idle_window"),
        help="Target PostgreSQL table for idling windows",
    )
    return parser.parse_args()


def get_clean_telemetry_schema() -> StructType:
    """Explicit schema for fleet.telemetry.clean events."""
    return StructType(
        [
            StructField("vehicle_id", StringType(), nullable=False),
            StructField("event_time", TimestampType(), nullable=False),
            StructField("latitude", DoubleType(), nullable=True),
            StructField("longitude", DoubleType(), nullable=True),
            StructField("speed_mph", DoubleType(), nullable=True),
            StructField("rpm", DoubleType(), nullable=True),
            StructField("fuel_flow_gph", DoubleType(), nullable=True),
            StructField("odometer_miles", DoubleType(), nullable=True),
            StructField("ignition_on", BooleanType(), nullable=True),
            StructField("accel_mps2", DoubleType(), nullable=True),
            StructField("is_idling", BooleanType(), nullable=True),
        ]
    )


def build_spark_session(app_name: str, jdbc_url: str, user: str, password: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        # Tune shuffle partitions for local/small cluster runs
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "6"))
    )
    if jdbc_url:
        builder = builder.config("spark.executor.extraJavaOptions", "")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def write_to_postgres_batch(
    batch_df: DataFrame,
    batch_id: int,
    jdbc_url: str,
    user: str,
    password: str,
    table_name: str,
) -> None:
    """
    Writes a micro-batch to PostgreSQL via JDBC.
    Replace/extend this with Alaa's staging + INSERT ... ON CONFLICT DO UPDATE helper
    so re-processed windows upsert cleanly without duplicate primary keys.
    """
    if batch_df.rdd.isEmpty():
        return

    jdbc_props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }

    # Note: Plain 'append' can fail on duplicate primary keys if a window updates or replays.
    # Coordinate with Alaa to route batch_df through a staging table + ON CONFLICT DO UPDATE.
    (
        batch_df.write.mode("append")
        .jdbc(url=jdbc_url, table=table_name, properties=jdbc_props)
    )


def build_mpg_stream(
    clean_df: DataFrame,
    watermark_delay: str,
    window_duration: str,
    slide_duration: str,
) -> DataFrame:
    """
    Rolling MPG over a sliding window per vehicle:
      - miles = max(odometer_miles) - min(odometer_miles)
      - gallons = sum(fuel_flow_gph) / 3600.0 (1 sample/sec)
      - mpg = NULL when gallons is near 0 or miles < 0.1
    """
    watermarked = clean_df.withWatermark("event_time", watermark_delay)

    aggregated = (
        watermarked.groupBy(
            F.col("vehicle_id"),
            F.window(F.col("event_time"), window_duration, slide_duration).alias("win"),
        )
        .agg(
            (F.max("odometer_miles") - F.min("odometer_miles")).alias("miles_traveled"),
            (F.sum(F.coalesce(F.col("fuel_flow_gph"), F.lit(0.0))) / F.lit(3600.0)).alias(
                "gallons_used"
            ),
            F.count("*").alias("sample_count"),
        )
    )

    gallons_epsilon = 1e-6
    min_miles_threshold = 0.1

    mpg_df = aggregated.withColumn(
        "mpg",
        F.when(
            (F.col("gallons_used").isNull())
            | (F.col("miles_traveled").isNull())
            | (F.col("gallons_used") <= F.lit(gallons_epsilon))
            | (F.col("miles_traveled") < F.lit(min_miles_threshold)),
            F.lit(None).cast(DoubleType()),
        ).otherwise(F.col("miles_traveled") / F.col("gallons_used")),
    )

    return mpg_df.select(
        F.col("vehicle_id"),
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        F.col("miles_traveled"),
        F.col("gallons_used"),
        F.col("mpg"),
        F.col("sample_count"),
        F.current_timestamp().alias("updated_at"),
    )


def build_idling_stream(
    clean_df: DataFrame,
    watermark_delay: str,
    window_duration: str,
) -> DataFrame:
    """
    Idling totals over a tumbling window per vehicle:
      - idle_seconds = count of rows where is_idling is True (1 ping/sec)
    """
    watermarked = clean_df.withWatermark("event_time", watermark_delay)

    idle_df = (
        watermarked.groupBy(
            F.col("vehicle_id"),
            F.window(F.col("event_time"), window_duration).alias("win"),
        )
        .agg(
            F.sum(
                F.when(F.col("is_idling") == F.lit(True), F.lit(1)).otherwise(F.lit(0))
            ).alias("idle_seconds"),
            F.count("*").alias("total_pings"),
        )
        .select(
            F.col("vehicle_id"),
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            F.col("idle_seconds"),
            F.col("total_pings"),
            F.current_timestamp().alias("updated_at"),
        )
    )
    return idle_df


def main() -> None:
    args = parse_args()
    spark = build_spark_session(
        app_name="FleetJobA_MPG_And_Idling",
        jdbc_url=args.jdbc_url,
        user=args.jdbc_user,
        password=args.jdbc_password,
    )

    schema = get_clean_telemetry_schema()

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.clean_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    clean_df = (
        raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_payload")
        .select(F.from_json(F.col("json_payload"), schema).alias("data"))
        .select("data.*")
        .filter(F.col("vehicle_id").isNotNull() & F.col("event_time").isNotNull())
    )

    mpg_stream_df = build_mpg_stream(
        clean_df=clean_df,
        watermark_delay=args.watermark_delay,
        window_duration=args.mpg_window,
        slide_duration=args.mpg_slide,
    )

    idle_stream_df = build_idling_stream(
        clean_df=clean_df,
        watermark_delay=args.watermark_delay,
        window_duration=args.idle_window,
    )

    mpg_query = (
        mpg_stream_df.writeStream.outputMode("update")
        .foreachBatch(
            lambda batch_df, batch_id: write_to_postgres_batch(
                batch_df=batch_df,
                batch_id=batch_id,
                jdbc_url=args.jdbc_url,
                user=args.jdbc_user,
                password=args.jdbc_password,
                table_name=args.mpg_table,
            )
        )
        .option("checkpointLocation", os.path.join(args.checkpoint_base, "mpg"))
        .start()
    )

    idle_query = (
        idle_stream_df.writeStream.outputMode("update")
        .foreachBatch(
            lambda batch_df, batch_id: write_to_postgres_batch(
                batch_df=batch_df,
                batch_id=batch_id,
                jdbc_url=args.jdbc_url,
                user=args.jdbc_user,
                password=args.jdbc_password,
                table_name=args.idle_table,
            )
        )
        .option("checkpointLocation", os.path.join(args.checkpoint_base, "idling"))
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()