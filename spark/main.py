import argparse
import os
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    BooleanType,
    TimestampType,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Job A: Rolling MPG, Idling and Last Position"
    )
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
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
            "POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/fleet"
        ),
        help="PostgreSQL JDBC URL",
    )
    parser.add_argument(
        "--jdbc-user",
        default=os.getenv("POSTGRES_USER", "fleet"),
        help="PostgreSQL username",
    )
    parser.add_argument(
        "--jdbc-password",
        default=os.getenv("POSTGRES_PASSWORD", "fleet"),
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
    parser.add_argument(
        "--status-table",
        default=os.getenv("STATUS_TABLE", "vehicle_status"),
        help="Target PostgreSQL table for last known position",
    )
    return parser.parse_args()


def get_clean_telemetry_schema() -> StructType:
    """Explicit schema for fleet.telemetry.clean events (contracts/clean.avsc)."""
    return StructType(
        [
            StructField("event_id", StringType()),
            StructField("vehicle_id", StringType()),
            StructField("event_time", TimestampType()),  # ISO-8601 string -> timestamp
            StructField("lat", DoubleType()),
            StructField("lon", DoubleType()),
            StructField("speed_kmh", DoubleType()),
            StructField("speed_mph", DoubleType()),
            StructField("engine_rpm", IntegerType()),
            StructField("fuel_rate_lph", DoubleType()),
            StructField("fuel_rate_gph", DoubleType()),
            StructField("ignition", StringType()),
            StructField("odometer_km", DoubleType()),
            StructField("odometer_mi", DoubleType()),
            StructField("accel_mps2", DoubleType()),
            StructField("is_idling", BooleanType()),
            StructField("vehicle_type", StringType()),
            StructField("driver_id", StringType()),
            StructField("depot", StringType()),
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


def iso(col: str):
    """Timestamp -> ISO-8601 UTC string, so Postgres reads it as timestamptz unambiguously."""
    return F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias(col)


def upsert_batch(batch_df: DataFrame, args: argparse.Namespace, sql: str) -> None:
    """
    Upserts a micro-batch with INSERT ... ON CONFLICT (replay-safe, contract §7).
    Every column is sent as a string and cast in the SQL (?::type).
    ponytail: rows are collected to the driver; fine for 25 vehicles,
    switch to foreachPartition if a batch grows past ~100k rows.
    """
    rows = batch_df.select([F.col(c).cast("string") for c in batch_df.columns]).collect()
    if not rows:
        return
    jvm = batch_df.sparkSession._jvm
    conn = jvm.java.sql.DriverManager.getConnection(
        args.jdbc_url, args.jdbc_user, args.jdbc_password
    )
    try:
        conn.setAutoCommit(False)
        stmt = conn.prepareStatement(sql)
        for row in rows:
            for i, value in enumerate(row, start=1):
                stmt.setString(i, value)
            stmt.addBatch()
        stmt.executeBatch()
        conn.commit()
    finally:
        conn.close()


def build_mpg_stream(
    clean_df: DataFrame,
    watermark_delay: str,
    window_duration: str,
    slide_duration: str,
) -> DataFrame:
    """
    Rolling MPG over a sliding window per vehicle (contract §7):
      - miles = max(odometer_mi) - min(odometer_mi)
      - gallons = sum(fuel_rate_gph) / 3600.0 (1 sample/sec)
      - mpg = NULL unless gallons >= 0.001 and miles >= 0.1
    """
    watermarked = clean_df.withWatermark("event_time", watermark_delay)

    aggregated = (
        watermarked.groupBy(
            F.col("vehicle_id"),
            F.window(F.col("event_time"), window_duration, slide_duration).alias("win"),
        )
        .agg(
            (F.max("odometer_mi") - F.min("odometer_mi")).alias("miles"),
            (F.sum("fuel_rate_gph") / F.lit(3600.0)).alias("gallons"),
        )
    )

    mpg_df = aggregated.withColumn(
        "mpg",
        F.when(
            (F.col("gallons") >= F.lit(0.001)) & (F.col("miles") >= F.lit(0.1)),
            F.col("miles") / F.col("gallons"),
        ),
    )

    return mpg_df.select(
        F.col("vehicle_id"),
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        F.col("miles"),
        F.col("gallons"),
        F.col("mpg"),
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
            F.sum(F.when(F.col("is_idling"), 1).otherwise(0)).alias("idle_seconds"),
        )
        .select(
            F.col("vehicle_id"),
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            F.col("idle_seconds"),
        )
    )
    return idle_df


def latest_status(batch_df: DataFrame) -> DataFrame:
    """Latest ping per vehicle within one micro-batch."""
    newest_first = Window.partitionBy("vehicle_id").orderBy(F.col("event_time").desc())
    return (
        batch_df.withColumn("rn", F.row_number().over(newest_first))
        .filter(F.col("rn") == 1)
        .select("vehicle_id", "event_time", "lat", "lon", "speed_mph", "ignition", "is_idling")
    )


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

    mpg_sql = f"""
        INSERT INTO {args.mpg_table} (vehicle_id, window_start, window_end, miles, gallons, mpg)
        VALUES (?, ?::timestamptz, ?::timestamptz, ?::numeric, ?::numeric, ?::numeric)
        ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
            window_end = EXCLUDED.window_end, miles = EXCLUDED.miles,
            gallons = EXCLUDED.gallons, mpg = EXCLUDED.mpg, updated_at = now()"""

    idle_sql = f"""
        INSERT INTO {args.idle_table} (vehicle_id, window_start, window_end, idle_seconds)
        VALUES (?, ?::timestamptz, ?::timestamptz, ?::int)
        ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
            window_end = EXCLUDED.window_end, idle_seconds = EXCLUDED.idle_seconds,
            updated_at = now()"""

    # WHERE guard: a late/replayed older ping never overwrites a newer position.
    status_sql = f"""
        INSERT INTO {args.status_table} (vehicle_id, event_time, lat, lon, speed_mph, ignition, is_idling)
        VALUES (?, ?::timestamptz, ?::float8, ?::float8, ?::numeric, ?, ?::boolean)
        ON CONFLICT (vehicle_id) DO UPDATE SET
            event_time = EXCLUDED.event_time, lat = EXCLUDED.lat, lon = EXCLUDED.lon,
            speed_mph = EXCLUDED.speed_mph, ignition = EXCLUDED.ignition,
            is_idling = EXCLUDED.is_idling, updated_at = now()
        WHERE {args.status_table}.event_time < EXCLUDED.event_time"""

    def write_windows(sql):
        def _write(batch_df, batch_id):
            df = batch_df.select(
                "vehicle_id", iso("window_start"), iso("window_end"),
                *[c for c in batch_df.columns if c not in ("vehicle_id", "window_start", "window_end")]
            )
            upsert_batch(df, args, sql)
        return _write

    def write_status(batch_df, batch_id):
        df = latest_status(batch_df)
        df = df.select("vehicle_id", iso("event_time"), *df.columns[2:])
        upsert_batch(df, args, status_sql)

    (
        build_mpg_stream(clean_df, args.watermark_delay, args.mpg_window, args.mpg_slide)
        .writeStream.outputMode("update")
        .foreachBatch(write_windows(mpg_sql))
        .option("checkpointLocation", os.path.join(args.checkpoint_base, "mpg"))
        .start()
    )

    (
        build_idling_stream(clean_df, args.watermark_delay, args.idle_window)
        .writeStream.outputMode("update")
        .foreachBatch(write_windows(idle_sql))
        .option("checkpointLocation", os.path.join(args.checkpoint_base, "idling"))
        .start()
    )

    (
        clean_df.writeStream.outputMode("append")
        .foreachBatch(write_status)
        .option("checkpointLocation", os.path.join(args.checkpoint_base, "status"))
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
