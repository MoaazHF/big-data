"""Spark Job B: real-time alerts (contract §6) -> PostgreSQL `alerts` + Kafka `fleet.alerts`."""
import argparse
import json
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# shared with Job A (same folder is on the driver's sys.path)
from main import build_spark_session, get_clean_telemetry_schema, iso, upsert_batch

ALERT_COLS = ["alert_id", "vehicle_id", "driver_id", "alert_type", "value",
              "threshold", "unit", "event_time", "lat", "lon"]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Spark Job B: alerts")
    p.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
    p.add_argument("--clean-topic", default=os.getenv("KAFKA_CLEAN_TOPIC", "fleet.telemetry.clean"))
    p.add_argument("--alerts-topic", default=os.getenv("KAFKA_ALERTS_TOPIC", "fleet.alerts"))
    p.add_argument("--checkpoint-base", default=os.getenv("SPARK_CHECKPOINT_DIR_B", "/tmp/checkpoints/job_b"))
    p.add_argument("--watermark-delay", default=os.getenv("WATERMARK_DELAY", "30 seconds"))
    p.add_argument("--jdbc-url", default=os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/fleet"))
    p.add_argument("--jdbc-user", default=os.getenv("POSTGRES_USER", "fleet"))
    p.add_argument("--jdbc-password", default=os.getenv("POSTGRES_PASSWORD", "fleet"))
    # contract §6: thresholds are config values (demo: idle_seconds 60)
    p.add_argument("--thresholds", default=os.getenv("ALERT_THRESHOLDS", json.dumps(
        {"speeding_mph": 65, "harsh_brake_mps2": -3.5, "idle_seconds": 300, "idle_session_gap_seconds": 10})))
    return p.parse_args()


def finish(df: DataFrame, alert_type: str, threshold: float, unit: str) -> DataFrame:
    """Common alert shape; alert_id is deterministic so replays overwrite, never duplicate."""
    ts = F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    return df.select(
        F.concat_ws("|", "vehicle_id", F.lit(alert_type), ts).alias("alert_id"),
        "vehicle_id", "driver_id",
        F.lit(alert_type).alias("alert_type"),
        F.col("value").cast("double"),
        F.lit(float(threshold)).alias("threshold"),
        F.lit(unit).alias("unit"),
        "event_time", "lat", "lon",
    )


def speeding(clean: DataFrame, t: dict) -> DataFrame:
    """speed_mph > limit; max 1 per vehicle per minute; position of the fastest event."""
    agg = (
        clean.filter(F.col("speed_mph") > t["speeding_mph"])
        .groupBy("vehicle_id", F.window("event_time", "1 minute").alias("w"))
        .agg(
            F.max("speed_mph").alias("value"),
            F.max_by(F.struct("lat", "lon", "driver_id"), "speed_mph").alias("top"),
        )
        .select("vehicle_id", F.col("w.start").alias("event_time"), "value", "top.*")
    )
    return finish(agg, "SPEEDING", t["speeding_mph"], "mph")


def harsh_braking(clean: DataFrame, t: dict) -> DataFrame:
    """accel_mps2 <= limit; every event is its own alert."""
    hits = clean.filter(F.col("accel_mps2") <= t["harsh_brake_mps2"]).withColumn("value", F.col("accel_mps2"))
    return finish(hits, "HARSH_BRAKING", t["harsh_brake_mps2"], "mps2")


def excessive_idle(clean: DataFrame, t: dict) -> DataFrame:
    """Idle session (gap 10 s) longer than limit; 1 alert per session at its start position."""
    gap = "{} seconds".format(t["idle_session_gap_seconds"])
    agg = (
        clean.filter(F.col("is_idling"))
        .groupBy("vehicle_id", F.session_window("event_time", gap).alias("s"))
        .agg(
            F.count("*").alias("value"),  # 1 ping = 1 second (contract §2)
            F.min_by(F.struct("lat", "lon", "driver_id"), "event_time").alias("first"),
        )
        .filter(F.col("value") > t["idle_seconds"])
        .select("vehicle_id", F.col("s.start").alias("event_time"), "value", "first.*")
    )
    return finish(agg, "EXCESSIVE_IDLE", t["idle_seconds"], "seconds")


def main() -> None:
    args = parse_args()
    t = json.loads(args.thresholds)
    spark = build_spark_session("FleetJobB_Alerts", args.jdbc_url, args.jdbc_user, args.jdbc_password)

    clean = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.clean_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), get_clean_telemetry_schema()).alias("d"))
        .select("d.*")
        .filter(F.col("vehicle_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", args.watermark_delay)
    )

    alerts_sql = """
        INSERT INTO alerts (alert_id, vehicle_id, driver_id, alert_type, value, threshold, unit, event_time, lat, lon)
        VALUES (?, ?, ?, ?, ?::float8, ?::float8, ?, ?::timestamptz, ?::float8, ?::float8)
        ON CONFLICT (alert_id) DO UPDATE SET
            value = EXCLUDED.value, lat = EXCLUDED.lat, lon = EXCLUDED.lon"""

    def write(batch_df: DataFrame, batch_id: int) -> None:
        out = batch_df.select(*[iso(c) if c == "event_time" else c for c in ALERT_COLS]).persist()
        upsert_batch(out, args, alerts_sql)
        # ponytail: at-least-once to Kafka (a replayed batch re-publishes); Postgres stays exact via alert_id
        (out.select(F.col("vehicle_id").alias("key"), F.to_json(F.struct(*ALERT_COLS)).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap)
            .option("topic", args.alerts_topic)
            .save())
        out.unpersist()

    # append mode: windowed alerts are emitted once, after the watermark closes the window/session
    for name, df in [("speeding", speeding(clean, t)),
                     ("harsh_braking", harsh_braking(clean, t)),
                     ("excessive_idle", excessive_idle(clean, t))]:
        (df.writeStream.outputMode("append")
           .foreachBatch(write)
           .option("checkpointLocation", os.path.join(args.checkpoint_base, name))
           .queryName(name)
           .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
