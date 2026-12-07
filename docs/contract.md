# Data Contract — Project 18 Fleet Fuel Efficiency Monitor

Single source of truth for every message, field, unit and table.
Nobody renames/retypes a field alone. Change = whole team agrees → edit this file → bump version.

**Version:** 1.0

---

## 1. Pipeline and topics

```
simulator ──► fleet.telemetry.raw ──► NiFi ──► fleet.telemetry.clean ──► Spark ──► PostgreSQL
                                        └────► fleet.telemetry.dlq             └──► fleet.alerts
```

| Topic                   | Producer  | Consumer        | Key          | Value              | Schema file                |
|-------------------------|-----------|-----------------|--------------|--------------------|----------------------------|
| `fleet.telemetry.raw`   | simulator | NiFi            | `vehicle_id` | JSON (UTF-8)       | `contracts/raw.avsc`       |
| `fleet.telemetry.clean` | NiFi      | Spark A, B      | `vehicle_id` | JSON (UTF-8)       | `contracts/clean.avsc`     |
| `fleet.telemetry.dlq`   | NiFi      | humans (debug)  | `vehicle_id` | original raw JSON  | none (raw, maybe broken)   |
| `fleet.alerts`          | Spark B   | dashboard / any | `vehicle_id` | JSON (UTF-8)       | `contracts/alert.avsc`     |

All topics: 3 partitions, replication factor 1.
Key = `vehicle_id` → all events of one vehicle go to one partition → stay in order.

## 2. Global rules

- Encoding: one JSON object per Kafka message, UTF-8, no wrapping array.
- Field names: `snake_case`. Enum values: `UPPER_CASE`.
- Time: UTC only.
  - raw `ts` = epoch **milliseconds** (long).
  - clean/alert times = ISO-8601 string `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'` → e.g. `2026-12-02T19:14:05.000Z`.
- Sampling: **1 event per vehicle per second of event time.** `ts` of a vehicle increases by exactly 1000 each event.
  Simulator speed-up changes only how fast events are sent, never the `ts` step.
- `vehicle_id` format: `TRK-001`…`TRK-999` (trucks), `BUS-001`…`BUS-999` (buses).

## 3. Raw event — `fleet.telemetry.raw`

Produced by simulator. Metric units (like a real device).

| Field           | Type   | Unit / values       | Valid range                   |
|-----------------|--------|---------------------|-------------------------------|
| `event_id`      | string | UUID v4             | not null                      |
| `vehicle_id`    | string | `TRK-007`           | regex `^(TRK\|BUS)-\d{3}$`    |
| `ts`            | long   | epoch ms, UTC       | not null, > 0                 |
| `lat`           | double | degrees             | -90 … 90                      |
| `lon`           | double | degrees             | -180 … 180                    |
| `speed_kmh`     | double | km/h                | 0 … 200                       |
| `engine_rpm`    | int    | rpm                 | 0 … 4000 (0 when ignition OFF)|
| `fuel_rate_lph` | double | litres / hour       | 0 … 150 (0 when ignition OFF) |
| `ignition`      | string | `ON` / `OFF`        | exactly these two             |
| `odometer_km`   | double | km, cumulative      | ≥ 0, never decreases          |
| `accel_mps2`    | double | m/s², − = braking   | -15 … 10                      |

Example:
```json
{"event_id":"6f1c2a9e-3b7d-4c1e-9a52-0d8e4f7b1c33","vehicle_id":"TRK-007","ts":1764702845000,
 "lat":30.04442,"lon":31.23571,"speed_kmh":72.4,"engine_rpm":1650,"fuel_rate_lph":18.2,
 "ignition":"ON","odometer_km":10432.731,"accel_mps2":-0.4}
```

Simulator must also inject (≈2% of events) broken records for the DLQ:
null field, negative speed, `ignition:"MAYBE"`, unknown `vehicle_id`, invalid JSON.

## 4. Clean event — `fleet.telemetry.clean`

Produced by NiFi. = all raw fields (except `ts`) + derived + enrichment. **No nulls.**

| Field            | Type    | Source / rule                                                        |
|------------------|---------|----------------------------------------------------------------------|
| `event_id`       | string  | copy                                                                 |
| `vehicle_id`     | string  | copy                                                                 |
| `event_time`     | string  | `ts` → ISO-8601 UTC                                                  |
| `lat`, `lon`     | double  | copy                                                                 |
| `speed_kmh`      | double  | copy                                                                 |
| `speed_mph`      | double  | `speed_kmh × 0.621371`, 2 decimals                                   |
| `engine_rpm`     | int     | copy                                                                 |
| `fuel_rate_lph`  | double  | copy                                                                 |
| `fuel_rate_gph`  | double  | `fuel_rate_lph × 0.264172`, 4 decimals (US gallons/hour)             |
| `ignition`       | string  | copy                                                                 |
| `odometer_km`    | double  | copy                                                                 |
| `odometer_mi`    | double  | `odometer_km × 0.621371`, 3 decimals                                 |
| `accel_mps2`     | double  | copy                                                                 |
| `is_idling`      | boolean | `ignition == "ON" AND speed_kmh < 3 AND engine_rpm > 0`              |
| `vehicle_type`   | string  | lookup `data/vehicles.csv` → `TRUCK` / `BUS`                         |
| `driver_id`      | string  | lookup `data/vehicles.csv` → e.g. `DRV-014`                          |
| `depot`          | string  | lookup `data/vehicles.csv` → e.g. `CAIRO-NORTH`                      |

Example:
```json
{"event_id":"6f1c2a9e-3b7d-4c1e-9a52-0d8e4f7b1c33","vehicle_id":"TRK-007",
 "event_time":"2026-12-02T19:14:05.000Z","lat":30.04442,"lon":31.23571,
 "speed_kmh":72.4,"speed_mph":44.99,"engine_rpm":1650,"fuel_rate_lph":18.2,"fuel_rate_gph":4.8079,
 "ignition":"ON","odometer_km":10432.731,"odometer_mi":6482.471,"accel_mps2":-0.4,
 "is_idling":false,"vehicle_type":"TRUCK","driver_id":"DRV-014","depot":"CAIRO-NORTH"}
```

## 5. DLQ — `fleet.telemetry.dlq`

Any raw message that breaks a rule in §3, fails to parse, or has a `vehicle_id` not in `vehicles.csv`.
Value = original raw message **unchanged**. NiFi may add Kafka header `dlq_reason` (free text).

## 6. Alert — `fleet.alerts` and table `alerts`

| Field          | Type   | Rule                                                                 |
|----------------|--------|----------------------------------------------------------------------|
| `alert_id`     | string | `vehicle_id + "\|" + alert_type + "\|" + event_time` (deterministic → replay-safe) |
| `vehicle_id`   | string |                                                                      |
| `driver_id`    | string |                                                                      |
| `alert_type`   | string | `SPEEDING` / `HARSH_BRAKING` / `EXCESSIVE_IDLE`                      |
| `value`        | double | measured value (see table below)                                     |
| `threshold`    | double | limit that was broken                                                |
| `unit`         | string | `mph` / `mps2` / `seconds`                                           |
| `event_time`   | string | ISO-8601 UTC — when it happened (see below)                          |
| `lat`, `lon`   | double | position at `event_time`                                             |

| `alert_type`     | Fires when                              | `value`                 | `event_time`            | Dedup                                        |
|------------------|-----------------------------------------|-------------------------|-------------------------|----------------------------------------------|
| `SPEEDING`       | `speed_mph > 65`                        | max speed_mph in minute | start of 1-min window   | max 1 per vehicle per minute                 |
| `HARSH_BRAKING`  | `accel_mps2 <= -3.5`                    | accel_mps2              | event_time of the event | none (each brake = 1 alert)                  |
| `EXCESSIVE_IDLE` | continuous idling > 300 s (demo: 60 s)  | idle session seconds    | session start           | 1 per idle session (session_window gap 10 s) |

For `SPEEDING`, `lat`/`lon` = position of the fastest event in the window.
For `EXCESSIVE_IDLE`, `lat`/`lon` = position at session start.

Thresholds are config values, not hard-coded:
```json
{"speeding_mph": 65, "harsh_brake_mps2": -3.5, "idle_seconds": 300, "idle_session_gap_seconds": 10}
```

Example:
```json
{"alert_id":"TRK-007|SPEEDING|2026-12-02T19:14:00.000Z","vehicle_id":"TRK-007","driver_id":"DRV-014",
 "alert_type":"SPEEDING","value":71.3,"threshold":65.0,"unit":"mph",
 "event_time":"2026-12-02T19:14:00.000Z","lat":30.05121,"lon":31.24410}
```

## 7. Spark output metrics

**MPG (Job A)** — sliding window 5 min, slide 1 min, per `vehicle_id`, watermark 30 s on `event_time`.
```
miles   = max(odometer_mi) - min(odometer_mi)
gallons = sum(fuel_rate_gph) / 3600          -- 1 sample = 1 second
mpg     = miles / gallons   if gallons >= 0.001 and miles >= 0.1   else NULL
```

**Idling (Job A)** — tumbling window 1 min, per `vehicle_id`.
```
idle_seconds = count(rows where is_idling = true)
cumulative idle per vehicle = SUM(idle_seconds) in SQL
```

**Last position (Job A)** — latest row per vehicle per micro-batch → upsert `vehicle_status`.

All PostgreSQL writes: `foreachBatch` + JDBC → upsert on primary key (replay-safe).

## 8. PostgreSQL tables

DDL: `db/schema.sql`.

| Table                 | Primary key                    | Written by                                 |
|-----------------------|--------------------------------|--------------------------------------------|
| `vehicles`            | `vehicle_id`                   | loaded from `data/vehicles.csv`            |
| `vehicle_mpg_window`  | (`vehicle_id`, `window_start`) | Spark A                                    |
| `vehicle_idle_window` | (`vehicle_id`, `window_start`) | Spark A                                    |
| `vehicle_status`      | `vehicle_id`                   | Spark A                                    |
| `alerts`              | `alert_id`                     | Spark B                                    |

## 9. Lookup file — `data/vehicles.csv`

Written by simulator owner. Read by NiFi (`LookupRecord`) and loaded into `vehicles` table.
```
vehicle_id,vehicle_type,driver_id,depot
TRK-001,TRUCK,DRV-001,CAIRO-NORTH
BUS-001,BUS,DRV-021,GIZA-WEST
```

## 10. Spark read schema (PySpark)

```python
from pyspark.sql.types import *

CLEAN_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("event_time", StringType()),   # to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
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
])
```
