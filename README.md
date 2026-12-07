# Real-time Commercial Fleet Fuel Efficiency Monitor

**Big Data course: Project 18**

A streaming pipeline that receives live telematics from a fleet of trucks and buses, cleans it, and computes three results in real time:

1. **Engine idling time** per vehicle.
2. **Miles per gallon (MPG)** over rolling time windows.
3. **Rule-based alerts** for speeding, harsh braking and excessive idling.

Results are stored in PostgreSQL and shown on a live Grafana dashboard.

![Grafana dashboard](docs/screenshots/grafana-dashboard.png)

---

## Contents

1. [Architecture](#1-architecture)
2. [Technology stack](#2-technology-stack)
3. [Repository structure](#3-repository-structure)
4. [Getting started](#4-getting-started)
5. [Running the pipeline step by step](#5-running-the-pipeline-step-by-step)
6. [Pipeline stages](#6-pipeline-stages)
7. [Alert rules](#7-alert-rules)
8. [Service addresses](#8-service-addresses)
9. [Troubleshooting](#9-troubleshooting)
10. [Documentation](#10-documentation)
11. [Team](#11-team)

---

## 1. Architecture

```text
 Python simulator
        │
        ▼
 Kafka: fleet.telemetry.raw
        │
        ▼
 NiFi ETL  (validate → enrich → derive units → format time)
        │                              │
        ▼                              ▼
 Kafka: fleet.telemetry.clean    Kafka: fleet.telemetry.dlq  (rejected records)
        │
        ▼
 Spark Structured Streaming
   ├── Job A: MPG windows, idle windows, last position ──► PostgreSQL
   └── Job B: alert rules ──────────────────────────────► PostgreSQL + Kafka: fleet.alerts
                                                               │
                                                               ▼
                                                        Grafana dashboard
```

**Data source.** No free public live truck-telematics API exists. The source is a Python simulator that publishes realistic vehicle events, including deliberate faults. This is a design decision, not a shortcut: it lets the team inject known events and check that each one is detected.

**Data contract.** Every topic, field, unit, valid range and table is defined in [docs/contract.md](docs/contract.md). All components are built against it.

---

## 2. Technology stack

| Component | Version | Role |
|---|---|---|
| Apache Kafka (KRaft mode) | 3.7.2 | Message broker between every stage |
| Kafka UI (Provectus) | latest | Inspect topics and messages |
| Apache NiFi | 1.25.0 | ETL from the raw topic to the clean and DLQ topics |
| Apache Spark (PySpark) | 3.5.1 | Structured Streaming analytics and alerts |
| PostgreSQL | 16 | Storage for results and alerts |
| Grafana | latest | Live dashboard |
| Python + kafka-python | 3.11+ | Telematics simulator |
| Docker Compose | latest | Runs every service on one machine |

---

## 3. Repository structure

| Path | Contents |
|---|---|
| `simulator/` | Telematics simulator and scenario runner scripts |
| `nifi/` | NiFi flow definition (`fleet-etl.flow.json`) |
| `spark/` | Spark Job A (`main.py`) and Job B (`job_b.py`) |
| `db/` | Database schema, vehicle seed script, analytic queries, test helpers |
| `dashboard/` | Grafana dashboard definition |
| `contracts/` | Avro schemas for the raw, clean and alert events |
| `data/` | `vehicles.csv` lookup file, sample raw events |
| `infra/` | Docker Compose stack, settings (`.env`), Grafana provisioning, Spark jars |
| `docs/` | Data contract, system design, pipeline documentation, screenshots |
| `run_pipeline.sh` | Runs the whole pipeline with one command |

---

## 4. Getting started

### Prerequisites

- Docker (Docker Desktop on Windows) and at least **8 GB of free RAM**.
- Python 3.11 or newer, for the simulator.

### Run everything with one command (Linux / macOS)

```bash
./run_pipeline.sh
```

The script starts the stack, imports and starts the NiFi flow, submits both Spark jobs, runs the simulator and prints the number of rows written to each table.

| Option | Effect |
|---|---|
| `./run_pipeline.sh <scenario> <seconds>` | Choose a simulator scenario and its duration (default `stress 300`) |
| `FRESH=1 ./run_pipeline.sh` | Empty the result tables before the run |

Then open the dashboard at <http://localhost:3000> and set the time range to the last 15 minutes. On Windows, follow the manual steps in [section 5](#5-running-the-pipeline-step-by-step).

---

## 5. Running the pipeline step by step

Run the steps in this order: **stack → NiFi flow → Spark jobs → simulator**.

### Step 1: Start the stack

All commands run from `infra/`. Settings are read from `infra/.env` (local demo defaults).

| Action | Command | Effect on data |
|---|---|---|
| **Start** | `docker compose up -d` | Kept. The first start creates the Kafka topics and database tables, loads the vehicles and provisions Grafana. |
| **Stop** | `docker compose down` | Kept. Containers are removed; volumes remain. |
| **Reset** | `docker compose down -v && docker compose up -d` | **Deleted**: Kafka messages, database rows, NiFi flow and state, Grafana edits. |

Check: `docker compose ps` shows every service `Up`, `kafka` and `postgres` as `(healthy)`, and `kafka-init` exited with code `0`.

### Step 2: Import the NiFi flow

Needed once, and again after a reset.

1. Open the NiFi UI and drag a **Process Group** onto the canvas.
2. Click the upload icon, select `nifi/fleet-etl.flow.json` and click **Add**.
3. Right-click the group, choose **Enable all controller services**, then **Start**.

The flow is saved in the `nifi_conf` volume and restarts automatically with the container.

### Step 3: Submit the Spark jobs

Needed after every stack start. The commands are the same on Linux and Windows. Each job uses one of the worker's two cores.

```bash
# Job A: MPG windows, idle windows, last position
docker exec -d fleet-spark-master sh -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --jars $(ls /opt/spark/extra-jars/*.jar | paste -sd,) --driver-class-path /opt/spark/extra-jars/postgresql-42.7.3.jar /opt/spark/jobs/main.py > /tmp/joba.log 2>&1'

# Job B: alerts (demo thresholds: idle alert after 60 s instead of 300 s)
docker exec -d -e ALERT_THRESHOLDS='{"speeding_mph":65,"harsh_brake_mps2":-3.5,"idle_seconds":60,"idle_session_gap_seconds":10}' fleet-spark-master sh -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --jars $(ls /opt/spark/extra-jars/*.jar | paste -sd,) --driver-class-path /opt/spark/extra-jars/postgresql-42.7.3.jar /opt/spark/jobs/job_b.py > /tmp/jobb.log 2>&1'
```

Check: the Spark master UI at <http://localhost:8081> lists two running applications. Logs: `docker exec fleet-spark-master tail -f /tmp/joba.log` (or `jobb.log`).

Both jobs read Kafka from the **latest** offset, so start them before the simulator.

### Step 4: Run the simulator

**Setup (once):**

| Linux / macOS | Windows (PowerShell) |
|---|---|
| `cd simulator` | `cd simulator` |
| `python3 -m venv .venv` | `python -m venv .venv` |
| `.venv/bin/pip install kafka-python` | `.venv\Scripts\pip install kafka-python` |

**Run** (from `simulator/`):

| Purpose | Linux / macOS | Windows (PowerShell) |
|---|---|---|
| Print events only (no Kafka) | `.venv/bin/python simulator.py` | `.venv\Scripts\python simulator.py` |
| Send events to Kafka | `.venv/bin/python simulator.py --kafka` | `.venv\Scripts\python simulator.py --kafka` |
| 10 vehicles, 5× faster | `.venv/bin/python simulator.py --kafka --vehicles 10 --speedup 5` | `.venv\Scripts\python simulator.py --kafka --vehicles 10 --speedup 5` |

| Option | Meaning |
|---|---|
| `--vehicles N` | Number of vehicles (default 20, maximum 25 = rows in `data/vehicles.csv`) |
| `--speedup X` | Send X times faster; event timestamps still advance 1 s per event |
| `--scenario NAME` | `normal`, `speeding`, `harsh_braking`, `idle`, `bad_data`, `clean` or `stress` |
| `--duration N` | Stop after N seconds (default: run until `Ctrl+C`) |

Scenarios and the runner scripts (`run_scenario.sh`, `run_scenario.ps1`) are described in [simulator/README.md](simulator/README.md). Run only **one** simulator at a time: two runs share vehicle IDs and would mix two timelines per vehicle.

### Step 5: Verify the result

Wait about two minutes, then count the rows in each result table:

```bash
docker exec fleet_postgres psql -U fleet -d fleet -c "select 'mpg', count(*) from vehicle_mpg_window union all select 'idle', count(*) from vehicle_idle_window union all select 'status', count(*) from vehicle_status union all select 'alerts', count(*) from alerts"
```

All four counts should grow, and the Grafana dashboard (**Dashboards → Fleet**) should show the data.

---

## 6. Pipeline stages

### 6.1 Ingestion: simulator → Kafka

The simulator sends one event per vehicle per second to `fleet.telemetry.raw`, keyed by `vehicle_id`. Using the vehicle as the key keeps each vehicle's events in one partition, in order. About 2% of events are deliberately broken (null fields, negative speed, unknown vehicle) so that the validation stage has something to catch.

![Kafka raw topic](docs/screenshots/kafka-raw-topic.png)

### 6.2 ETL: NiFi

The `fleet-etl` flow consumes the raw topic and:

1. **Validates** each record against the contract's rules (contract §3).
2. **Enriches** it with `vehicle_type`, `driver_id` and `depot` from `vehicles.csv`.
3. **Derives** imperial units and the idling flag (contract §4).
4. **Formats** the event time as ISO-8601.

Valid records go to `fleet.telemetry.clean`. Invalid or unknown-vehicle records go unchanged to `fleet.telemetry.dlq`.

![NiFi flow](docs/screenshots/nifi-flow.png)

| Clean topic | Dead-letter queue (DLQ) |
|---|---|
| ![Kafka clean topic](docs/screenshots/kafka-clean-topic.png) | ![Kafka DLQ topic](docs/screenshots/kafka-dlq-topic.png) |

### 6.3 Analytics: Spark Structured Streaming

Both jobs read `fleet.telemetry.clean` using event time with a 30-second watermark, and upsert into PostgreSQL so a recomputed window replaces its earlier row.

| Job | Logic | Output |
|---|---|---|
| **Job A**: `spark/main.py` | MPG over a 5-minute window sliding every 1 minute: miles = max − min odometer, gallons = sum of fuel rate ÷ 3600. MPG is empty while the vehicle is stopped. Idle seconds per 1-minute window. Last known position per vehicle. | `vehicle_mpg_window`, `vehicle_idle_window`, `vehicle_status` |
| **Job B**: `spark/job_b.py` | Speeding and harsh-braking row filters; idle sessions with a 10-second gap. | `alerts`, Kafka `fleet.alerts` |

![Spark master](docs/screenshots/spark-master.png)

### 6.4 Storage and dashboard: PostgreSQL + Grafana

The schema ([db/schema.sql](db/schema.sql)) and the vehicle list are loaded automatically the first time PostgreSQL starts. The Grafana data source and dashboard are provisioned automatically. The dashboard has four panels: idle leaderboard, MPG per vehicle, alert feed and last GPS position.

Analytic queries for the report (worst MPG, idle hours per vehicle and depot, alerts per driver and per hour) are in [db/queries/analytics.sql](db/queries/analytics.sql).

---

## 7. Alert rules

| Alert | Rule |
|---|---|
| `SPEEDING` | `speed_mph > 65`; at most one alert per vehicle per minute |
| `HARSH_BRAKING` | `accel_mps2 ≤ −3.5` |
| `EXCESSIVE_IDLE` | Continuous idling longer than 300 s (60 s in the live demo) |

Thresholds are passed to Job B through the `ALERT_THRESHOLDS` environment variable.

---

## 8. Service addresses

| Service | Address | Login |
|---|---|---|
| Grafana | <http://localhost:3000> → Dashboards → Fleet | `admin` / `admin` |
| Kafka UI | <http://localhost:8085> | none |
| NiFi | <https://localhost:8443/nifi> (accept the self-signed certificate) | `admin` / `fleetadmin123` |
| Spark master UI | <http://localhost:8081> | none |
| Kafka (from the host) | `localhost:9092` | none |
| PostgreSQL (from the host) | `localhost:5433`, database `fleet` | `fleet` / `fleet` |

Inside Docker, services connect to `kafka:29092` and `postgres:5432`, not the host ports. These credentials are local demo defaults; change them in `infra/.env` before running on a shared network.

---

## 9. Troubleshooting

- **Schema changes are not applied.** `db/schema.sql` and `db/02_load_vehicles.sql` run only on an empty database volume. After changing them, reset the stack.
- **Dashboard changes are lost.** The dashboard is stored in `dashboard/fleet-dashboard.json`. After editing it in Grafana, use *Export → Save to file* (leave "Export for sharing externally" unticked) and commit the file.
- **No alerts after a short run.** Vehicles start switched off, and the first trip ends after 1–4 minutes. Run a scenario for at least 300 s.
- **A second run produces no new windows.** Keep `--speedup 1` when running scenarios back to back. A faster run moves Spark's watermark ahead of the clock, so the next run's events are dropped as late data. `run_pipeline.sh` avoids this by recreating the Spark containers.
- **Upgrading from before PR #6** (Kafka volume moved): run once `docker compose rm -sf kafka kafka-init && docker volume rm infra_kafka_data && docker compose up -d`.
- **Spark jars missing.** They are committed in `infra/jars/`; `infra/download_jars.sh` downloads them again.

---

## 10. Documentation

| Document | Contents |
|---|---|
| [docs/contract.md](docs/contract.md) | Data contract: topics, fields, units, validation, formulas, tables |
| [docs/system-design.pdf](docs/system-design.pdf) | System design |
| [docs/Fleet_Pipeline_Documentation.pdf](docs/Fleet_Pipeline_Documentation.pdf) | Full pipeline documentation |
| [docs/pipeline.excalidraw](docs/pipeline.excalidraw) | Pipeline diagrams (open in [excalidraw.com](https://excalidraw.com)) |
| [simulator/README.md](simulator/README.md) | Simulator scenarios and runner scripts |

---

## 11. Team

| Member | Responsibility |
|---|---|
| Moaaz | Data contract, integration, end-to-end testing |
| Marwan | Infrastructure (Docker Compose) |
| Mohammed | Telematics simulator and Kafka producer |
| Hazem | NiFi ETL flow |
| Abdelrahman | Spark Job A: MPG and idling analytics |
| Ram | Spark Job B: alert engine |
| Alaa | Database, dashboard, report |
