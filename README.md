# big-data

Project 18 — Real-time Commercial Fleet Fuel Efficiency Monitor
(Kafka → NiFi → Kafka → Spark Structured Streaming → PostgreSQL)

**Data contract:** [docs/contract.md](docs/contract.md) — build against it exactly.

| Path          | What                                      |
|---------------|-------------------------------------------|
| `contracts/`  | Avro DTOs: raw, clean, alert              |
| `db/`         | PostgreSQL schema                         |
| `docs/`       | Contract and project docs                 |
| `data/`       | `vehicles.csv` lookup (simulator + NiFi)  |
| `simulator/`  | Truck telemetry producer → Kafka          |
| `infra/`      | Docker Compose stack                      |

## Run the stack (Docker)

All commands run from `infra/`. Settings come from `infra/.env` (local demo defaults).
Needs Docker (Docker Desktop on Windows) and ~8 GB free RAM.

| Action | Command | What happens to data |
|--------|---------|----------------------|
| **Start** | `docker compose up -d` | Kept. First start creates topics, DB tables, loads `vehicles`, provisions Grafana. |
| **Stop**  | `docker compose down` | Kept (containers removed, volumes stay). |
| **Reset** | `docker compose down -v && docker compose up -d` | **Wiped**: Kafka messages, Postgres rows, NiFi state, Grafana edits. Init scripts run again. |

Check: `docker compose ps` → all `Up`, `kafka` and `postgres` `(healthy)`, `kafka-init` exited `0`.

| Service | URL / address | Login |
|---------|---------------|-------|
| Kafka UI | <http://localhost:8085> | — |
| NiFi | <https://localhost:8443/nifi> (accept the self-signed cert) | `admin` / `fleetadmin123` |
| Grafana | <http://localhost:3000> → Dashboards → Fleet | `admin` / `admin` |
| Spark master UI | <http://localhost:8081> | — |
| Kafka (from host) | `localhost:9092` | — |
| PostgreSQL (from host) | `localhost:5433`, db `fleet` | `fleet` / `fleet` |

Inside Docker, services use `kafka:29092` and `postgres:5432`, not the host ports.

**Gotchas**

- `db/schema.sql` and `db/02_load_vehicles.sql` run **only on an empty Postgres volume**. After changing them: Reset.
- Grafana dashboard = `dashboard/fleet-dashboard.json`. Edit in the UI, then *Export → Save to file* (do **not** tick "Export for sharing externally") and commit it.
- Upgrading from before PR #6 (Kafka volume moved): run once `docker compose rm -sf kafka kafka-init && docker volume rm infra_kafka_data && docker compose up -d`.
- Spark jars are committed in `infra/jars/`; `infra/download_jars.sh` re-downloads them if missing.

## Run the simulator

### 1. Start Kafka (once)

Same on Linux and Windows (Docker Desktop must be running on Windows):

```bash
cd infra
docker compose up -d kafka kafka-init kafka-ui
cd ..
```

### 2. Setup (once)

#### Linux / macOS

```bash
cd simulator
python3 -m venv .venv
.venv/bin/pip install kafka-python
```

#### Windows (PowerShell)

```powershell
cd simulator
python -m venv .venv
.venv\Scripts\pip install kafka-python
```

### 3. Run

| What                                   | Linux / macOS                                                     | Windows (PowerShell)                                                  |
|----------------------------------------|-------------------------------------------------------------------|-----------------------------------------------------------------------|
| Print to terminal only (no Kafka)      | `.venv/bin/python simulator.py`                                   | `.venv\Scripts\python simulator.py`                                   |
| Send to Kafka                          | `.venv/bin/python simulator.py --kafka`                           | `.venv\Scripts\python simulator.py --kafka`                           |
| Fewer vehicles, 5× faster              | `.venv/bin/python simulator.py --kafka --vehicles 10 --speedup 5` | `.venv\Scripts\python simulator.py --kafka --vehicles 10 --speedup 5` |

Options: `--vehicles N` (default 20, max 25 = rows in `data/vehicles.csv`), `--speedup X` (sends X times faster; `ts` still steps 1000 ms).

Press `Ctrl+C` to stop it.

Check: open Kafka UI at <http://localhost:8085> → topic `fleet.telemetry.raw` → messages arriving.

Run **one** simulator at a time: two runs share vehicle IDs and mix two timelines per vehicle.

## Run the full pipeline

**One command (Linux / macOS):** `./run_pipeline.sh` does every step below and prints the row counts.
Options: `./run_pipeline.sh <scenario> <seconds>` (default `stress 300`); `FRESH=1 ./run_pipeline.sh` empties the result tables first.

Order: stack → NiFi flow → Spark jobs → simulator.

### 1. NiFi flow (once per fresh `nifi_conf` volume)

NiFi UI → drag **Process Group** onto the canvas → upload icon → `nifi/fleet-etl.flow.json` → **Add**.
Right-click the group → **Enable all controller services** → **Start**.
The flow is saved in the `nifi_conf` volume and restarts by itself with the container.

### 2. Spark jobs (after every stack start)

Same command on Linux and Windows. Each job takes 1 of the worker's 2 cores.

```bash
# Job A: MPG + idle windows + vehicle_status
docker exec -d fleet-spark-master sh -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --jars $(ls /opt/spark/extra-jars/*.jar | paste -sd,) --driver-class-path /opt/spark/extra-jars/postgresql-42.7.3.jar /opt/spark/jobs/main.py > /tmp/joba.log 2>&1'

# Job B: alerts (demo thresholds: idle alert after 60 s instead of 300 s)
docker exec -d -e ALERT_THRESHOLDS='{"speeding_mph":65,"harsh_brake_mps2":-3.5,"idle_seconds":60,"idle_session_gap_seconds":10}' fleet-spark-master sh -c '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --jars $(ls /opt/spark/extra-jars/*.jar | paste -sd,) --driver-class-path /opt/spark/extra-jars/postgresql-42.7.3.jar /opt/spark/jobs/job_b.py > /tmp/jobb.log 2>&1'
```

Check: <http://localhost:8081> → 2 running apps. Logs: `docker exec fleet-spark-master tail -f /tmp/joba.log` (or `jobb.log`).
Both jobs start at the **latest** Kafka offset: start them before the simulator.

### 3. Simulator, then check the result

Start the simulator (above), wait ~2 minutes, then:

```bash
docker exec fleet_postgres psql -U fleet -d fleet -c "select 'mpg', count(*) from vehicle_mpg_window union all select 'idle', count(*) from vehicle_idle_window union all select 'status', count(*) from vehicle_status union all select 'alerts', count(*) from alerts"
```

All four counts grow; Grafana → Dashboards → Fleet shows the data.
