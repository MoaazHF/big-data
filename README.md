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
