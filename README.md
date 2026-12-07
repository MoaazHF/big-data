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
