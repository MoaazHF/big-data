# big-data

Project 18 — Real-time Commercial Fleet Fuel Efficiency Monitor
(Kafka → NiFi → Kafka → Spark Structured Streaming → PostgreSQL)

**Data contract:** [docs/contract.md](docs/contract.md) — build against it exactly.

| Path          | What                                      |
|---------------|-------------------------------------------|
| `contracts/`  | Avro DTOs: raw, clean, alert              |
| `db/`         | PostgreSQL schema                         |
| `docs/`       | Contract and project docs                 |
| `data/`       | `vehicles.csv` lookup + sample generator  |

**Sample data (before simulator is live):** `python3 data/make_sample.py [minutes]` → `data/sample_raw.jsonl`
(25 vehicles, 1 Hz, 30 min default ≈ 45k valid + ~2% broken events; every alert type fires).
