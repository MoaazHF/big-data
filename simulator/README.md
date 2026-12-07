# Fleet Simulator

This script simulates trucks sending telematics data every second to the `fleet.telemetry.raw` Kafka topic (using `vehicle_id` as the key). Vehicles are read from `data/vehicles.csv` (repo root, contract §9). Messages follow `docs/contract.md` §3.

Setup and run commands (Linux + Windows): see the [main README](../README.md#run-the-simulator).

## Scenarios

`--scenario` changes how often each behaviour happens; `--duration N` stops after N seconds.

| Scenario | What it sends | What you should see |
|---|---|---|
| `normal` (default) | Mixed driving, ~2% broken records | Some of every alert, ~2% in DLQ |
| `speeding` | Every trip cruises at ~71 mph | `SPEEDING` alerts |
| `harsh_braking` | Every trip ends with a −5 m/s² stop | `HARSH_BRAKING` alerts |
| `idle` | Every stop is a 320–400 s idle | `EXCESSIVE_IDLE` alerts (first after ~3–4 min) |
| `bad_data` | 30% extra broken records | DLQ fills, `clean` gets only valid events |
| `clean` | Valid events only | No alerts, empty DLQ |
| `stress` | All of the above at high rates | Many alerts of every type, ~10% in DLQ |

Runner scripts (Kafka, 10 vehicles, real-time):

```bash
./run_scenario.sh speeding          # Linux / macOS, 300 s
./run_scenario.sh tour 300          # clean, speeding, harsh_braking, idle, bad_data: 300 s each
```

```powershell
.\run_scenario.ps1 speeding         # Windows
.\run_scenario.ps1 tour -Seconds 300
```

Override with `VEHICLES=25 SPEEDUP=5 ./run_scenario.sh normal`.
Runs shorter than ~300 s may end before any alert: vehicles start switched off and the first trip ends after 1-4 minutes.
Keep `SPEEDUP=1` when you run scenarios back to back: each run starts its event time at "now", and after a fast run
Spark's watermark is ahead of the clock, so its windows and alerts would drop the next run as late data.

## How to check if it works
- Run it without `--kafka` and make sure JSON messages show up in your terminal.
- When running with `--kafka`, open Kafka UI at <http://localhost:8085> and check the `fleet.telemetry.raw` topic to see the messages coming in.
