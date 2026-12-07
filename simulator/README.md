# Fleet Simulator

This script simulates trucks sending telematics data every second to the `fleet.telemetry.raw` Kafka topic (using `vehicle_id` as the key). Vehicles are read from `data/vehicles.csv` (repo root, contract §9). Messages follow `docs/contract.md` §3.

Setup and run commands (Linux + Windows): see the [main README](../README.md#run-the-simulator).

## How to check if it works
- Run it without `--kafka` and make sure JSON messages show up in your terminal.
- When running with `--kafka`, open Kafka UI at <http://localhost:8085> and check the `fleet.telemetry.raw` topic to see the messages coming in.
