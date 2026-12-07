# Fleet Simulator

This script simulates trucks sending telematics data every second to the `fleet.telemetry.raw` Kafka topic (using `vehicle_id` as the key). Vehicles are read from `data/vehicles.csv` (repo root, contract §9). Messages follow `docs/contract.md` §3.

## Setup
Install the kafka library first:
```bash
pip install kafka-python
```

## How to run

To test it without Kafka (just prints the messages in the terminal):
```bash
python simulator.py
```

To send data to Kafka (make sure docker-compose is running first):
```bash
python simulator.py --kafka
```

You can also change the number of trucks or make it run faster:
```bash
python simulator.py --kafka --vehicles 10 --speedup 5
```

Press `Ctrl+C` to stop it.

## How to check if it works
- Run it without `--kafka` and make sure JSON messages show up in your terminal.
- When running with `--kafka`, open Kafka UI in the browser and check the `fleet.telemetry.raw` topic to see the messages coming in.