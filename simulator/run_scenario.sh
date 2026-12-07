#!/usr/bin/env bash
# Send one simulator scenario to Kafka (fleet.telemetry.raw).
# Usage: ./run_scenario.sh <scenario|tour> [seconds]
#   scenarios: normal speeding harsh_braking idle bad_data clean stress
#   tour:      clean -> speeding -> harsh_braking -> idle -> bad_data, one after another
# Env: VEHICLES (default 10), SPEEDUP (default 1; >1 pushes event time ahead of the clock)
set -euo pipefail
cd "$(dirname "$0")"

SCENARIO="${1:-}"
SECONDS_PER_RUN="${2:-300}"
VEHICLES="${VEHICLES:-10}"
SPEEDUP="${SPEEDUP:-1}"
PY=".venv/bin/python"

run() {
  echo "== $1 for ${SECONDS_PER_RUN}s (vehicles=$VEHICLES, speedup=$SPEEDUP)"
  "$PY" simulator.py --kafka --scenario "$1" --vehicles "$VEHICLES" --speedup "$SPEEDUP" --duration "$SECONDS_PER_RUN"
}

case "$SCENARIO" in
  normal|speeding|harsh_braking|idle|bad_data|clean|stress) run "$SCENARIO" ;;
  tour) for s in clean speeding harsh_braking idle bad_data; do run "$s"; done ;;
  *) echo "Usage: $0 <normal|speeding|harsh_braking|idle|bad_data|clean|stress|tour> [seconds]"; exit 1 ;;
esac
