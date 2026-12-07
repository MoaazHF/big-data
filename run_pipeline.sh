#!/usr/bin/env bash
# Run the whole pipeline end to end with one command.
# Usage: ./run_pipeline.sh [scenario] [seconds]      (default: stress 300)
#   300 s is the minimum for every alert type: vehicles start switched off, the first trip ends after ~1-4 min
#   scenario: normal speeding harsh_braking idle bad_data clean stress tour  (see simulator/README.md)
#   FRESH=1 ./run_pipeline.sh ...   also empties the result tables first
# Steps: stack up -> NiFi flow (import if missing) -> fresh Spark jobs A + B -> simulator -> row counts.
set -euo pipefail
cd "$(dirname "$0")"
set -a; . infra/.env; set +a

SCENARIO="${1:-stress}"
SECONDS_PER_RUN="${2:-300}"
NIFI=https://localhost:8443/nifi-api
JOBS=/opt/spark/jobs
SUBMIT='/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --jars $(ls /opt/spark/extra-jars/*.jar | paste -sd,) --driver-class-path /opt/spark/extra-jars/postgresql-42.7.3.jar'
THRESHOLDS='{"speeding_mph":65,"harsh_brake_mps2":-3.5,"idle_seconds":60,"idle_session_gap_seconds":10}'

step() { echo; echo "==> $*"; }
wait_for() {  # wait_for <description> <command...>
  local what=$1; shift
  for _ in $(seq 1 60); do "$@" >/dev/null 2>&1 && return 0; sleep 5; done
  echo "Timed out waiting for $what" >&2; exit 1
}
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

step "1/6 Starting the stack"
(cd infra && docker compose up -d)
wait_for "Kafka"      sh -c 'docker inspect -f "{{.State.Health.Status}}" fleet-kafka | grep -q healthy'
wait_for "PostgreSQL" sh -c 'docker inspect -f "{{.State.Health.Status}}" fleet_postgres | grep -q healthy'
wait_for "NiFi"       curl -skf -o /dev/null https://localhost:8443/nifi/

step "2/6 NiFi flow"
TOKEN=$(curl -sk -X POST "$NIFI/access/token" --data-urlencode "username=$NIFI_USERNAME" --data-urlencode "password=$NIFI_PASSWORD")
AUTH="Authorization: Bearer $TOKEN"
ROOT_FLOW=$(curl -sk -H "$AUTH" "$NIFI/flow/process-groups/root")
PG=$(echo "$ROOT_FLOW" | json '"".join(g["id"] for g in d["processGroupFlow"]["flow"]["processGroups"] if g["component"]["name"]=="fleet-etl")')
if [ -z "$PG" ]; then
  ROOT=$(echo "$ROOT_FLOW" | json 'd["processGroupFlow"]["id"]')
  PG=$(curl -sk -H "$AUTH" -F groupName=fleet-etl -F positionX=0 -F positionY=0 \
        -F "clientId=$(curl -sk -H "$AUTH" "$NIFI/flow/client-id")" -F "file=@nifi/fleet-etl.flow.json" \
        "$NIFI/process-groups/$ROOT/process-groups/upload" | json 'd["id"]')
  echo "Imported nifi/fleet-etl.flow.json"
fi
curl -sk -o /dev/null -H "$AUTH" -H 'Content-Type: application/json' -X PUT "$NIFI/flow/process-groups/$PG/controller-services" -d "{\"id\":\"$PG\",\"state\":\"ENABLED\"}"
sleep 5
curl -sk -o /dev/null -H "$AUTH" -H 'Content-Type: application/json' -X PUT "$NIFI/flow/process-groups/$PG" -d "{\"id\":\"$PG\",\"state\":\"RUNNING\"}"
echo "fleet-etl running"

step "3/6 Fresh Spark containers (clears old checkpoints and watermark)"
(cd infra && docker compose up -d --force-recreate spark-master spark-worker)
wait_for "Spark worker" sh -c 'curl -sf http://localhost:8081/json/ | grep -q "\"aliveworkers\" : 1"'

if [ "${FRESH:-0}" = 1 ]; then
  step "Emptying result tables"
  docker exec fleet_postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "TRUNCATE vehicle_mpg_window, vehicle_idle_window, vehicle_status, alerts"
fi

step "4/6 Submitting Spark Job A (analytics) and Job B (alerts)"
docker exec -d fleet-spark-master sh -c "$SUBMIT $JOBS/main.py > /tmp/joba.log 2>&1"
docker exec -d -e ALERT_THRESHOLDS="$THRESHOLDS" fleet-spark-master sh -c "$SUBMIT $JOBS/job_b.py > /tmp/jobb.log 2>&1"
wait_for "2 running Spark apps" sh -c 'curl -sf http://localhost:8081/json/ | grep -o "\"state\" : \"RUNNING\"" | wc -l | grep -qx 2'
sleep 20   # streaming queries subscribe to Kafka (latest offset) before data arrives
echo "Jobs running: http://localhost:8081"

step "5/6 Simulator: $SCENARIO (${SECONDS_PER_RUN}s per scenario)"
[ -x simulator/.venv/bin/python ] || { python3 -m venv simulator/.venv && simulator/.venv/bin/pip install -q kafka-python; }
simulator/run_scenario.sh "$SCENARIO" "$SECONDS_PER_RUN"
sleep 45   # let the 30 s watermark close the last windows

step "6/6 Result"
docker exec fleet_postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
  SELECT 'vehicle_mpg_window' AS table_or_alert, count(*) FROM vehicle_mpg_window
  UNION ALL SELECT 'vehicle_idle_window', count(*) FROM vehicle_idle_window
  UNION ALL SELECT 'vehicle_status', count(*) FROM vehicle_status
  UNION ALL SELECT 'alert ' || alert_type, count(*) FROM alerts GROUP BY alert_type"
echo "Dashboard: http://localhost:3000 (time range: last 15 minutes). Spark jobs keep running until the next run."
