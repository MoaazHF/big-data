import argparse
import csv
import json
import math
import random
import time
import uuid
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--vehicles", type=int, default=20)
parser.add_argument("--speedup", type=float, default=1.0)
parser.add_argument("--kafka", action="store_true")
args = parser.parse_args()

topic = "fleet.telemetry.raw"

if args.kafka:
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda s: s.encode("utf-8"),   # we send already-encoded JSON (or broken JSON on purpose)
        acks="all",
    )

# vehicles come from the contract lookup file (data/vehicles.csv), never generated here
vehicles_csv = Path(__file__).resolve().parent.parent / "data" / "vehicles.csv"
with open(vehicles_csv) as f:
    vehicles = list(csv.DictReader(f))[:args.vehicles]

trucks = []
for v in vehicles:
    trucks.append({
        "name": v["vehicle_id"],
        "mood": "OFF",
        "timer": random.randint(1, 15),
        "speed": 0.0,
        "old_speed": 0.0,
        "top": 60,
        "brake": 5,
        "km": random.randint(10000, 200000),
        "lat": 30.0 + random.random() / 5,
        "lon": 31.2 + random.random() / 5,
        "heading": random.uniform(0, 2 * math.pi),
    })

# event time: starts now, +1000 ms per tick no matter the --speedup (contract §2)
ts = int(time.time()) * 1000

print("Trucks are driving!")


def send(key, text):
    if args.kafka:
        producer.send(topic, key=key, value=text)
    else:
        print(text)


def broken(message):
    """Contract §3: null field, negative speed, bad ignition, unknown vehicle, invalid JSON."""
    bad = dict(message, event_id=str(uuid.uuid4()))
    kind = random.choice(["null", "neg_speed", "ignition", "unknown_vid", "bad_json"])
    if kind == "null":
        bad[random.choice(["engine_rpm", "lat", "speed_kmh", "ts"])] = None
    elif kind == "neg_speed":
        bad["speed_kmh"] = -10.0
    elif kind == "ignition":
        bad["ignition"] = "MAYBE"
    elif kind == "unknown_vid":
        bad["vehicle_id"] = "TRK-999"
    else:
        return json.dumps(bad)[:-7]                       # cut off -> invalid JSON
    return json.dumps(bad)


while True:
    for t in trucks:

        t["old_speed"] = t["speed"]
        t["timer"] = t["timer"] - 1

        if t["mood"] == "OFF" and t["timer"] <= 0:
            t["mood"] = "IDLE"
            t["timer"] = random.randint(10, 100)
        elif t["mood"] == "IDLE" and t["timer"] <= 0:
            t["mood"] = "DRIVING"
            t["timer"] = random.randint(60, 120)
            if random.randint(1, 4) == 1:
                t["top"] = 115                              # ~71 mph -> SPEEDING
            else:
                t["top"] = random.randint(40, 90)

        elif t["mood"] == "DRIVING":
            t["speed"] = min(t["speed"] + 3, t["top"])
            if t["timer"] <= 0:
                t["mood"] = "BRAKING"
                if random.randint(1, 3) == 1:
                    t["brake"] = 18                         # -5 m/s^2 -> HARSH_BRAKING
                else:
                    t["brake"] = 5

        elif t["mood"] == "BRAKING":
            t["speed"] = max(0.0, t["speed"] - t["brake"])
            if t["speed"] == 0:
                t["timer"] = random.randint(10, 100)
                if random.randint(1, 10) <= 7:
                    t["mood"] = "IDLE"
                    if random.randint(1, 5) == 1:
                        t["timer"] = random.randint(320, 400)   # long idle -> EXCESSIVE_IDLE
                else:
                    t["mood"] = "OFF"

        km = t["speed"] / 3600
        t["km"] = t["km"] + km
        t["heading"] = t["heading"] + random.uniform(-0.1, 0.1)   # wander, don't drive off the map
        t["lat"] = t["lat"] + km * math.cos(t["heading"]) / 111.32
        t["lon"] = t["lon"] + km * math.sin(t["heading"]) / (111.32 * math.cos(math.radians(t["lat"])))

        if t["mood"] == "OFF":
            rpm, fuel, ignition = 0, 0.0, "OFF"
        elif t["mood"] == "IDLE":
            rpm, fuel, ignition = random.randint(600, 900), random.uniform(2, 3.5), "ON"
        else:
            rpm, fuel, ignition = int(1000 + t["speed"] * 15), 8 + t["speed"] * 0.3, "ON"

        message = {
            "event_id": str(uuid.uuid4()),
            "vehicle_id": t["name"],
            "ts": ts,
            "lat": round(t["lat"], 6),
            "lon": round(t["lon"], 6),
            "speed_kmh": round(float(t["speed"]), 1),
            "engine_rpm": rpm,
            "fuel_rate_lph": round(fuel, 2),
            "ignition": ignition,
            "odometer_km": round(t["km"], 3),
            "accel_mps2": round((t["speed"] - t["old_speed"]) / 3.6, 2),
        }
        send(t["name"], json.dumps(message))

        # ~2% extra broken records for the DLQ; the valid event above is still sent
        if random.random() < 0.02:
            send(t["name"], broken(message))

    ts = ts + 1000
    if args.kafka:
        producer.flush()
    time.sleep(1.0 / args.speedup)
