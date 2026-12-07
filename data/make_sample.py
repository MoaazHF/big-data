"""Generate contract v1.0 sample data (stdlib only, deterministic).

  python3 data/make_sample.py [minutes]   -> data/vehicles.csv, data/sample_raw.jsonl

Offline stand-in for the simulator: lets NiFi / Spark / DB work start before Kafka is wired.
Every vehicle gets scripted episodes so each alert type fires: SPEEDING, HARSH_BRAKING, EXCESSIVE_IDLE.
"""
import csv, json, math, random, sys, uuid
from pathlib import Path

OUT = Path(__file__).parent
START_MS = 1796630400000  # 2026-12-07T08:00:00Z
DEPOTS = {"CAIRO-NORTH": (30.1200, 31.2400), "CAIRO-SOUTH": (29.9600, 31.2500),
          "GIZA-WEST": (30.0100, 31.1300), "NASR-CITY": (30.0600, 31.3400)}
VEHICLES = [(f"TRK-{i:03d}", "TRUCK", f"DRV-{i:03d}", list(DEPOTS)[(i - 1) % 4]) for i in range(1, 21)] + \
           [(f"BUS-{i:03d}", "BUS", f"DRV-{20 + i:03d}", list(DEPOTS)[(i + 1) % 4]) for i in range(1, 6)]
BROKEN_RATE = 0.02


def drive(vid, depot, seconds, rng):
    """Yield valid raw events for one vehicle, 1 Hz. Phases: parked -> idle -> drive (+ episodes)."""
    lat, lon = DEPOTS[depot]
    lat, lon = lat + rng.uniform(-.02, .02), lon + rng.uniform(-.02, .02)
    heading, speed, odo = rng.uniform(0, 2 * math.pi), 0.0, rng.uniform(5_000, 200_000)
    idle_at = rng.randint(60, seconds // 2)          # one long idle (> 300 s) per vehicle
    cruise, burst_end = rng.uniform(55, 85), 0
    for t in range(seconds):
        ignition = "OFF" if t < 20 else "ON"         # first 20 s parked
        target = 0.0 if t < 40 or idle_at <= t < idle_at + 330 else cruise
        if t % 240 == 120:                           # speeding burst every 4 min
            burst_end = t + 60
        if t < burst_end and target:
            target = 112.0                           # ~69.6 mph > 65
        if t % 300 == 200 and speed > 40:            # harsh brake: -18 km/h in 1 s = -5 m/s^2
            new = speed - 18
        else:
            new = speed + max(-6.0, min(4.0, target - speed)) + (rng.uniform(-.8, .8) if target else 0)
        new = max(0.0, min(new, 130.0))
        accel = (new - speed) / 3.6
        speed = new
        heading += rng.uniform(-.05, .05)
        d = speed / 3.6                               # metres this second
        lat += d * math.cos(heading) / 111_320
        lon += d * math.sin(heading) / (111_320 * math.cos(math.radians(lat)))
        odo += d / 1000
        on = ignition == "ON"
        rpm = int(min(2500, 700 + speed * 15 + rng.randint(-30, 30))) if on else 0
        fuel = round(max(0.5, 2.5 + 0.25 * speed + max(0, accel) * 8 + rng.uniform(-.3, .3)), 2) if on else 0.0
        yield {"event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)), "vehicle_id": vid,
               "ts": START_MS + t * 1000, "lat": round(lat, 6), "lon": round(lon, 6),
               "speed_kmh": round(speed, 1), "engine_rpm": rpm, "fuel_rate_lph": fuel,
               "ignition": ignition, "odometer_km": round(odo, 3), "accel_mps2": round(accel, 2)}


def broken(ev, rng):
    """Contract §3: null field, negative speed, bad ignition, unknown vehicle, invalid JSON."""
    ev = dict(ev, event_id=str(uuid.UUID(int=rng.getrandbits(128), version=4)))
    kind = rng.choice(["null", "neg_speed", "ignition", "unknown_vid", "bad_json"])
    if kind == "null":
        ev[rng.choice(["lat", "speed_kmh", "vehicle_id", "ts"])] = None
    elif kind == "neg_speed":
        ev["speed_kmh"] = -abs(ev["speed_kmh"]) - 5
    elif kind == "ignition":
        ev["ignition"] = "MAYBE"
    elif kind == "unknown_vid":
        ev["vehicle_id"] = "TRK-999"
    else:
        return json.dumps(ev)[:-7]                    # truncated -> unparsable
    return json.dumps(ev)


def main(minutes=30):
    rng = random.Random(18)
    with open(OUT / "vehicles.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["vehicle_id", "vehicle_type", "driver_id", "depot"])
        w.writerows(VEHICLES)
    streams = [drive(v, d, minutes * 60, rng) for v, _, _, d in VEHICLES]
    n = bad = 0
    with open(OUT / "sample_raw.jsonl", "w") as f:
        for second in zip(*streams):                  # interleave by ts, like a live feed
            for ev in second:
                f.write(json.dumps(ev) + "\n"); n += 1
                if rng.random() < BROKEN_RATE:
                    f.write(broken(ev, rng) + "\n"); bad += 1
    print(f"{len(VEHICLES)} vehicles, {n} valid + {bad} broken events -> {OUT / 'sample_raw.jsonl'}")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 30)
