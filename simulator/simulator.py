
import argparse
import csv
import json
import os
import random
import time
from datetime import datetime, timezone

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
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        acks="all",
    )


os.makedirs("data", exist_ok=True)
file = open("data/vehicles.csv", "w", newline="")
writer = csv.writer(file)
writer.writerow(["vehicle_id", "driver", "depot", "vehicle_type"])

trucks = []
for number in range(1, args.vehicles + 1):
    name = "V" + str(number).zfill(3)                       
    writer.writerow([name, "driver_" + name,
                     random.choice(["Cairo", "Giza", "Alexandria"]),
                     random.choice(["truck", "bus"])])
    trucks.append({
        "name": name,
        "mood": "OFF",
        "timer": random.randint(1, 15),                    
        "speed": 0,                                        
        "old_speed": 0,
        "top": 60,                                           
        "brake": 5,                                          
        "km": random.randint(10000, 200000),                 
        "lat": 30.0 + random.random() / 5,
        "lon": 31.2 + random.random() / 5,
    })
file.close()

print("Trucks are driving!")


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
                t["top"] = 115                              
            else:
                t["top"] = random.randint(40, 90)

        elif t["mood"] == "DRIVING":
            t["speed"] = min(t["speed"] + 3, t["top"])      
            if t["timer"] <= 0:
                t["mood"] = "BRAKING"
                if random.randint(1, 3) == 1:
                    t["brake"] = 15                         
                    t["brake"] = 5

        elif t["mood"] == "BRAKING":
            t["speed"] = max(0, t["speed"] - t["brake"])     #
            if t["speed"] == 0:
                t["timer"] = random.randint(10, 100)
                if random.randint(1, 10) <= 7:
                    t["mood"] = "IDLE"
                else:
                    t["mood"] = "OFF"

        
        km = t["speed"] / 3600
        t["km"] = t["km"] + km
        t["lat"] = t["lat"] + km / 150
        t["lon"] = t["lon"] + km / 150

        
        if t["mood"] == "OFF":
            rpm, fuel, ignition = 0, 0, "OFF"
        elif t["mood"] == "IDLE":
            rpm, fuel, ignition = random.randint(600, 900), random.uniform(2, 3.5), "ON"
        else:
            rpm, fuel, ignition = 1000 + t["speed"] * 15, 8 + t["speed"] * 0.3, "ON"

        
        message = {
            "vehicle_id": t["name"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "lat": round(t["lat"], 6),
            "lon": round(t["lon"], 6),
            "speed_kmh": t["speed"],
            "rpm": rpm,
            "fuel_rate_lph": round(fuel, 2),
            "ignition": ignition,
            "odometer_km": round(t["km"], 3),
            "accel_mps2": round((t["speed"] - t["old_speed"]) / 3.6, 2),
        }


        if random.random() < 0.02:
            if random.randint(1, 2) == 1:
                message["rpm"] = None
            else:
                message["speed_kmh"] = -10

    
        if args.kafka:
            producer.send(topic, key=t["name"], value=message)
        else:
            print(json.dumps(message))

    if args.kafka:
        producer.flush()
    time.sleep(1.0 / args.speedup)
