"""Vehicle GPS Telemetry Data Generator"""
import json, math, os, random, time, uuid
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("TOPIC_NAME", "vehicle-telemetry")
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", 50))

CITIES = {
    "New York":    (40.477, 40.917, -74.259, -73.700),
    "Los Angeles": (33.703, 34.337, -118.668, -118.155),
    "Chicago":     (41.644, 42.023, -87.940, -87.524),
    "Houston":     (29.523, 30.110, -95.789, -95.015),
}
VEHICLE_TYPES = ["sedan", "suv", "truck", "bus", "motorcycle"]
ROAD_TYPES    = ["highway", "arterial", "residential", "expressway"]

def generate_vehicle_fleet(n=100):
    return [{"vehicle_id": str(uuid.uuid4())[:8], "vehicle_type": random.choice(VEHICLE_TYPES),
             "city": random.choice(list(CITIES.keys())), "lat": None, "lon": None,
             "speed": 0.0, "heading": random.uniform(0, 360)} for _ in range(n)]

def update_vehicle(v):
    city = v["city"]
    lat_min, lat_max, lon_min, lon_max = CITIES[city]
    if v["lat"] is None:
        v["lat"] = random.uniform(lat_min, lat_max)
        v["lon"] = random.uniform(lon_min, lon_max)
    v["heading"] = (v["heading"] + random.uniform(-10, 10)) % 360
    speed_kmh = random.uniform(20, 120)
    dist = speed_kmh / 111000 * (1/3600) * 10
    v["lat"] += dist * math.cos(math.radians(v["heading"]))
    v["lon"] += dist * math.sin(math.radians(v["heading"]))
    v["lat"] = max(lat_min, min(lat_max, v["lat"]))
    v["lon"] = max(lon_min, min(lon_max, v["lon"]))
    v["speed"] = speed_kmh
    return v

def build_event(v):
    road_type = random.choice(ROAD_TYPES)
    speed_limit = {"highway": 120, "expressway": 100, "arterial": 60, "residential": 40}[road_type]
    event = {
        "event_id": str(uuid.uuid4()), "vehicle_id": v["vehicle_id"],
        "vehicle_type": v["vehicle_type"], "timestamp": datetime.utcnow().isoformat(),
        "latitude": round(v["lat"], 6), "longitude": round(v["lon"], 6),
        "speed": round(v["speed"], 2), "heading": round(v["heading"], 2),
        "acceleration": round(random.uniform(-3, 3), 2),
        "engine_temp": round(random.uniform(70, 100), 1),
        "fuel_level": round(random.uniform(10, 100), 1),
        "rpm": round(random.uniform(800, 4000)),
        "road_type": road_type, "speed_limit": speed_limit,
        "city": v["city"], "is_anomaly": False, "anomaly_injected": None,
    }
    if random.random() < 0.03:
        atype = random.choice(["speeding", "harsh_braking", "engine_overheat"])
        if atype == "speeding": event["speed"] = random.uniform(180, 250)
        elif atype == "harsh_braking": event["acceleration"] = random.uniform(-8, -5)
        elif atype == "engine_overheat": event["engine_temp"] = random.uniform(120, 150)
        event["is_anomaly"] = True
        event["anomaly_injected"] = atype
    return event

def main():
    from kafka.errors import NoBrokersAvailable
    for attempt in range(15):
        try:
            p = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS); p.close(); break
        except NoBrokersAvailable:
            print(f"Waiting for Kafka... {attempt+1}/15"); time.sleep(5)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"), acks="all", retries=3)

    fleet = generate_vehicle_fleet(100)
    interval = 1.0 / EVENTS_PER_SECOND
    total_sent = 0
    print(f"Streaming {EVENTS_PER_SECOND} events/sec to '{TOPIC_NAME}'...")
    while True:
        v = random.choice(fleet)
        v = update_vehicle(v)
        event = build_event(v)
        producer.send(TOPIC_NAME, key=event["vehicle_id"], value=event)
        total_sent += 1
        if total_sent % 1000 == 0:
            print(f"Sent {total_sent} events")
        time.sleep(interval)

if __name__ == "__main__":
    main()
