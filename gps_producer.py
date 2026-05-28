"""
GPS Producer for Shipment Tracking
Enhanced with:
- Overspeed alerts 🚨
- Distance covered tracking 📏
- Better analytics support 📊
"""

import requests
import json
import time
import random
import os
from datetime import datetime
from kafka import KafkaProducer
from dotenv import load_dotenv

# Load env
load_dotenv()

# Config
API_KEY = os.getenv('GEOLINKER_API_KEY')
API_URL = "https://www.circuitdigest.cloud/geolinker"
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'gps_tracking')
KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

SPEED_LIMIT = 60  # 🚨 km/h

# Vehicles
VEHICLES = [
    {"id": "TRUCK-001", "name": "Delivery Truck 1"},
    {"id": "TRUCK-002", "name": "Delivery Truck 2"},
    {"id": "VAN-003", "name": "Courier Van"},
    {"id": "BIKE-004", "name": "Express Bike"}
]

# Destinations
DESTINATIONS = {
    "TRUCK-001": {"lat": 40.7580, "lon": -73.9855},
    "TRUCK-002": {"lat": 40.7488, "lon": -73.9683},
    "VAN-003": {"lat": 40.7128, "lon": -74.0060},
    "BIKE-004": {"lat": 40.7282, "lon": -73.9942}
}

# Start points
START_POINTS = {
    "TRUCK-001": {"lat": 40.6800, "lon": -74.0500},
    "TRUCK-002": {"lat": 40.6900, "lon": -74.0300},
    "VAN-003": {"lat": 40.7000, "lon": -74.0100},
    "BIKE-004": {"lat": 40.7200, "lon": -73.9800}
}

# State
vehicle_positions = {v["id"]: START_POINTS[v["id"]].copy() for v in VEHICLES}
distance_covered = {v["id"]: 0 for v in VEHICLES}


# ---------------- UTIL ---------------- #

def haversine(lat1, lon1, lat2, lon2):
    from math import radians, sin, cos, sqrt, asin
    R = 6371
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon/2)**2
    return 2 * R * asin(sqrt(a))


def update_position(cur_lat, cur_lon, dest_lat, dest_lon, speed):
    distance = haversine(cur_lat, cur_lon, dest_lat, dest_lon)

    if distance < 0.1:
        return dest_lat, dest_lon, True, 0

    move = (speed / 3600) * 10
    ratio = move / max(distance, 0.001)

    new_lat = cur_lat + (dest_lat - cur_lat) * ratio
    new_lon = cur_lon + (dest_lon - cur_lon) * ratio

    step_distance = haversine(cur_lat, cur_lon, new_lat, new_lon)

    return new_lat, new_lon, False, step_distance


def send_to_geolinker(device_id, lat, lon, timestamp, speed):
    payload = {
        "device_id": device_id,
        "timestamp": [timestamp],
        "lat": [lat],
        "long": [lon],
        "payload": [{"speed_kmh": speed}]
    }

    headers = {"Authorization": API_KEY}

    try:
        requests.post(API_URL, json=payload, headers=headers)
        return True
    except:
        return False


def setup_kafka():
    try:
        return KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except:
        return None


# ---------------- MAIN ---------------- #

def main():
    print("🚚 PRODUCER STARTED")

    kafka = setup_kafka()
    arrived = {v["id"]: False for v in VEHICLES}

    while True:
        for v in VEHICLES:
            vid = v["id"]

            if arrived[vid]:
                continue

            cur = vehicle_positions[vid]
            dest = DESTINATIONS[vid]

            speed = random.uniform(30, 80)

            new_lat, new_lon, done, step_dist = update_position(
                cur["lat"], cur["lon"],
                dest["lat"], dest["lon"],
                speed
            )

            # update position
            vehicle_positions[vid]["lat"] = new_lat
            vehicle_positions[vid]["lon"] = new_lon

            # update total distance
            distance_covered[vid] += step_dist

            if done:
                arrived[vid] = True
                print(f"✅ {vid} ARRIVED")
                continue

            remaining = haversine(new_lat, new_lon, dest["lat"], dest["lon"])
            eta = (remaining / speed) * 60 if speed > 0 else 999

            overspeed = speed > SPEED_LIMIT

            timestamp = datetime.now().strftime("%H:%M:%S")

            data = {
                "device_id": vid,
                "device_name": v["name"],
                "latitude": new_lat,
                "longitude": new_lon,
                "speed_kmh": speed,
                "overspeed": overspeed,
                "distance_step_km": step_dist,
                "total_distance_km": distance_covered[vid],
                "eta_minutes": eta,
                "timestamp": timestamp
            }

            send_to_geolinker(vid, new_lat, new_lon, timestamp, speed)

            if kafka:
                kafka.send(KAFKA_TOPIC, data)

            alert = "🚨" if overspeed else ""
            print(f"{vid} | {speed:.1f} km/h {alert} | Dist: {distance_covered[vid]:.2f} km")

        if kafka:
            kafka.flush()

        time.sleep(5)


if __name__ == "__main__":
    main()