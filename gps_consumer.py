"""
GPS Consumer for Shipment Tracking
Enhanced for:
- Speed graphs 📈
- Distance tracking 📏
- Overspeed alerts 🚨
- FIXED Kafka polling (Windows safe)
"""

from kafka import KafkaConsumer
import json
import os
from collections import defaultdict
from dotenv import load_dotenv
import time

load_dotenv()

# -------------------------------
# Data Stores
# -------------------------------
gps_data_store = []
vehicle_routes = defaultdict(list)

MAX_STORE = 300
MAX_ROUTE = 300

# -------------------------------
# Kafka Setup (FIXED)
# -------------------------------
def setup_kafka_consumer():
    try:
        consumer = KafkaConsumer(
            os.getenv('KAFKA_TOPIC', 'gps_tracking'),
            bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id="fleet-group",

            # ✅ CRITICAL FIXES
            consumer_timeout_ms=1000,   # prevents infinite blocking
            request_timeout_ms=30000,
            session_timeout_ms=10000,

            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        print("✅ Connected to Kafka consumer")
        return consumer
    except Exception as e:
        print(f"⚠ Kafka error: {e}")
        return None


# -------------------------------
# Processing Logic
# -------------------------------
def process_gps_data(data):
    global gps_data_store, vehicle_routes

    # Store latest
    gps_data_store.append(data)
    if len(gps_data_store) > MAX_STORE:
        gps_data_store.pop(0)

    vid = data["device_id"]

    # Store route history
    vehicle_routes[vid].append({
        "lat": data["latitude"],
        "lon": data["longitude"],
        "timestamp": data["timestamp"],
        "speed": data["speed_kmh"],
        "eta": data.get("eta_minutes", 0),
        "overspeed": data.get("overspeed", False)
    })

    if len(vehicle_routes[vid]) > MAX_ROUTE:
        vehicle_routes[vid].pop(0)


# -------------------------------
# MAIN
# -------------------------------
def main():
    print("=" * 60)
    print("📍 GPS CONSUMER STARTED")
    print("=" * 60)

    consumer = setup_kafka_consumer()

    if not consumer:
        print("❌ Kafka not available")
        return

    print("Listening for GPS data...\n")

    try:
        while True:
            try:
                messages = consumer.poll(timeout_ms=1000)

                if not messages:
                    continue

                for tp, msgs in messages.items():
                    for msg in msgs:
                        data = msg.value

                        process_gps_data(data)

                        vid = data["device_id"]
                        speed = data["speed_kmh"]

                        alert = "🚨 OVERSPEED!" if data.get("overspeed") else ""

                        print(f"[{data['timestamp']}] {vid} | "
                              f"{speed:.1f} km/h {alert}")

            except Exception as e:
                print(f"⚠ Runtime error (recovering): {e}")
                time.sleep(2)

    except KeyboardInterrupt:
        print("\n🛑 Consumer stopped")
        consumer.close()
        print("✅ Clean shutdown")


if __name__ == "__main__":
    main()