"""
🚚 Real-Time Fleet Tracking Dashboard (FINAL + ALERT TIMESTAMPS)
"""

import streamlit as st
import pandas as pd
import folium
from streamlit_folium import folium_static
from folium import plugins
from kafka import KafkaConsumer
import json
from collections import defaultdict
import time
import plotly.express as px

# -------------------------------
# PAGE CONFIG
# -------------------------------
st.set_page_config(page_title="Fleet Tracker", layout="wide")

# -------------------------------
# CONFIG
# -------------------------------
KAFKA_TOPIC = "gps_tracking"
KAFKA_SERVER = "localhost:9092"
SPEED_LIMIT = 60

MAX_STORE = 500
MAX_ROUTE = 300

# -------------------------------
# SESSION STORAGE
# -------------------------------
if "data_store" not in st.session_state:
    st.session_state.data_store = []

if "routes" not in st.session_state:
    st.session_state.routes = defaultdict(list)

# -------------------------------
# KAFKA READER (SAFE)
# -------------------------------
def read_kafka():
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_SERVER,
            auto_offset_reset='latest',
            group_id="dashboard-group",
            consumer_timeout_ms=1000,
            session_timeout_ms=30000,
            request_timeout_ms=40000,
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )

        messages = consumer.poll(timeout_ms=1000)

        for tp, msgs in messages.items():
            for msg in msgs:
                data = msg.value

                # store data
                st.session_state.data_store.append(data)

                if len(st.session_state.data_store) > MAX_STORE:
                    st.session_state.data_store.pop(0)

                vid = data["device_id"]

                st.session_state.routes[vid].append({
                    "lat": data["latitude"],
                    "lon": data["longitude"],
                    "speed": data["speed_kmh"],
                    "timestamp": data["timestamp"],
                    "total_distance": data.get("total_distance_km", 0)
                })

                if len(st.session_state.routes[vid]) > MAX_ROUTE:
                    st.session_state.routes[vid].pop(0)

        consumer.close()

    except Exception as e:
        st.warning(f"⚠ Kafka reconnecting: {e}")

# -------------------------------
# READ DATA
# -------------------------------
read_kafka()

# -------------------------------
# LATEST DATA
# -------------------------------
latest = {}
for d in reversed(st.session_state.data_store):
    vid = d["device_id"]
    if vid not in latest:
        latest[vid] = d

# -------------------------------
# UI START
# -------------------------------
st.title("🗺️ Real-Time Fleet Tracking Dashboard")

if not latest:
    st.warning("⚠ No data yet... Start Producer & Kafka.")
    st.stop()

# -------------------------------
# MAP
# -------------------------------
st.subheader("📍 Live Vehicle Map")

first = list(latest.values())[0]

m = folium.Map(location=[first['latitude'], first['longitude']], zoom_start=12)

colors = ['blue', 'red', 'green', 'purple', 'orange']

for i, (vid, data) in enumerate(latest.items()):
    color = colors[i % len(colors)]
    route = st.session_state.routes.get(vid, [])

    # Route line
    if len(route) > 1:
        coords = [[p["lat"], p["lon"]] for p in route]
        folium.PolyLine(coords, color=color, weight=3).add_to(m)

    # Vehicle marker
    folium.Marker(
        [data['latitude'], data['longitude']],
        popup=f"{vid} | {data['speed_kmh']:.1f} km/h",
        icon=folium.Icon(color=color, icon="truck", prefix="fa")
    ).add_to(m)

plugins.Fullscreen().add_to(m)
folium_static(m)

# -------------------------------
# ANALYTICS
# -------------------------------
st.subheader("📊 Vehicle Analytics")

selected = st.selectbox("Select Vehicle", list(latest.keys()))
route = st.session_state.routes.get(selected, [])

if route and len(route) > 2:

    df = pd.DataFrame(route)
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors='coerce')

    # ---------------- GRAPH (WITH ALERT POINTS)
    st.markdown("### 📈 Speed vs Time (with Alerts)")

    fig1 = px.line(df, x="timestamp", y="speed")

    overspeed_points = df[df["speed"] > SPEED_LIMIT]

    fig1.add_scatter(
        x=overspeed_points["timestamp"],
        y=overspeed_points["speed"],
        mode='markers',
        name='Overspeed',
        marker=dict(size=10, symbol='circle')
    )

    st.plotly_chart(fig1, use_container_width=True)

    # ---------------- GRAPH 2
    st.markdown("### 📏 Distance vs Time")
    fig2 = px.line(df, x="timestamp", y="total_distance")
    st.plotly_chart(fig2, use_container_width=True)

    # ---------------- METRICS
    col1, col2, col3 = st.columns(3)

    col1.metric("Total Distance (km)", round(df["total_distance"].iloc[-1], 2))
    col2.metric("Max Speed", round(df["speed"].max(), 1))
    col3.metric("Avg Speed", round(df["speed"].mean(), 1))

    # ---------------- ALERT SUMMARY
    if not overspeed_points.empty:
        st.error(f"🚨 Overspeeding detected {len(overspeed_points)} times!")
    else:
        st.success("✅ No overspeeding")

    # ---------------- NEW: OVERSPEED LOG
    st.markdown("### 🚨 Overspeed Event Log")

    if not overspeed_points.empty:
        st.dataframe(
            overspeed_points[["timestamp", "speed"]]
            .sort_values(by="timestamp", ascending=False)
            .rename(columns={
                "timestamp": "Time",
                "speed": "Speed (km/h)"
            }),
            use_container_width=True
        )
    else:
        st.info("No overspeed events recorded.")

else:
    st.info("Waiting for enough data...")

# -------------------------------
# LIVE ALERTS
# -------------------------------
st.subheader("🚨 Live Alerts")

for vid, data in latest.items():
    if data.get("overspeed"):
        st.error(f"{vid} overspeeding ({data['speed_kmh']:.1f} km/h)")
    else:
        st.success(f"{vid} normal")

# -------------------------------
# AUTO REFRESH
# -------------------------------
time.sleep(3)
st.rerun()