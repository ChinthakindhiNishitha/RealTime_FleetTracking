Real-Time Fleet Tracking and Analytics System 🚛📍

A distributed real-time fleet monitoring system using Apache Kafka, Python, and Streamlit for live GPS tracking, overspeed detection, ETA calculation, and analytics visualization.

Features
🚚 Real-time vehicle tracking
📡 Kafka-based distributed streaming
🗺️ Live interactive map visualization
⚠️ Overspeed detection alerts
📈 Speed vs Time analytics
📍 Distance and ETA calculation
📊 Streamlit dashboard
🔄 Continuous live updates
Tech Stack
Python
Apache Kafka
Zookeeper
Streamlit
Folium
Plotly
Pandas
Kafka-Python
Project Structure
RealTime_FleetTracking/
│
├── producer.py
├── consumer.py
├── dashboard.py
├── requirements.txt
├── README.md
└── screenshots/
Fleet Tracking System - Execution Guide
1. Prerequisites

Ensure the following are installed:

Python ≥ 3.8
Java ≥ 8
pip

Check versions:

python --version
java --version
pip --version
2. First-Time Setup
2.1 Download Kafka
wget https://archive.apache.org/dist/kafka/3.4.0/kafka_2.13-3.4.0.tgz

tar -xzf kafka_2.13-3.4.0.tgz

mv kafka_2.13-3.4.0 kafka
2.2 Create Project Environment
mkdir fleet_tracking

cd fleet_tracking

python -m venv venv

Activate virtual environment:

Windows
venv\Scripts\activate
Linux / Mac
source venv/bin/activate
2.3 Install Dependencies

Create requirements.txt and install packages:

pip install -r requirements.txt
2.4 Create Required Files

Create:

producer.py
consumer.py
dashboard.py
3. Running the System
Step 1: Start Zookeeper
Linux / Mac
bin/zookeeper-server-start.sh config/zookeeper.properties
Windows
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
Step 2: Start Kafka Broker
Linux / Mac
bin/kafka-server-start.sh config/server.properties
Windows
bin\windows\kafka-server-start.bat config\server.properties
Step 3: Create Kafka Topic
Linux / Mac
bin/kafka-topics.sh --create --topic gps_tracking --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
Windows
bin\windows\kafka-topics.bat --create --topic gps_tracking --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
Step 4: Run Producer
python producer.py
Step 5: Run Consumer
python consumer.py
Step 6: Run Dashboard
streamlit run dashboard.py

Open browser:

http://localhost:8501
4. Verification

✅ Producer shows live GPS data
✅ Kafka receives streaming messages
✅ Consumer processes data successfully
✅ Dashboard displays:

Live vehicle map
Speed graphs
Distance tracking
Overspeed alerts
5. Troubleshooting
Problem	Solution
Port 9092 already in use	Kill existing Kafka process
Dashboard not showing data	Wait 20–30 seconds
ModuleNotFoundError	Reinstall requirements
Connection refused	Ensure Kafka and Zookeeper are running
Streamlit not opening	Run streamlit run dashboard.py again
6. Stopping the System

Stop services in this order:

Dashboard
Consumer
Producer
Kafka Broker
Zookeeper
7. Quick Start (Daily Use)
Terminal 1
zookeeper-server-start.sh config/zookeeper.properties
Terminal 2
kafka-server-start.sh config/server.properties
Terminal 3
python producer.py

Run simultaneously:

python consumer.py
Terminal 4
streamlit run dashboard.py
Dashboard Preview
📍 Live Vehicle Tracking Map
📈 Speed vs Time Graph
📊 Distance Analytics
⚠️ Overspeed Alert Logs
Future Enhancements
AI-based route prediction
Driver behavior analytics
Cloud deployment
Real GPS device integration
Multi-broker Kafka cluster
Mobile application support
