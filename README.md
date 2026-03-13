# 🚗 Real-Time Streaming Analytics Pipeline

A production-grade **real-time data engineering pipeline** that streams vehicle GPS telemetry through **Apache Kafka → Apache Spark Structured Streaming → Redis → Flask API → Plotly Dash Dashboard**, with built-in anomaly detection.

---

## 🏗️ Architecture

```
┌─────────────────┐     ┌───────────┐     ┌──────────────────────┐
│  Data Generator │────▶│   Kafka   │────▶│   Spark Streaming    │
│  100 vehicles   │     │  Topic:   │     │  - Windowed agg.     │
│  50 events/sec  │     │ telemetry │     │  - Anomaly detection │
└─────────────────┘     └───────────┘     └──────────┬───────────┘
                                                       │
                                               ┌───────▼───────┐
                                               │     Redis     │
                                               │  (results +   │
                                               │   anomalies)  │
                                               └───────┬───────┘
                                                       │
                                          ┌────────────▼────────────┐
                                          │       Flask API          │
                                          │  /api/cities/all/stats   │
                                          │  /api/anomalies          │
                                          │  /api/metrics/overview   │
                                          └────────────┬────────────┘
                                                       │
                                          ┌────────────▼────────────┐
                                          │    Plotly Dash           │
                                          │  Real-time dashboard     │
                                          │  Auto-refresh 3s         │
                                          └─────────────────────────┘
```

---

## 📁 Project Structure

```
streaming-analytics-pipeline/
├── data_generator/          # Kafka producer — simulates 100 vehicles
│   ├── generator.py
│   ├── Dockerfile
│   └── requirements.txt
├── spark/                   # Spark Structured Streaming job
│   ├── streaming_job.py
│   ├── submit_spark_job.sh
│   └── requirements.txt
├── anomaly_detection/       # Rule-based + statistical anomaly detection
│   └── detector.py
├── flask_api/               # REST API serving Redis results
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/               # Plotly Dash real-time dashboard
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── tests/                   # Unit tests
│   └── test_anomaly_detection.py
├── .github/workflows/
│   └── ci.yml               # GitHub Actions CI
├── docker-compose.yml
└── README.md
```

---

## 🚀 Quick Start

### Prerequisites
- Docker + Docker Compose
- 8GB RAM recommended

### Run the full pipeline

```bash
# Clone
git clone https://github.com/herezlovic/streaming-analytics-pipeline.git
cd streaming-analytics-pipeline

# Start all services
docker-compose up -d

# Wait ~30 seconds for Kafka/Spark to initialize, then submit the Spark job
bash spark/submit_spark_job.sh
```

### Access the services

| Service | URL | Description |
|---------|-----|-------------|
| **Dashboard** | http://localhost:8050 | Live Plotly dashboard |
| **Flask API** | http://localhost:5000 | REST API |
| **Kafka UI** | http://localhost:8080 | Kafka topic browser |
| **Spark UI** | http://localhost:8081 | Spark job monitoring |

---

## 📊 What the Pipeline Does

### Data Generation
Simulates a fleet of 100 vehicles across 4 US cities (New York, Los Angeles, Chicago, Houston), each emitting GPS coordinates, speed, acceleration, engine temperature, fuel level, and RPM at 50 events/second. 3% of events have injected anomalies.

### Anomaly Detection
Two-layer detection system:
- **Rule-based**: speeding (>130% of speed limit), harsh braking (<-4.5 m/s²), engine overheat (>110°C), low fuel, RPM overrev
- **Statistical**: Z-score outlier detection per vehicle using a rolling window baseline

### Spark Aggregations
1-minute sliding windows (30-second slide) computing average/max speed, vehicle counts, anomaly rates, and engine temperature per city.

### Dashboard Metrics
- Active cities & vehicle counts
- Average and max speed by city
- Anomaly type distribution (pie chart)
- Engine temperature with overheat threshold
- Live anomaly event feed

---

## 🧪 Running Tests

```bash
pip install pytest
pytest tests/ -v
```

---

## ⚙️ Configuration

Key environment variables (set in `docker-compose.yml`):

| Variable | Default | Description |
|----------|---------|-------------|
| `EVENTS_PER_SECOND` | 50 | Generator throughput |
| `KAFKA_BOOTSTRAP_SERVERS` | kafka:29092 | Kafka address |
| `REDIS_HOST` | redis | Redis hostname |
| `TOPIC_NAME` | vehicle-telemetry | Kafka topic |

---

## 📄 License

MIT
