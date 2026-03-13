# 🚦 Real-Time Streaming Analytics Pipeline

A production-grade **real-time data engineering pipeline** that processes high-volume web traffic events using **Apache Kafka**, **Apache Spark Structured Streaming**, **Flask**, and **Plotly** — all orchestrated with **Docker Compose**.

---

## 🏗️ Architecture

```
Data Generator
  (Python producer)
       │
       ▼  [web-traffic topic]
  Apache Kafka
       │
       ▼
 Spark Structured Streaming
  ├── Windowed metrics (30s windows)
  ├── Anomaly detection
  └── Top endpoints analysis
       │
       ├──► [traffic-analytics topic]
       └──► [traffic-anomalies topic]
                │
                ▼
          Flask REST API
          + Redis cache
                │
                ▼
       Plotly Live Dashboard
         (auto-refreshes 5s)
```

---

## 📦 Components

| Service | Tech | Port | Purpose |
|---------|------|------|---------|
| `data-generator` | Python | — | Simulates 50 req/s web traffic with injected anomalies |
| `kafka` | Confluent Kafka 7.4 | 9092 | Message broker |
| `zookeeper` | Confluent ZK | 2181 | Kafka coordination |
| `kafka-ui` | Provectus UI | 8080 | Browse Kafka topics |
| `spark-master` | Bitnami Spark 3.4 | 8081 | Streaming job master |
| `spark-worker` | Bitnami Spark 3.4 | — | Streaming job executor |
| `flask-api` | Flask 3.0 | 5000 | REST API + Live Dashboard |
| `redis` | Redis 7 | 6379 | Metrics cache |

---

## 🚀 Getting Started

### Prerequisites
- Docker Desktop (or Docker Engine + Compose plugin)
- 8GB RAM recommended

### Run the pipeline

```bash
# Clone the repo
git clone https://github.com/herezlovic/streaming-analytics-pipeline.git
cd streaming-analytics-pipeline

# Start all services
docker compose up --build

# In a new terminal, submit the Spark job
docker exec spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  /opt/spark-apps/streaming_job.py
```

### Access dashboards

| URL | Description |
|-----|-------------|
| http://localhost:5000 | 📊 Live Analytics Dashboard |
| http://localhost:8080 | 🔍 Kafka Topic Browser |
| http://localhost:8081 | ⚡ Spark Master UI |

---

## 📊 Dashboard Features

- **KPI cards**: requests/30s, error rate %, avg response time, anomaly count
- **Request volume chart**: area chart of traffic over time
- **Error rate trend**: real-time error % per window
- **Response time chart**: latency trend
- **Anomaly breakdown**: pie chart by anomaly type
- **Live anomaly table**: latest flagged events with severity badges

---

## 🔍 Anomaly Detection

The `anomaly_detection/detector.py` module runs four detection strategies:

| Strategy | Trigger | Severity |
|----------|---------|----------|
| **DDoS** | >20 req/s from single IP | CRITICAL |
| **Brute Force** | 10+ consecutive 401s on `/auth` | HIGH |
| **Data Exfiltration** | Response >200KB | HIGH |
| **Port Scan** | IP hits >15 unique endpoints | MEDIUM |
| **Slow Response** | Response time >5000ms | LOW |

---

## 🌊 Traffic Generator

Produces realistic web traffic events at configurable rate (default: 50/s):
- Normal traffic: mix of GET/POST/PUT across realistic endpoints
- Anomaly injection: ~3% of events are anomalous (DDoS, brute force, port scan, exfiltration)

---

## 🧪 Running Tests

```bash
pip install pytest
pytest tests/ -v
```

---

## ⚙️ Configuration

| Env Var | Default | Description |
|---------|---------|-------------|
| `EVENTS_PER_SECOND` | 50 | Traffic generator rate |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker address |
| `REDIS_HOST` | `redis` | Redis host |

---

## 📄 License

MIT
