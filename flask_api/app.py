"""
Flask REST API + real-time dashboard.
- Consumes from Kafka topics
- Stores metrics in Redis
- Serves live Plotly dashboard
- Exposes REST endpoints for metrics and anomalies
"""

import os
import json
import threading
from datetime import datetime, timedelta
from collections import deque
from flask import Flask, jsonify, render_template_string
from kafka import KafkaConsumer
import redis

app = Flask(__name__)

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
REDIS_HOST      = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT      = int(os.getenv('REDIS_PORT', 6379))

# In-memory circular buffers (also backed by Redis)
metrics_buffer   = deque(maxlen=100)
anomalies_buffer = deque(maxlen=500)

try:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()
    USE_REDIS = True
except Exception:
    USE_REDIS = False
    print("Redis not available, using in-memory only")


def save_to_redis(key, data, ttl=3600):
    if USE_REDIS:
        try:
            r.lpush(key, json.dumps(data))
            r.ltrim(key, 0, 499)
            r.expire(key, ttl)
        except Exception:
            pass


def kafka_consumer_thread(topic, buffer, redis_key):
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id=f'flask-{topic}',
            consumer_timeout_ms=1000,
        )
        for message in consumer:
            data = message.value
            buffer.append(data)
            save_to_redis(redis_key, data)
    except Exception as e:
        print(f"Kafka consumer error ({topic}): {e}")


def start_consumers():
    t1 = threading.Thread(target=kafka_consumer_thread,
                          args=('traffic-analytics', metrics_buffer, 'metrics'), daemon=True)
    t2 = threading.Thread(target=kafka_consumer_thread,
                          args=('traffic-anomalies', anomalies_buffer, 'anomalies'), daemon=True)
    t1.start()
    t2.start()


# ── REST API ──────────────────────────────────────────────

@app.route('/api/metrics', methods=['GET'])
def get_metrics():
    data = list(metrics_buffer)[-20:]
    return jsonify({'status': 'ok', 'count': len(data), 'metrics': data})


@app.route('/api/anomalies', methods=['GET'])
def get_anomalies():
    data = list(anomalies_buffer)[-50:]
    return jsonify({'status': 'ok', 'count': len(data), 'anomalies': data})


@app.route('/api/anomalies/summary', methods=['GET'])
def get_anomaly_summary():
    anomalies = list(anomalies_buffer)
    summary = {}
    for a in anomalies:
        t = a.get('anomaly_type', 'unknown')
        summary[t] = summary.get(t, 0) + 1
    return jsonify({'status': 'ok', 'total': len(anomalies), 'by_type': summary})


@app.route('/api/health', methods=['GET'])
def health():
    return jsonify({
        'status': 'healthy',
        'metrics_buffered': len(metrics_buffer),
        'anomalies_buffered': len(anomalies_buffer),
        'redis': USE_REDIS,
        'timestamp': datetime.utcnow().isoformat()
    })


# ── Dashboard ─────────────────────────────────────────────

DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Real-Time Traffic Analytics</title>
<script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: 'Segoe UI', sans-serif; background: #0f1117; color: #e0e0e0; }
  header { background: #1a1d27; padding: 20px 32px; border-bottom: 1px solid #2a2d3e;
           display: flex; align-items: center; gap: 16px; }
  header h1 { font-size: 1.4rem; font-weight: 600; }
  .dot { width: 10px; height: 10px; border-radius: 50%; background: #00e676;
         animation: pulse 1.5s infinite; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:0.3} }
  .kpi-row { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; padding: 24px 32px 0; }
  .kpi { background: #1a1d27; border: 1px solid #2a2d3e; border-radius: 12px;
         padding: 20px; text-align: center; }
  .kpi .value { font-size: 2rem; font-weight: 700; color: #4fc3f7; }
  .kpi .label { font-size: 0.8rem; color: #888; margin-top: 4px; text-transform: uppercase; letter-spacing: 0.5px; }
  .charts { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; padding: 16px 32px; }
  .chart-box { background: #1a1d27; border: 1px solid #2a2d3e; border-radius: 12px; padding: 16px; }
  .chart-box h3 { font-size: 0.9rem; color: #aaa; margin-bottom: 12px; text-transform: uppercase; letter-spacing: 0.5px; }
  .anomaly-table { margin: 0 32px 32px; background: #1a1d27; border: 1px solid #2a2d3e; border-radius: 12px; overflow: hidden; }
  .anomaly-table h3 { padding: 16px 20px; font-size: 0.9rem; color: #aaa; border-bottom: 1px solid #2a2d3e; text-transform: uppercase; }
  table { width: 100%; border-collapse: collapse; }
  th { background: #12151f; padding: 10px 16px; text-align: left; font-size: 0.75rem; color: #666; text-transform: uppercase; }
  td { padding: 10px 16px; font-size: 0.85rem; border-top: 1px solid #1e2130; }
  .badge { padding: 2px 10px; border-radius: 99px; font-size: 0.75rem; font-weight: 600; }
  .CRITICAL { background: #ff1744; color: #fff; }
  .HIGH { background: #ff6d00; color: #fff; }
  .MEDIUM { background: #ffd600; color: #000; }
  .LOW { background: #29b6f6; color: #000; }
  footer { text-align: center; padding: 20px; color: #444; font-size: 0.8rem; }
</style>
</head>
<body>
<header>
  <div class="dot"></div>
  <h1>Real-Time Network Traffic Analytics</h1>
  <span style="margin-left:auto;color:#555;font-size:0.8rem" id="last-updated">Connecting...</span>
</header>

<div class="kpi-row">
  <div class="kpi"><div class="value" id="kpi-rps">—</div><div class="label">Requests / 30s</div></div>
  <div class="kpi"><div class="value" id="kpi-err">—</div><div class="label">Error Rate %</div></div>
  <div class="kpi"><div class="value" id="kpi-rt">—</div><div class="label">Avg Response (ms)</div></div>
  <div class="kpi"><div class="value" id="kpi-anom">—</div><div class="label">Anomalies Detected</div></div>
</div>

<div class="charts">
  <div class="chart-box"><h3>Request Volume (30s windows)</h3><div id="chart-volume" style="height:260px"></div></div>
  <div class="chart-box"><h3>Error Rate % Over Time</h3><div id="chart-errors" style="height:260px"></div></div>
  <div class="chart-box"><h3>Avg Response Time (ms)</h3><div id="chart-rt" style="height:260px"></div></div>
  <div class="chart-box"><h3>Anomaly Types Breakdown</h3><div id="chart-anomalies" style="height:260px"></div></div>
</div>

<div class="anomaly-table">
  <h3>🚨 Latest Anomaly Events</h3>
  <table>
    <thead><tr><th>Time</th><th>IP</th><th>Type</th><th>Severity</th><th>Endpoint</th><th>Status</th></tr></thead>
    <tbody id="anomaly-tbody"><tr><td colspan="6" style="text-align:center;color:#555;padding:24px">Waiting for anomaly events...</td></tr></tbody>
  </table>
</div>

<footer>Kafka → Spark Streaming → Flask API → Plotly | Refreshes every 5s</footer>

<script>
const layout = (yaxis) => ({
  paper_bgcolor: 'transparent', plot_bgcolor: 'transparent',
  font: { color: '#aaa', size: 11 },
  margin: { l: 45, r: 10, t: 10, b: 40 },
  xaxis: { gridcolor: '#1e2130', color: '#555' },
  yaxis: { gridcolor: '#1e2130', color: '#555', title: yaxis },
});

async function fetchMetrics() {
  try {
    const [mRes, aRes] = await Promise.all([fetch('/api/metrics'), fetch('/api/anomalies')]);
    const mData = await mRes.json();
    const aData = await aRes.json();

    const metrics = mData.metrics || [];
    const anomalies = aData.anomalies || [];

    // KPIs
    if (metrics.length > 0) {
      const latest = metrics[metrics.length - 1];
      document.getElementById('kpi-rps').textContent   = latest.total_requests ?? '—';
      document.getElementById('kpi-err').textContent   = (latest.error_rate_pct ?? 0).toFixed(1) + '%';
      document.getElementById('kpi-rt').textContent    = Math.round(latest.avg_response_time_ms ?? 0);
    }
    document.getElementById('kpi-anom').textContent    = anomalies.length;
    document.getElementById('last-updated').textContent = 'Updated: ' + new Date().toLocaleTimeString();

    // Chart: Volume
    const times   = metrics.map(m => m.window_start || '');
    const reqs    = metrics.map(m => m.total_requests || 0);
    const errs    = metrics.map(m => parseFloat(m.error_rate_pct || 0));
    const rts     = metrics.map(m => parseFloat(m.avg_response_time_ms || 0));

    Plotly.react('chart-volume', [{x: times, y: reqs, type: 'scatter', fill: 'tozeroy',
      line: {color: '#4fc3f7'}, fillcolor: 'rgba(79,195,247,0.1)'}], layout('Requests'));

    Plotly.react('chart-errors', [{x: times, y: errs, type: 'scatter', fill: 'tozeroy',
      line: {color: '#ef5350'}, fillcolor: 'rgba(239,83,80,0.1)'}], layout('Error %'));

    Plotly.react('chart-rt', [{x: times, y: rts, type: 'scatter', fill: 'tozeroy',
      line: {color: '#66bb6a'}, fillcolor: 'rgba(102,187,106,0.1)'}], layout('ms'));

    // Chart: Anomaly breakdown
    const typeCounts = {};
    anomalies.forEach(a => { typeCounts[a.anomaly_type || 'unknown'] = (typeCounts[a.anomaly_type || 'unknown'] || 0) + 1; });
    const colors = ['#ef5350','#ff6d00','#ffd600','#4fc3f7','#66bb6a'];
    Plotly.react('chart-anomalies', [{
      labels: Object.keys(typeCounts), values: Object.values(typeCounts),
      type: 'pie', hole: 0.45,
      marker: { colors },
      textfont: { color: '#fff' }
    }], { ...layout(''), showlegend: true, legend: { font: { color: '#aaa' } } });

    // Anomaly table
    const tbody = document.getElementById('anomaly-tbody');
    const rows = anomalies.slice(-10).reverse().map(a => `
      <tr>
        <td style="color:#555">${(a.event_time || '').substring(11,19)}</td>
        <td style="font-family:monospace">${a.ip_address || '—'}</td>
        <td>${a.anomaly_type || '—'}</td>
        <td><span class="badge ${a.severity}">${a.severity}</span></td>
        <td style="font-family:monospace;color:#aaa">${a.endpoint || '—'}</td>
        <td>${a.status_code || '—'}</td>
      </tr>`).join('');
    tbody.innerHTML = rows || '<tr><td colspan="6" style="text-align:center;color:#555;padding:24px">No anomalies yet</td></tr>';
  } catch(e) {
    document.getElementById('last-updated').textContent = 'Connection error';
  }
}

fetchMetrics();
setInterval(fetchMetrics, 5000);
</script>
</body>
</html>
"""

@app.route('/')
def dashboard():
    return render_template_string(DASHBOARD_HTML)


if __name__ == '__main__':
    start_consumers()
    app.run(host='0.0.0.0', port=5000, debug=False)
