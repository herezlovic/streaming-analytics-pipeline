"""Flask REST API — exposes Redis streaming analytics."""
import json, os
from datetime import datetime
import redis
from flask import Flask, jsonify, request
from flask_cors import CORS

app = Flask(__name__)
CORS(app)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

@app.route("/health")
def health():
    try:
        r.ping()
        return jsonify({"status": "ok", "redis": "connected", "timestamp": datetime.utcnow().isoformat()})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route("/api/cities")
def get_cities():
    return jsonify({"cities": sorted(list(r.smembers("active_cities") or []))})

@app.route("/api/cities/<city>/stats")
def get_city_stats(city):
    data = r.hgetall(f"city_latest:{city}")
    if not data:
        return jsonify({"error": f"No data for city: {city}"}), 404
    return jsonify(data)

@app.route("/api/cities/all/stats")
def get_all_city_stats():
    cities = list(r.smembers("active_cities") or [])
    return jsonify({c: r.hgetall(f"city_latest:{c}") for c in cities if r.hgetall(f"city_latest:{c}")})

@app.route("/api/anomalies")
def get_anomalies():
    limit = min(int(request.args.get("limit", 50)), 500)
    events = []
    for raw in r.lrange("anomaly_events", 0, limit - 1):
        try: events.append(json.loads(raw))
        except: pass
    return jsonify({"anomalies": events, "count": len(events)})

@app.route("/api/anomalies/summary")
def get_anomaly_summary():
    counts, city_counts = {}, {}
    for raw in r.lrange("anomaly_events", 0, 999):
        try:
            ev = json.loads(raw)
            for t in (ev.get("anomaly_types") or "").split(","):
                t = t.strip()
                if t: counts[t] = counts.get(t, 0) + 1
            city = ev.get("city", "unknown")
            city_counts[city] = city_counts.get(city, 0) + 1
        except: pass
    return jsonify({"anomaly_type_counts": counts, "city_anomaly_counts": city_counts, "total_anomalies": sum(counts.values())})

@app.route("/api/metrics/overview")
def get_overview():
    cities = list(r.smembers("active_cities") or [])
    total_vehicles, avg_speeds = 0, []
    for city in cities:
        data = r.hgetall(f"city_latest:{city}")
        if data:
            try:
                total_vehicles += int(data.get("total_vehicles", 0))
                avg_speeds.append(float(data.get("avg_speed", 0)))
            except: pass
    return jsonify({"active_cities": len(cities), "total_vehicles": total_vehicles,
                    "global_avg_speed": round(sum(avg_speeds)/len(avg_speeds), 2) if avg_speeds else 0,
                    "total_anomalies": r.llen("anomaly_events"), "timestamp": datetime.utcnow().isoformat()})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
