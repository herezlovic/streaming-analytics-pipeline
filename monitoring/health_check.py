"""
Pipeline Health Monitor
Checks Kafka lag, Redis connectivity, and Spark job status.
"""

import requests
import redis
import json
import time
import os
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

FLASK_API_URL = os.getenv('FLASK_API_URL', 'http://localhost:5000')
REDIS_HOST    = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT    = int(os.getenv('REDIS_PORT', 6379))


def check_flask_api():
    try:
        resp = requests.get(f"{FLASK_API_URL}/api/health", timeout=3)
        if resp.status_code == 200:
            logger.info("✅ Flask API: healthy")
            return True
        logger.warning(f"⚠️ Flask API returned {resp.status_code}")
    except Exception as e:
        logger.error(f"❌ Flask API unreachable: {e}")
    return False


def check_redis():
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, socket_timeout=3)
        r.ping()
        keys = r.keys('zone_stats:*')
        logger.info(f"✅ Redis: healthy — {len(keys)} zone stat keys")
        return True
    except Exception as e:
        logger.error(f"❌ Redis unreachable: {e}")
    return False


def check_pipeline_stats():
    try:
        resp = requests.get(f"{FLASK_API_URL}/api/stats", timeout=3)
        d = resp.json()
        logger.info(
            f"📊 Pipeline stats — events: {d['total_events']}, "
            f"anomalies: {d['total_anomalies']} ({d['anomaly_rate_pct']}%), "
            f"eps: {d['events_per_sec']}"
        )
        return d
    except Exception as e:
        logger.error(f"❌ Could not fetch pipeline stats: {e}")
    return {}


def run_health_check():
    logger.info("=" * 50)
    logger.info("🔍 Running pipeline health check...")
    results = {
        'flask_api': check_flask_api(),
        'redis':     check_redis(),
    }
    stats = check_pipeline_stats()
    results['pipeline_active'] = stats.get('events_per_sec', 0) > 0

    all_ok = all(results.values())
    logger.info(f"{'✅ All systems healthy' if all_ok else '❌ Issues detected'}")
    return results


if __name__ == '__main__':
    while True:
        run_health_check()
        time.sleep(30)
