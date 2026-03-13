import json
import random
import time
import uuid
import os
from datetime import datetime
from kafka import KafkaProducer
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC = 'web-traffic'
EVENTS_PER_SECOND = int(os.getenv('EVENTS_PER_SECOND', 50))

# Realistic IP pools
NORMAL_IPS = [f"192.168.{random.randint(1,254)}.{random.randint(1,254)}" for _ in range(500)]
BOT_IPS    = [f"10.0.{random.randint(1,10)}.{random.randint(1,254)}" for _ in range(20)]

ENDPOINTS = [
    '/api/v1/users', '/api/v1/products', '/api/v1/orders',
    '/api/v1/search', '/api/v1/auth/login', '/api/v1/auth/logout',
    '/api/v1/checkout', '/api/v1/cart', '/health', '/',
    '/api/v1/admin', '/api/v1/payments', '/api/v1/reports',
]

HTTP_METHODS = ['GET', 'POST', 'PUT', 'DELETE', 'PATCH']
STATUS_CODES = [200, 200, 200, 200, 201, 204, 301, 400, 401, 403, 404, 429, 500, 503]
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36',
    'curl/7.68.0',
    'python-requests/2.28.0',
    'Go-http-client/1.1',
    'Googlebot/2.1 (+http://www.google.com/bot.html)',
]

COUNTRIES = ['US', 'GB', 'DE', 'FR', 'IN', 'CN', 'BR', 'CA', 'AU', 'JP']


def generate_normal_event():
    """Generate a realistic normal web traffic event."""
    return {
        'event_id':       str(uuid.uuid4()),
        'timestamp':      datetime.utcnow().isoformat(),
        'ip_address':     random.choice(NORMAL_IPS),
        'endpoint':       random.choice(ENDPOINTS),
        'http_method':    random.choices(HTTP_METHODS, weights=[60, 20, 10, 5, 5])[0],
        'status_code':    random.choices(STATUS_CODES, weights=[40,10,5,3,5,2,2,5,3,2,8,2,2,1])[0],
        'response_time_ms': random.randint(10, 800),
        'bytes_sent':     random.randint(200, 50000),
        'user_agent':     random.choice(USER_AGENTS[:3]),
        'country':        random.choice(COUNTRIES),
        'session_id':     str(uuid.uuid4())[:8],
        'is_anomaly':     False,
        'anomaly_type':   None,
    }


def generate_anomaly_event(anomaly_type: str):
    """Generate an anomalous traffic event."""
    base = generate_normal_event()

    if anomaly_type == 'ddos':
        base.update({
            'ip_address':       random.choice(BOT_IPS),
            'response_time_ms': random.randint(2000, 10000),
            'status_code':      random.choice([429, 503, 500]),
            'endpoint':         '/api/v1/auth/login',
            'http_method':      'POST',
            'anomaly_type':     'ddos',
        })
    elif anomaly_type == 'port_scan':
        base.update({
            'ip_address':   random.choice(BOT_IPS),
            'endpoint':     f'/api/v1/{random.randint(1000,9999)}',
            'status_code':  404,
            'anomaly_type': 'port_scan',
        })
    elif anomaly_type == 'data_exfiltration':
        base.update({
            'bytes_sent':   random.randint(500000, 5000000),
            'endpoint':     '/api/v1/reports',
            'http_method':  'GET',
            'anomaly_type': 'data_exfiltration',
        })
    elif anomaly_type == 'brute_force':
        base.update({
            'ip_address':   random.choice(BOT_IPS),
            'endpoint':     '/api/v1/auth/login',
            'http_method':  'POST',
            'status_code':  401,
            'anomaly_type': 'brute_force',
        })

    base['is_anomaly'] = True
    return base


def create_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8'),
                acks='all',
                retries=3,
            )
            logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except Exception as e:
            logger.warning(f"Kafka not ready, retrying in 5s: {e}")
            time.sleep(5)


def main():
    producer = create_producer()
    anomaly_types = ['ddos', 'port_scan', 'data_exfiltration', 'brute_force']
    event_count = 0
    sleep_time = 1.0 / EVENTS_PER_SECOND

    logger.info(f"Starting traffic generator at {EVENTS_PER_SECOND} events/sec")

    while True:
        # Inject anomaly roughly 3% of the time
        if random.random() < 0.03:
            event = generate_anomaly_event(random.choice(anomaly_types))
        else:
            event = generate_normal_event()

        producer.send(TOPIC, key=event['ip_address'], value=event)
        event_count += 1

        if event_count % 1000 == 0:
            logger.info(f"Produced {event_count} events")
            producer.flush()

        time.sleep(sleep_time)


if __name__ == '__main__':
    main()
