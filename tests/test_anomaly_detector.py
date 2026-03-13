import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from anomaly_detection.detector import AnomalyDetector

def make_event(**kwargs):
    base = {
        'ip_address': '10.0.1.1', 'endpoint': '/api/v1/test',
        'http_method': 'GET', 'status_code': 200,
        'response_time_ms': 100, 'bytes_sent': 1000,
    }
    base.update(kwargs)
    return base

def test_normal_event():
    d = AnomalyDetector()
    result = d.analyze(make_event())
    assert result.is_anomaly == False
    assert result.severity == 'NONE'

def test_data_exfiltration():
    d = AnomalyDetector()
    result = d.analyze(make_event(bytes_sent=500_000))
    assert result.is_anomaly == True
    assert result.anomaly_type == 'data_exfiltration'
    assert result.severity == 'HIGH'

def test_slow_response():
    d = AnomalyDetector()
    result = d.analyze(make_event(response_time_ms=9000))
    assert result.is_anomaly == True
    assert result.anomaly_type == 'slow_response'

def test_brute_force():
    d = AnomalyDetector()
    for _ in range(15):
        d.analyze(make_event(endpoint='/api/v1/auth/login', status_code=401))
    result = d.analyze(make_event(endpoint='/api/v1/auth/login', status_code=401))
    assert result.is_anomaly == True
    assert result.anomaly_type == 'brute_force'
    assert result.severity == 'HIGH'

def test_port_scan():
    d = AnomalyDetector()
    for i in range(20):
        d.analyze(make_event(endpoint=f'/api/v1/endpoint_{i}'))
    result = d.analyze(make_event(endpoint='/api/v1/new'))
    assert result.is_anomaly == True
    assert result.anomaly_type == 'port_scan'

def test_get_stats():
    d = AnomalyDetector()
    d.analyze(make_event(ip_address='1.2.3.4'))
    d.analyze(make_event(ip_address='5.6.7.8'))
    stats = d.get_stats()
    assert stats['tracked_ips'] == 2
