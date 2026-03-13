"""
Anomaly detection engine for web traffic events.
Uses both rule-based and statistical methods.
"""

from dataclasses import dataclass, field
from collections import defaultdict, deque
from typing import Dict, Optional
import time


@dataclass
class AnomalyResult:
    is_anomaly: bool
    anomaly_type: Optional[str]
    severity: str
    confidence: float
    reason: str


@dataclass
class IPTracker:
    request_times: deque = field(default_factory=lambda: deque(maxlen=1000))
    error_count:   int   = 0
    total_count:   int   = 0
    endpoints:     set   = field(default_factory=set)


class AnomalyDetector:
    DDOS_REQUESTS_PER_SECOND   = 20
    BRUTE_FORCE_ERRORS_WINDOW  = 10
    PORT_SCAN_UNIQUE_ENDPOINTS = 15
    EXFIL_BYTES_THRESHOLD      = 200_000
    HIGH_RESPONSE_TIME_MS      = 5000
    WINDOW_SECONDS             = 60

    def __init__(self):
        self._ip_trackers: Dict[str, IPTracker] = defaultdict(IPTracker)

    def _get_tracker(self, ip: str) -> IPTracker:
        return self._ip_trackers[ip]

    def _requests_per_second(self, tracker: IPTracker) -> float:
        now = time.time()
        cutoff = now - self.WINDOW_SECONDS
        recent = [t for t in tracker.request_times if t > cutoff]
        return len(recent) / self.WINDOW_SECONDS if recent else 0.0

    def _check_ddos(self, tracker):
        rps = self._requests_per_second(tracker)
        if rps >= self.DDOS_REQUESTS_PER_SECOND:
            return AnomalyResult(True, 'ddos', 'CRITICAL',
                min(1.0, rps / (self.DDOS_REQUESTS_PER_SECOND * 2)),
                f"Request rate {rps:.1f} req/s exceeds threshold")
        return None

    def _check_brute_force(self, event, tracker):
        if 'auth' in event.get('endpoint', '') and event.get('status_code') == 401:
            if tracker.error_count >= self.BRUTE_FORCE_ERRORS_WINDOW:
                error_rate = tracker.error_count / max(tracker.total_count, 1)
                return AnomalyResult(True, 'brute_force', 'HIGH',
                    min(1.0, error_rate * 1.5),
                    f"{tracker.error_count} consecutive auth failures")
        return None

    def _check_port_scan(self, tracker):
        if len(tracker.endpoints) >= self.PORT_SCAN_UNIQUE_ENDPOINTS:
            return AnomalyResult(True, 'port_scan', 'MEDIUM',
                min(1.0, len(tracker.endpoints) / (self.PORT_SCAN_UNIQUE_ENDPOINTS * 2)),
                f"IP accessed {len(tracker.endpoints)} unique endpoints")
        return None

    def _check_data_exfiltration(self, event):
        bytes_sent = event.get('bytes_sent', 0)
        if bytes_sent >= self.EXFIL_BYTES_THRESHOLD:
            return AnomalyResult(True, 'data_exfiltration', 'HIGH',
                min(1.0, bytes_sent / (self.EXFIL_BYTES_THRESHOLD * 5)),
                f"Large response: {bytes_sent:,} bytes")
        return None

    def _check_slow_response(self, event):
        rt = event.get('response_time_ms', 0)
        if rt >= self.HIGH_RESPONSE_TIME_MS:
            return AnomalyResult(True, 'slow_response', 'LOW', 0.6, f"High response time: {rt}ms")
        return None

    def analyze(self, event: dict) -> AnomalyResult:
        ip = event.get('ip_address', 'unknown')
        tracker = self._get_tracker(ip)
        tracker.request_times.append(time.time())
        tracker.total_count += 1
        tracker.endpoints.add(event.get('endpoint', ''))
        if event.get('status_code', 200) >= 400:
            tracker.error_count += 1

        severity_order = {'CRITICAL': 5, 'HIGH': 4, 'MEDIUM': 3, 'LOW': 2, 'NONE': 1}
        checks = [
            self._check_ddos(tracker),
            self._check_brute_force(event, tracker),
            self._check_port_scan(tracker),
            self._check_data_exfiltration(event),
            self._check_slow_response(event),
        ]
        results = [r for r in checks if r is not None]
        if results:
            return max(results, key=lambda r: severity_order.get(r.severity, 0))
        return AnomalyResult(False, None, 'NONE', 1.0, 'No anomaly detected')

    def get_stats(self) -> dict:
        return {
            'tracked_ips': len(self._ip_trackers),
            'top_ips_by_requests': sorted(
                [(ip, t.total_count) for ip, t in self._ip_trackers.items()],
                key=lambda x: x[1], reverse=True
            )[:10]
        }
