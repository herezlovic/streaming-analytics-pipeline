"""Unit tests for the VehicleAnomalyDetector."""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from anomaly_detection.detector import VehicleAnomalyDetector


def make_event(**overrides):
    base = {
        'event_id':            'EVT-001',
        'vehicle_id':          'VEH-TEST01',
        'timestamp':           '2024-01-01T12:00:00',
        'zone':                'downtown',
        'speed_kmh':           25.0,
        'speed_limit_kmh':     30.0,
        'engine_temp_celsius': 90.0,
        'fuel_level_pct':      50.0,
        'heading_degrees':     90.0,
        'is_anomaly':          False,
        'anomaly_type':        None,
    }
    base.update(overrides)
    return base


class TestSpeedDetection:
    def setup_method(self):
        self.detector = VehicleAnomalyDetector()

    def test_normal_speed_no_anomaly(self):
        event = make_event(speed_kmh=28.0, speed_limit_kmh=30.0)
        assert self.detector.detect(event) is None

    def test_speeding_violation(self):
        event = make_event(speed_kmh=40.0, speed_limit_kmh=30.0)
        result = self.detector.detect(event)
        assert result is not None
        assert result.anomaly_type == 'speeding'
        assert result.severity == 'HIGH'

    def test_critical_speeding(self):
        event = make_event(speed_kmh=55.0, speed_limit_kmh=30.0)
        result = self.detector.detect(event)
        assert result is not None
        assert result.anomaly_type == 'critical_speeding'
        assert result.severity == 'CRITICAL'

    def test_just_under_threshold_no_anomaly(self):
        # 14% over = no violation (threshold is 15%)
        event = make_event(speed_kmh=34.0, speed_limit_kmh=30.0)
        assert self.detector.detect(event) is None


class TestEngineDetection:
    def setup_method(self):
        self.detector = VehicleAnomalyDetector()

    def test_normal_engine_temp(self):
        event = make_event(engine_temp_celsius=92.0)
        assert self.detector.detect(event) is None

    def test_engine_warning(self):
        event = make_event(engine_temp_celsius=107.0)
        result = self.detector.detect(event)
        assert result is not None
        assert result.anomaly_type == 'engine_warning'
        assert result.severity == 'MEDIUM'

    def test_engine_critical_overheat(self):
        event = make_event(engine_temp_celsius=118.0)
        result = self.detector.detect(event)
        assert result is not None
        assert result.anomaly_type == 'engine_overheat'
        assert result.severity == 'CRITICAL'


class TestSuddenStop:
    def setup_method(self):
        self.detector = VehicleAnomalyDetector()

    def test_sudden_stop_detected(self):
        # First event at high speed
        self.detector.detect(make_event(vehicle_id='VEH-A', speed_kmh=60.0))
        # Second event with huge drop
        result = self.detector.detect(make_event(vehicle_id='VEH-A', speed_kmh=10.0))
        assert result is not None
        assert result.anomaly_type == 'sudden_stop'

    def test_gradual_deceleration_ok(self):
        self.detector.detect(make_event(vehicle_id='VEH-B', speed_kmh=30.0))
        result = self.detector.detect(make_event(vehicle_id='VEH-B', speed_kmh=25.0))
        assert result is None


class TestLowFuel:
    def setup_method(self):
        self.detector = VehicleAnomalyDetector()

    def test_low_fuel_detected(self):
        event = make_event(fuel_level_pct=5.0)
        result = self.detector.detect(event)
        assert result is not None
        assert result.anomaly_type == 'low_fuel'
        assert result.severity == 'LOW'

    def test_normal_fuel_ok(self):
        event = make_event(fuel_level_pct=45.0)
        assert self.detector.detect(event) is None


class TestAnomalyResult:
    def setup_method(self):
        self.detector = VehicleAnomalyDetector()

    def test_result_has_confidence(self):
        event = make_event(speed_kmh=50.0, speed_limit_kmh=30.0)
        result = self.detector.detect(event)
        assert 0.0 <= result.confidence <= 1.0

    def test_result_to_dict(self):
        event = make_event(speed_kmh=50.0, speed_limit_kmh=30.0)
        result = self.detector.detect(event)
        d = result.to_dict()
        assert 'vehicle_id' in d
        assert 'severity' in d
        assert 'anomaly_type' in d
