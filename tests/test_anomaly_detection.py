"""Unit tests for anomaly detection."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'anomaly_detection'))
from detector import RuleBasedDetector, StatisticalDetector, AnomalyPipeline

def make_event(**kwargs):
    return {"event_id":"t1","vehicle_id":"v1","timestamp":"2024-01-01T00:00:00",
            "speed":60,"speed_limit":60,"acceleration":0,"engine_temp":85,
            "fuel_level":50,"rpm":2000,"city":"Test City",**kwargs}

class TestRuleBasedDetector:
    d = RuleBasedDetector()
    def test_no_anomaly(self): assert self.d.detect(make_event()) is None
    def test_speeding(self):
        r = self.d.detect(make_event(speed=100,speed_limit=60))
        assert r and "SPEEDING" in r.anomaly_types
    def test_absolute_speeding(self):
        r = self.d.detect(make_event(speed=210,speed_limit=120))
        assert r and "ABSOLUTE_SPEEDING" in r.anomaly_types
    def test_harsh_braking(self):
        r = self.d.detect(make_event(acceleration=-6.0))
        assert r and "HARSH_BRAKING" in r.anomaly_types
    def test_engine_overheat(self):
        r = self.d.detect(make_event(engine_temp=115))
        assert r and "ENGINE_OVERHEAT" in r.anomaly_types
    def test_engine_critical(self):
        r = self.d.detect(make_event(engine_temp=135))
        assert r and r.severity == "CRITICAL"
    def test_low_fuel(self):
        r = self.d.detect(make_event(fuel_level=3))
        assert r and "LOW_FUEL" in r.anomaly_types
    def test_multiple_critical(self):
        r = self.d.detect(make_event(speed=200,acceleration=-6,engine_temp=120))
        assert r and r.severity == "CRITICAL"

class TestStatisticalDetector:
    def test_insufficient_history(self):
        d = StatisticalDetector()
        for _ in range(5): result = d.update_and_detect("v1",{"speed":60.0})
        assert result == []
    def test_outlier_detected(self):
        d = StatisticalDetector(window_size=20, z_threshold=2.0)
        for _ in range(20): d.update_and_detect("v1",{"speed":60.0})
        r = d.update_and_detect("v1",{"speed":200.0})
        assert any("SPEED" in a for a in r)

class TestAnomalyPipeline:
    def test_enriches_event(self):
        p = AnomalyPipeline()
        r = p.process(make_event(speed=110,speed_limit=60))
        assert r["is_anomaly"] is True and "detected_anomalies" in r
    def test_normal_event(self):
        p = AnomalyPipeline()
        for _ in range(15): p.process(make_event())
        r = p.process(make_event())
        assert "detected_anomalies" in r
