import pytest
from anomaly_detection.detector import AnomalyMethod, detect_iqr, detect_zscore


class TestZScore:
    def test_normal_value_not_flagged(self):
        history = [100, 102, 98, 101, 99, 103, 100]
        result = detect_zscore("metric", 101, history, threshold=3.0)
        assert not result.is_anomaly

    def test_extreme_spike_flagged(self):
        history = [100, 102, 98, 101, 99, 103, 100]
        result = detect_zscore("metric", 500, history, threshold=3.0)
        assert result.is_anomaly
        assert result.score > 3.0

    def test_extreme_drop_flagged(self):
        history = [100, 102, 98, 101, 99, 103, 100]
        result = detect_zscore("metric", 1, history, threshold=3.0)
        assert result.is_anomaly

    def test_insufficient_history_not_flagged(self):
        result = detect_zscore("metric", 500, [100, 102], threshold=3.0)
        assert not result.is_anomaly
        assert result.message == "insufficient history"

    def test_zero_variance_not_flagged(self):
        result = detect_zscore("metric", 999, [100, 100, 100, 100], threshold=3.0)
        assert not result.is_anomaly

    def test_method_label(self):
        result = detect_zscore("metric", 100, [100, 100, 100, 100, 100])
        assert result.method == AnomalyMethod.ZSCORE


class TestIQR:
    def test_value_within_bounds_not_flagged(self):
        history = [10, 12, 11, 13, 10, 12, 11, 10]
        result = detect_iqr("metric", 12, history, multiplier=1.5)
        assert not result.is_anomaly

    def test_outlier_above_flagged(self):
        history = [10, 12, 11, 13, 10, 12, 11, 10]
        result = detect_iqr("metric", 100, history, multiplier=1.5)
        assert result.is_anomaly
        assert result.score > 0

    def test_outlier_below_flagged(self):
        history = [10, 12, 11, 13, 10, 12, 11, 10]
        result = detect_iqr("metric", -50, history, multiplier=1.5)
        assert result.is_anomaly

    def test_insufficient_history_not_flagged(self):
        result = detect_iqr("metric", 100, [10, 12, 11], multiplier=1.5)
        assert not result.is_anomaly
        assert result.message == "insufficient history"

    def test_method_label(self):
        history = [10, 12, 11, 13, 10, 12, 11, 10]
        result = detect_iqr("metric", 12, history)
        assert result.method == AnomalyMethod.IQR


class TestRules:
    def test_evaluate_rules_no_anomalies(self):
        from anomaly_detection.rules import evaluate_rules
        metrics = {"bronze_row_count": 12_000_000, "silver_row_count": 11_500_000}
        history = {
            "bronze_row_count": [12_100_000, 11_900_000, 12_050_000, 11_980_000],
            "silver_row_count": [11_600_000, 11_400_000, 11_550_000, 11_480_000],
        }
        results = evaluate_rules(metrics, history)
        assert all(not r.is_anomaly for r in results)

    def test_evaluate_rules_spike_detected(self):
        from anomaly_detection.rules import evaluate_rules
        metrics = {"bronze_row_count": 999_999_999}
        history = {"bronze_row_count": [12_100_000, 11_900_000, 12_050_000, 11_980_000]}
        results = evaluate_rules(metrics, history)
        bronze = next(r for r in results if r.metric_name == "bronze_row_count")
        assert bronze.is_anomaly
