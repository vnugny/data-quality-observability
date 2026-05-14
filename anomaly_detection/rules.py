"""
Metric rules for the NYC Taxi pipeline.

Each rule defines which metric to monitor, which detection method to use,
and what threshold constitutes an anomaly.
"""
from dataclasses import dataclass

from anomaly_detection.detector import AnomalyMethod, AnomalyResult, detect_iqr, detect_zscore


@dataclass(frozen=True)
class MetricRule:
    name: str
    method: AnomalyMethod
    threshold: float
    description: str


NYC_TAXI_RULES: list[MetricRule] = [
    MetricRule("bronze_row_count",   AnomalyMethod.ZSCORE, 3.0,  "Monthly raw row count"),
    MetricRule("silver_row_count",   AnomalyMethod.ZSCORE, 3.0,  "Monthly clean row count"),
    MetricRule("silver_drop_pct",    AnomalyMethod.IQR,    2.0,  "% rows dropped in silver cleaning"),
    MetricRule("gold_total_revenue", AnomalyMethod.ZSCORE, 3.0,  "Monthly total fare revenue"),
    MetricRule("gold_avg_fare",      AnomalyMethod.IQR,    2.0,  "Average fare per trip"),
    MetricRule("gold_trip_count",    AnomalyMethod.ZSCORE, 3.0,  "Total trips per month"),
]


def evaluate_rules(
    metrics: dict[str, float],
    history: dict[str, list[float]],
) -> list[AnomalyResult]:
    """
    Evaluate all rules against current metrics and historical values.

    Args:
        metrics:  {metric_name: current_value}
        history:  {metric_name: [past_values...]}  (oldest first)
    """
    results: list[AnomalyResult] = []

    for rule in NYC_TAXI_RULES:
        if rule.name not in metrics:
            continue
        current = metrics[rule.name]
        past    = history.get(rule.name, [])

        if rule.method == AnomalyMethod.ZSCORE:
            result = detect_zscore(rule.name, current, past, rule.threshold)
        else:
            result = detect_iqr(rule.name, current, past, rule.threshold)

        results.append(result)

    return results
