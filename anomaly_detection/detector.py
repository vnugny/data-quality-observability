"""
Metric anomaly detector using Z-score and IQR methods.

Compares the latest metric value against a rolling window of historical values
and flags anomalies when the value deviates beyond a configurable threshold.
"""
from dataclasses import dataclass
from enum import Enum
from statistics import mean, stdev
from typing import Sequence


class AnomalyMethod(str, Enum):
    ZSCORE = "zscore"
    IQR    = "iqr"


@dataclass(frozen=True)
class AnomalyResult:
    metric_name: str
    current_value: float
    is_anomaly: bool
    method: AnomalyMethod
    score: float          # z-score or IQR distance
    threshold: float
    historical_mean: float | None = None
    message: str = ""


def detect_zscore(
    metric_name: str,
    current_value: float,
    history: Sequence[float],
    threshold: float = 3.0,
) -> AnomalyResult:
    """Flag as anomaly if current value is more than `threshold` standard deviations from the mean."""
    if len(history) < 3:
        return AnomalyResult(
            metric_name=metric_name,
            current_value=current_value,
            is_anomaly=False,
            method=AnomalyMethod.ZSCORE,
            score=0.0,
            threshold=threshold,
            message="insufficient history",
        )

    mu  = mean(history)
    std = stdev(history)

    if std == 0:
        return AnomalyResult(
            metric_name=metric_name,
            current_value=current_value,
            is_anomaly=False,
            method=AnomalyMethod.ZSCORE,
            score=0.0,
            threshold=threshold,
            historical_mean=mu,
            message="zero variance in history",
        )

    z = abs(current_value - mu) / std
    is_anomaly = z > threshold

    return AnomalyResult(
        metric_name=metric_name,
        current_value=current_value,
        is_anomaly=is_anomaly,
        method=AnomalyMethod.ZSCORE,
        score=round(z, 3),
        threshold=threshold,
        historical_mean=round(mu, 3),
        message=f"z={z:.2f} {'ANOMALY' if is_anomaly else 'OK'}",
    )


def detect_iqr(
    metric_name: str,
    current_value: float,
    history: Sequence[float],
    multiplier: float = 1.5,
) -> AnomalyResult:
    """Flag as anomaly if current value lies outside [Q1 - k*IQR, Q3 + k*IQR]."""
    if len(history) < 4:
        return AnomalyResult(
            metric_name=metric_name,
            current_value=current_value,
            is_anomaly=False,
            method=AnomalyMethod.IQR,
            score=0.0,
            threshold=multiplier,
            message="insufficient history",
        )

    sorted_h = sorted(history)
    n = len(sorted_h)
    q1 = sorted_h[n // 4]
    q3 = sorted_h[(3 * n) // 4]
    iqr = q3 - q1

    lower = q1 - multiplier * iqr
    upper = q3 + multiplier * iqr
    is_anomaly = current_value < lower or current_value > upper
    distance = max(lower - current_value, current_value - upper, 0)

    return AnomalyResult(
        metric_name=metric_name,
        current_value=current_value,
        is_anomaly=is_anomaly,
        method=AnomalyMethod.IQR,
        score=round(distance, 3),
        threshold=multiplier,
        historical_mean=round(mean(history), 3),
        message=f"bounds=[{lower:.1f}, {upper:.1f}] {'ANOMALY' if is_anomaly else 'OK'}",
    )
