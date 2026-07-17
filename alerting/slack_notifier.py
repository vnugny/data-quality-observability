"""
Slack alerting for data quality failures and anomalies.

Sends structured Slack Block Kit messages when GE validations fail
or anomaly detection flags a metric.
"""
import os
from dataclasses import dataclass
from typing import Any

import requests


def _webhook_url() -> str:
    """Read the webhook at call time, not import time.

    Secrets are commonly injected into the environment after this module is
    imported (Airflow workers, container entrypoints), so capturing the value
    once at import would silently disable alerting even when it is configured.
    """
    return os.getenv("SLACK_WEBHOOK_URL", "")


@dataclass
class QualityAlert:
    pipeline: str
    layer: str           # bronze | silver | gold
    year: int
    month: int
    failures: list[str]
    anomalies: list[str]
    run_url: str = ""


def send_alert(alert: QualityAlert) -> bool:
    """Post a Block Kit message to Slack. Returns True on success."""
    webhook_url = _webhook_url()
    if not webhook_url:
        print("[slack] SLACK_WEBHOOK_URL not set — skipping notification")
        return False

    status_emoji = ":red_circle:" if (alert.failures or alert.anomalies) else ":white_check_mark:"
    blocks: list[dict[str, Any]] = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"{status_emoji} Data Quality Alert — {alert.pipeline}",
            },
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*Layer:*\n{alert.layer}"},
                {"type": "mrkdwn", "text": f"*Period:*\n{alert.year}-{alert.month:02d}"},
            ],
        },
    ]

    if alert.failures:
        failure_text = "\n".join(f"• {f}" for f in alert.failures)
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*GE Failures:*\n{failure_text}"},
        })

    if alert.anomalies:
        anomaly_text = "\n".join(f"• {a}" for a in alert.anomalies)
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*Anomalies Detected:*\n{anomaly_text}"},
        })

    if alert.run_url:
        blocks.append({
            "type": "actions",
            "elements": [{
                "type": "button",
                "text": {"type": "plain_text", "text": "View Data Docs"},
                "url": alert.run_url,
            }],
        })

    payload = {"blocks": blocks}

    try:
        resp = requests.post(webhook_url, json=payload, timeout=5)
        resp.raise_for_status()
        return True
    except Exception as exc:
        print(f"[slack] Failed to send alert: {exc}")
        return False


def send_sla_breach(pipeline: str, layer: str, expected_by: str, current_time: str) -> bool:
    """Alert when a layer has not completed by its SLA deadline."""
    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": f":alarm_clock: SLA Breach — {pipeline}"},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*Layer:*\n{layer}"},
                {"type": "mrkdwn", "text": f"*Expected by:*\n{expected_by}"},
                {"type": "mrkdwn", "text": f"*Current time:*\n{current_time}"},
            ],
        },
    ]
    webhook_url = _webhook_url()
    if not webhook_url:
        print("[slack] SLACK_WEBHOOK_URL not set — skipping SLA notification")
        return False

    try:
        resp = requests.post(webhook_url, json={"blocks": blocks}, timeout=5)
        resp.raise_for_status()
        return True
    except Exception as exc:
        print(f"[slack] Failed to send SLA alert: {exc}")
        return False
