import os
from unittest.mock import MagicMock, patch

import pytest
from alerting.slack_notifier import QualityAlert, send_alert, send_sla_breach


class TestSendAlert:
    def test_no_webhook_skips_silently(self):
        os.environ.pop("SLACK_WEBHOOK_URL", None)
        alert = QualityAlert(
            pipeline="test", layer="silver", year=2024, month=1,
            failures=["expect_column_values_to_not_be_null"],
            anomalies=[],
        )
        result = send_alert(alert)
        assert result is False

    @patch("alerting.slack_notifier.requests.post")
    def test_alert_with_failures_posts_to_slack(self, mock_post):
        mock_post.return_value = MagicMock(status_code=200, raise_for_status=lambda: None)
        os.environ["SLACK_WEBHOOK_URL"] = "http://fake-webhook"

        alert = QualityAlert(
            pipeline="nyc_taxi", layer="silver", year=2024, month=1,
            failures=["expect_column_values_to_not_be_null"],
            anomalies=["bronze_row_count: z=4.2 ANOMALY"],
        )
        result = send_alert(alert)

        assert result is True
        mock_post.assert_called_once()
        payload = mock_post.call_args.kwargs["json"]
        block_texts = str(payload)
        assert "GE Failures" in block_texts
        assert "Anomalies Detected" in block_texts

    @patch("alerting.slack_notifier.requests.post")
    def test_sla_breach_posts_to_slack(self, mock_post):
        mock_post.return_value = MagicMock(status_code=200, raise_for_status=lambda: None)
        os.environ["SLACK_WEBHOOK_URL"] = "http://fake-webhook"

        result = send_sla_breach("nyc_taxi", "gold", "08:00 UTC", "09:30 UTC")
        assert result is True
        mock_post.assert_called_once()
