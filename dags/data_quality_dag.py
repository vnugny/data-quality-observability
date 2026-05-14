"""
Data Quality & Observability DAG.

Runs after the main nyc_taxi_pipeline DAG completes:
  1. Great Expectations validation on each layer
  2. Anomaly detection on key metrics
  3. Slack alert if anything fails
  4. OpenLineage lineage event emission

Triggered by ExternalTaskSensor on the upstream pipeline DAG.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


def run_ge_validation(layer: str, **context) -> dict:
    import great_expectations as ge

    year  = context["data_interval_start"].year
    month = context["data_interval_start"].month

    ctx    = ge.get_context()
    result = ctx.run_checkpoint(
        checkpoint_name=f"{layer}_checkpoint",
        batch_request={
            "runtime_parameters": {"path": f"s3a://{layer}/nyc_taxi/yellow/year={year}/month={month:02d}"},
            "batch_identifiers": {"year": str(year), "month": str(month), "layer": layer},
        },
    )

    if not result["success"]:
        failures = [
            str(r["expectation_config"]["expectation_type"])
            for r in result.list_validation_results()
            if not r["success"]
        ]
        context["ti"].xcom_push(key=f"{layer}_failures", value=failures)
        raise ValueError(f"GE validation failed for {layer}: {failures}")

    context["ti"].xcom_push(key=f"{layer}_row_count", value=result.statistics.get("evaluated_expectations"))
    return {"layer": layer, "success": True}


def run_anomaly_detection(**context) -> None:
    from anomaly_detection.rules import evaluate_rules

    ti    = context["ti"]
    year  = context["data_interval_start"].year
    month = context["data_interval_start"].month

    metrics = {
        "bronze_row_count":   ti.xcom_pull(task_ids="validate_bronze", key="bronze_row_count") or 0,
        "silver_row_count":   ti.xcom_pull(task_ids="validate_silver", key="silver_row_count") or 0,
        "gold_trip_count":    ti.xcom_pull(task_ids="validate_gold",   key="gold_row_count")   or 0,
    }

    # In production, pull history from a metrics store (e.g. Postgres / BigQuery)
    history: dict = {}

    results = evaluate_rules(metrics, history)
    anomalies = [f"{r.metric_name}: {r.message}" for r in results if r.is_anomaly]

    if anomalies:
        context["ti"].xcom_push(key="anomalies", value=anomalies)
        print(f"[anomaly] Detected: {anomalies}")
    else:
        print("[anomaly] All metrics within normal range")


def send_slack_summary(**context) -> None:
    from alerting.slack_notifier import QualityAlert, send_alert

    ti    = context["ti"]
    year  = context["data_interval_start"].year
    month = context["data_interval_start"].month

    failures  = (
        (ti.xcom_pull(task_ids="validate_bronze", key="bronze_failures") or []) +
        (ti.xcom_pull(task_ids="validate_silver", key="silver_failures") or []) +
        (ti.xcom_pull(task_ids="validate_gold",   key="gold_failures")   or [])
    )
    anomalies = ti.xcom_pull(task_ids="detect_anomalies", key="anomalies") or []

    if failures or anomalies:
        send_alert(QualityAlert(
            pipeline="nyc_taxi_pipeline",
            layer="all",
            year=year,
            month=month,
            failures=failures,
            anomalies=anomalies,
        ))


with DAG(
    dag_id="data_quality_observability",
    description="GE validation + anomaly detection + Slack alerting for NYC Taxi pipeline",
    schedule=None,                  # triggered by ExternalTaskSensor
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["quality", "observability", "nyc-taxi"],
) as dag:

    wait_for_pipeline = ExternalTaskSensor(
        task_id="wait_for_pipeline",
        external_dag_id="nyc_taxi_pipeline",
        external_task_id="dbt_test",
        timeout=3600,
        mode="reschedule",
    )

    validate_bronze = PythonOperator(
        task_id="validate_bronze",
        python_callable=run_ge_validation,
        op_kwargs={"layer": "bronze"},
    )

    validate_silver = PythonOperator(
        task_id="validate_silver",
        python_callable=run_ge_validation,
        op_kwargs={"layer": "silver"},
    )

    validate_gold = PythonOperator(
        task_id="validate_gold",
        python_callable=run_ge_validation,
        op_kwargs={"layer": "gold"},
    )

    detect_anomalies = PythonOperator(
        task_id="detect_anomalies",
        python_callable=run_anomaly_detection,
        trigger_rule="all_done",    # run even if a validation fails
    )

    notify_slack = PythonOperator(
        task_id="notify_slack",
        python_callable=send_slack_summary,
        trigger_rule="all_done",
    )

    wait_for_pipeline >> [validate_bronze, validate_silver, validate_gold]
    [validate_bronze, validate_silver, validate_gold] >> detect_anomalies >> notify_slack
