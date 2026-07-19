# data-quality-observability

[![CI](https://github.com/vnugny/data-quality-observability/actions/workflows/ci.yml/badge.svg)](https://github.com/vnugny/data-quality-observability/actions/workflows/ci.yml)

Data quality and observability framework for the NYC Taxi lakehouse pipeline. Layers onto [data-lakehouse-pipeline](https://github.com/vnugny/data-lakehouse-pipeline) with run-time validation, column-level lineage, statistical anomaly detection, and Slack alerting.

## Architecture

```mermaid
flowchart TD
    subgraph Pipeline [nyc_taxi_pipeline DAG]
        IB[ingest_bronze] --> TS[transform_silver] --> AG[aggregate_gold] --> DBT[dbt run/test]
    end

    subgraph Quality [data_quality_observability DAG]
        VB[validate_bronze<br/>Great Expectations]
        VS[validate_silver<br/>Great Expectations]
        VG[validate_gold<br/>Great Expectations]
        DA[detect_anomalies<br/>Z-score / IQR]
        NS[notify_slack]
        VB & VS & VG --> DA --> NS
    end

    subgraph Lineage [OpenLineage]
        OL[Marquez<br/>lineage store]
    end

    subgraph Elementary [dbt Elementary]
        EA[column anomaly tests<br/>14-day rolling window]
    end

    DBT -->|ExternalTaskSensor| VB & VS & VG
    IB & TS & AG -->|emit events| OL
    DBT --> EA
    NS -->|Slack Block Kit| Slack[(Slack)]
```

## Components

| Component | Tool | Purpose |
|-----------|------|---------|
| Run-time validation | Great Expectations 0.18 | Row count, nulls, value range checks per layer |
| Column-level lineage | OpenLineage + Marquez | Track column flow from source → bronze → silver → gold |
| Anomaly detection | Custom Z-score / IQR | Flag metric spikes/drops vs rolling history |
| dbt-native monitoring | Elementary | Column distribution drift over 14-day window |
| Alerting | Slack Block Kit | Structured failure + anomaly notifications |

## Quick Start

```bash
# Install
pip install -r requirements-dev.txt

# Run unit tests
pytest tests/ -v

# Set Slack webhook (optional)
export SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...

# Run GE validation manually against a layer
python -c "
import great_expectations as ge
ctx = ge.get_context(context_root_dir='great_expectations')
ctx.run_checkpoint('silver_checkpoint')
"
```

## Anomaly Detection

The detector uses two methods depending on the metric:

| Method | Used for | Flags when |
|--------|----------|------------|
| Z-score | Row counts, trip counts, revenue | Value > 3σ from historical mean |
| IQR | Drop %, avg fare, avg distance | Value outside `[Q1 - 1.5×IQR, Q3 + 1.5×IQR]` |

```python
from anomaly_detection.detector import detect_zscore

result = detect_zscore("bronze_row_count", current_value=500_000, history=[...])
if result.is_anomaly:
    print(result.message)   # "z=4.21 ANOMALY"
```

## Repository Layout

```
├── great_expectations/
│   ├── expectations/          # JSON suites: bronze, silver, gold
│   ├── checkpoints/           # Checkpoint configs with Slack action
│   └── great_expectations.yml
├── lineage/
│   └── emitter.py             # OpenLineage START/COMPLETE/FAIL events
├── anomaly_detection/
│   ├── detector.py            # Z-score and IQR implementations
│   └── rules.py               # NYC Taxi metric rules
├── alerting/
│   └── slack_notifier.py      # Block Kit alerts + SLA breach messages
├── elementary/
│   ├── models/schema.yml      # Elementary anomaly test definitions
│   └── elementary_project.yml
├── dags/
│   └── data_quality_dag.py    # Airflow DAG (triggered after pipeline)
├── tests/                     # Unit tests for detector and notifier
└── docs/decisions/            # ADRs
```

## Design Decisions

- [ADR 001 — GE for validation, Elementary for anomaly detection](docs/decisions/001-ge-plus-elementary.md)
