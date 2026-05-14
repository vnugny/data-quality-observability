# ADR 001: Great Expectations for row-level validation, Elementary for column-level anomalies

## Status
Accepted

## Context
We need two distinct quality layers: schema/constraint validation at pipeline run time, and ongoing anomaly detection over historical metric trends.

## Decision
- **Great Expectations** for run-time checkpoint validation (row counts, nulls, value ranges) — fires immediately after each Spark job and blocks the DAG on failure.
- **Elementary** for dbt-native anomaly detection — runs inside dbt test and monitors column distributions over a rolling 14-day window.

## Consequences
- GE catches hard data quality failures fast, before bad data reaches downstream consumers
- Elementary catches soft drift (e.g. average fare slowly creeping up) that rule-based checks miss
- Both tools write results to the same Postgres metadata DB used by Airflow, enabling a unified quality dashboard
