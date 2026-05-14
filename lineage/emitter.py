"""
OpenLineage event emitter for the NYC Taxi pipeline.

Wraps each Spark job with START/COMPLETE/FAIL events so column-level
lineage is tracked in Marquez (or any OpenLineage-compatible backend).

Usage:
    from lineage.emitter import LineageEmitter

    with LineageEmitter("bronze-ingest", run_id="...") as emitter:
        emitter.emit_start(inputs=[...], outputs=[...])
        # ... run spark job ...
        emitter.emit_complete(outputs_with_stats=[...])
"""
import os
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import requests


MARQUEZ_URL = os.getenv("MARQUEZ_URL", "http://localhost:5000")
NAMESPACE   = os.getenv("LINEAGE_NAMESPACE", "data-platform")


@dataclass
class DatasetFacet:
    name: str
    namespace: str
    columns: list[dict[str, str]] = field(default_factory=list)   # [{"name": "col", "type": "string"}]
    row_count: int | None = None


class LineageEmitter:
    def __init__(self, job_name: str, run_id: str | None = None):
        self.job_name = job_name
        self.run_id   = run_id or str(uuid.uuid4())
        self._start_time: datetime | None = None

    def emit_start(self, inputs: list[DatasetFacet], outputs: list[DatasetFacet]) -> None:
        self._start_time = datetime.now(timezone.utc)
        self._post_event("START", inputs, outputs)

    def emit_complete(self, inputs: list[DatasetFacet], outputs: list[DatasetFacet]) -> None:
        self._post_event("COMPLETE", inputs, outputs)

    def emit_fail(self, inputs: list[DatasetFacet], outputs: list[DatasetFacet], error: str) -> None:
        self._post_event("FAIL", inputs, outputs, error=error)

    def _post_event(
        self,
        event_type: str,
        inputs: list[DatasetFacet],
        outputs: list[DatasetFacet],
        error: str | None = None,
    ) -> None:
        payload = {
            "eventType": event_type,
            "eventTime": datetime.now(timezone.utc).isoformat(),
            "run": {
                "runId": self.run_id,
                "facets": {
                    "errorMessage": {"message": error} if error else {},
                },
            },
            "job": {
                "namespace": NAMESPACE,
                "name": self.job_name,
                "facets": {
                    "sourceCodeLocation": {
                        "_producer": "data-lakehouse-pipeline",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SourceCodeLocationJobFacet.json",
                        "type": "git",
                        "url": "https://github.com/vnugny/data-lakehouse-pipeline",
                    }
                },
            },
            "inputs":  [self._dataset_to_ol(d) for d in inputs],
            "outputs": [self._dataset_to_ol(d) for d in outputs],
            "producer": "https://github.com/vnugny/data-quality-observability",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
        }

        try:
            resp = requests.post(
                f"{MARQUEZ_URL}/api/v1/lineage",
                json=payload,
                timeout=5,
            )
            resp.raise_for_status()
        except Exception as exc:
            # Lineage emission must never fail the pipeline
            print(f"[lineage] WARNING: failed to emit {event_type} event — {exc}")

    @staticmethod
    def _dataset_to_ol(ds: DatasetFacet) -> dict[str, Any]:
        facets: dict[str, Any] = {}
        if ds.columns:
            facets["schema"] = {
                "_producer": "data-lakehouse-pipeline",
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SchemaDatasetFacet.json",
                "fields": ds.columns,
            }
        if ds.row_count is not None:
            facets["dataQualityMetrics"] = {
                "_producer": "data-lakehouse-pipeline",
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DataQualityMetricsDatasetFacet.json",
                "rowCount": ds.row_count,
            }
        return {"namespace": ds.namespace, "name": ds.name, "facets": facets}


# ── Predefined dataset descriptors for the NYC Taxi pipeline ──────────────────

BRONZE_SCHEMA = [
    {"name": "VendorID",          "type": "integer"},
    {"name": "pickup_datetime",   "type": "timestamp"},
    {"name": "dropoff_datetime",  "type": "timestamp"},
    {"name": "passenger_count",   "type": "integer"},
    {"name": "trip_distance",     "type": "double"},
    {"name": "fare_amount",       "type": "double"},
    {"name": "PULocationID",      "type": "integer"},
    {"name": "DOLocationID",      "type": "integer"},
    {"name": "_ingested_at",      "type": "timestamp"},
]

SILVER_SCHEMA = BRONZE_SCHEMA + [
    {"name": "trip_duration_mins", "type": "double"},
    {"name": "pickup_date",        "type": "date"},
    {"name": "pickup_hour",        "type": "integer"},
    {"name": "_transformed_at",    "type": "timestamp"},
]

GOLD_HOURLY_SCHEMA = [
    {"name": "pickup_date",         "type": "date"},
    {"name": "pickup_hour",         "type": "integer"},
    {"name": "trip_count",          "type": "long"},
    {"name": "avg_fare",            "type": "double"},
    {"name": "total_fare",          "type": "double"},
    {"name": "avg_distance_miles",  "type": "double"},
    {"name": "avg_duration_mins",   "type": "double"},
]


def bronze_dataset(year: int, month: int, row_count: int | None = None) -> DatasetFacet:
    return DatasetFacet(
        name=f"s3a://bronze/nyc_taxi/yellow/year={year}/month={month:02d}",
        namespace=NAMESPACE,
        columns=BRONZE_SCHEMA,
        row_count=row_count,
    )


def silver_dataset(year: int, month: int, row_count: int | None = None) -> DatasetFacet:
    return DatasetFacet(
        name=f"s3a://silver/nyc_taxi/yellow/year={year}/month={month:02d}",
        namespace=NAMESPACE,
        columns=SILVER_SCHEMA,
        row_count=row_count,
    )


def gold_dataset(table: str, row_count: int | None = None) -> DatasetFacet:
    return DatasetFacet(
        name=f"s3a://gold/nyc_taxi/{table}",
        namespace=NAMESPACE,
        columns=GOLD_HOURLY_SCHEMA,
        row_count=row_count,
    )
