"""Airflow DAG: AdventureWorks manufacturing DW (Extract -> Staging -> Transform/Load -> DQ -> Audit).

Graph:
    extract_to_staging >> load_dimensions >> [4 fact loads in parallel] >> data_quality_gate
        >> mark_success
    any failure ------------------------------------------------------>> mark_failed
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.utils.trigger_rule import TriggerRule

from etl import dq_checks, extract, pipeline

DEFAULT_ARGS = {"owner": "bi-aol", "retries": 1, "retry_delay": timedelta(minutes=1)}


@dag(
    dag_id="aw_dw_pipeline",
    description="Incremental ETL: integrated AdventureWorks extract -> PostgreSQL star schema",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"until": Param(None, type=["null", "string"],
                           description="Optional cut-off on modified_date (demo of incremental load)")},
    tags=["etl", "data-warehouse", "aol"],
)
def aw_dw_pipeline():
    @task
    def extract_to_staging(params=None) -> dict:
        return extract.extract_to_staging(params.get("until") if params else None)

    @task
    def load_dimensions(info: dict) -> int:
        pipeline.load_dimensions(info["batch_id"])
        return info["batch_id"]

    @task
    def load_fact(batch_id: int, fact: str) -> int:
        return pipeline.load_fact(batch_id, fact)

    @task
    def data_quality_gate(batch_id: int) -> dict:
        return dq_checks.run_checks(batch_id)

    @task
    def mark_success(batch_id: int) -> dict:
        pipeline.finish(batch_id, True)
        return pipeline.table_counts(batch_id)

    @task(trigger_rule=TriggerRule.ONE_FAILED)
    def mark_failed(info: dict) -> None:
        pipeline.finish(info["batch_id"], False, "Airflow task failure, see task logs")

    info = extract_to_staging()
    batch_id = load_dimensions(info)
    facts = [load_fact.override(task_id=f"load_{f}")(batch_id, f) for f in pipeline.FACT_SQL]
    dq = data_quality_gate(batch_id)
    done = mark_success(batch_id)
    facts >> dq >> done
    [*facts, dq, done] >> mark_failed(info)


aw_dw_pipeline()
