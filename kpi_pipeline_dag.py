"""
Airflow DAG: Automated KPI Analytics Pipeline
Orchestrates: ingest → validate → transform → model → feature store export
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator

from pipeline.ingest import run_ingest
from pipeline.validate import run_validation
from pipeline.transform import run_transformation
from pipeline.load import run_star_schema_load
from pipeline.kpi_aggregation import run_kpi_aggregation
from pipeline.feature_export import run_feature_store_export

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="kpi_analytics_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end KPI analytics pipeline across finance, supply chain, and operations",
    schedule_interval="0 6 * * *",  # Daily at 06:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["kpi", "finance", "supply-chain", "operations"],
) as dag:

    start = DummyOperator(task_id="start")

    ingest = PythonOperator(
        task_id="raw_ingest",
        python_callable=run_ingest,
        op_kwargs={"source": "s3", "target_schema": "raw"},
    )

    validate = PythonOperator(
        task_id="contract_validation",
        python_callable=run_validation,
        op_kwargs={"schema": "raw", "fail_threshold": 0.05},
    )

    transform = PythonOperator(
        task_id="pyspark_transformation",
        python_callable=run_transformation,
        op_kwargs={"source_schema": "raw", "target_schema": "staging"},
    )

    load = PythonOperator(
        task_id="star_schema_load",
        python_callable=run_star_schema_load,
        op_kwargs={"source_schema": "staging", "target_schema": "analytics"},
    )

    kpi_agg = PythonOperator(
        task_id="kpi_aggregation",
        python_callable=run_kpi_aggregation,
        op_kwargs={"domains": ["finance", "supply_chain", "operations"]},
    )

    feature_export = PythonOperator(
        task_id="feature_store_export",
        python_callable=run_feature_store_export,
        op_kwargs={"target_schema": "feature_store"},
    )

    end = DummyOperator(task_id="end")

    start >> ingest >> validate >> transform >> load >> kpi_agg >> feature_export >> end
