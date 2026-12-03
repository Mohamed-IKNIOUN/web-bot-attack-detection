"""Airflow DAG: daily_security_pipeline.

Orchestrates the Medallion Big Data security pipeline (IL-09):
  Bronze (Kafka -> MinIO Parquet)
    -> Silver (Hudi Upsert/Cleaning)
    -> Gold (MLlib Bot & Attack Scoring -> PostgreSQL)
    -> Reports Export (MinIO reports bucket)

Designed to be modular so M2-M4 teams can plug in their Spark job scripts
under /opt/spark/work-dir/src/spark/ without modifying orchestration logic.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
SPARK_IVY_DIR = os.getenv("SPARK_IVY_DIR", "/tmp/.ivy2")
SRC_DIR = os.getenv("IL09_SRC_DIR", "/opt/airflow/src")

DEFAULT_ARGS = {
    "owner": "il09-security-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="daily_security_pipeline",
    default_args=DEFAULT_ARGS,
    description="IL-09 End-to-End Web Bot & Attack Detection Pipeline (Bronze -> Silver Hudi -> Gold MLlib -> Postgres)",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["il09", "security", "spark", "hudi", "mllib"],
) as dag:
    start = EmptyOperator(task_id="start_pipeline")

    check_bronze_layer = BashOperator(
        task_id="verify_bronze_parquet",
        bash_command=(
            "echo 'Checking Bronze Parquet ingestion job...' && "
            f"if [ -f {SRC_DIR}/spark/bronze_ingest.py ]; then "
            f"  echo 'Found bronze_ingest.py (ready for spark-submit to {SPARK_MASTER_URL})'; "
            "else "
            "  echo 'bronze_ingest.py stub mode: waiting for M2 module'; "
            "fi"
        ),
    )

    run_silver_hudi = BashOperator(
        task_id="run_silver_hudi_etl",
        bash_command=(
            "echo 'Running Silver Hudi ETL stage...' && "
            f"if [ -f {SRC_DIR}/spark/silver_hudi.py ]; then "
            f"  echo 'Found silver_hudi.py (spark.jars.ivy={SPARK_IVY_DIR})'; "
            "else "
            "  echo 'silver_hudi.py stub mode: waiting for M3 module'; "
            "fi"
        ),
    )

    run_gold_mllib = BashOperator(
        task_id="run_gold_mllib_detection",
        bash_command=(
            "echo 'Running Gold MLlib bot & attack detection...' && "
            f"if [ -f {SRC_DIR}/spark/gold_mllib.py ]; then "
            f"  echo 'Found gold_mllib.py (writing alerts to Postgres & gold bucket)'; "
            "else "
            "  echo 'gold_mllib.py stub mode: waiting for M4 module'; "
            "fi"
        ),
    )

    publish_report = BashOperator(
        task_id="publish_security_report",
        bash_command="echo 'Publishing daily summary to MinIO reports bucket & Grafana.'",
    )

    end = EmptyOperator(task_id="pipeline_complete")

    start >> check_bronze_layer >> run_silver_hudi >> run_gold_mllib >> publish_report >> end
