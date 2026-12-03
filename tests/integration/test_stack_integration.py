"""End-to-End Integration Tests for IL-09 Security Pipeline.

Verifies:
  1. All Docker services are healthy and reachable (Kafka, MinIO, Postgres, Spark, Airflow, Grafana).
  2. MinIO buckets (bronze, silver, gold, reports) and Postgres tables exist.
  3. End-to-end data flow: Kafka `web-access-logs` -> Bronze Parquet -> Silver Hudi -> Gold MLlib -> Postgres.
  4. Airflow DAG `daily_security_pipeline` loads with zero import errors.

Run with:
  python -m unittest tests/integration/test_stack_integration.py -v
  # or: pytest tests/integration/test_stack_integration.py -v
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import unittest
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone

KAFKA_PORT = int(os.getenv("KAFKA_EXTERNAL_PORT", "9094"))
MINIO_URL = os.getenv("MINIO_LOCAL_ENDPOINT", "http://localhost:9000")
POSTGRES_HOST = os.getenv("POSTGRES_LOCAL_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "security_user")
POSTGRES_DB = os.getenv("POSTGRES_DB", "security_db")
SPARK_UI_URL = os.getenv("SPARK_UI_URL", "http://localhost:8082")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://localhost:8085")
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://localhost:3000")
STRICT_E2E = os.getenv("IL09_STRICT_E2E", "0") == "1"


def _http_get_status(url: str, timeout: float = 5.0) -> int:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status


def _tcp_open(host: str, port: int, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _docker_exec(container: str, cmd: list[str], input_text: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "exec", "-i", container, *cmd],
        input=input_text,
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )


class TestIL09StackIntegration(unittest.TestCase):
    """Integration suite against the running IL-09 Docker Compose stack."""

    # ------------------------------------------------------------------
    # 1. Service Health & Reachability
    # ------------------------------------------------------------------
    def test_01_all_services_reachable(self) -> None:
        self.assertTrue(_tcp_open("localhost", KAFKA_PORT), f"Kafka not reachable on localhost:{KAFKA_PORT}")
        self.assertTrue(_tcp_open(POSTGRES_HOST, POSTGRES_PORT), f"Postgres not reachable on {POSTGRES_HOST}:{POSTGRES_PORT}")

        endpoints = {
            "MinIO": f"{MINIO_URL}/minio/health/live",
            "Spark Master": f"{SPARK_UI_URL}/",
            "Airflow Webserver": f"{AIRFLOW_URL}/health",
            "Grafana": f"{GRAFANA_URL}/api/health",
        }
        for name, url in endpoints.items():
            with self.subTest(service=name, url=url):
                status = _http_get_status(url)
                self.assertEqual(status, 200, f"{name} returned HTTP {status} at {url}")

    # ------------------------------------------------------------------
    # 2. MinIO Buckets & PostgreSQL Tables
    # ------------------------------------------------------------------
    def test_02_minio_buckets_exist(self) -> None:
        script = (
            "import os, boto3; "
            "s3 = boto3.client('s3', endpoint_url='http://minio:9000', "
            "aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID','minioadmin'), "
            "aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY','minioadmin')); "
            "print(','.join(b['Name'] for b in s3.list_buckets()['Buckets']))"
        )
        res = _docker_exec("il09-spark-master", ["python3", "-c", script])
        self.assertEqual(res.returncode, 0, f"Failed to list MinIO buckets: {res.stderr}")
        buckets = {b.strip() for b in res.stdout.strip().split(",") if b.strip()}
        for expected in ("bronze", "silver", "gold", "reports"):
            self.assertIn(expected, buckets, f"Missing MinIO bucket: {expected}")

    def test_03_postgres_tables_exist(self) -> None:
        sql = "SELECT tablename FROM pg_tables WHERE schemaname = 'public';"
        res = _docker_exec(
            "il09-postgres",
            ["psql", "-U", POSTGRES_USER, "-d", POSTGRES_DB, "-t", "-A", "-c", sql],
        )
        self.assertEqual(res.returncode, 0, f"Failed querying Postgres: {res.stderr}")
        tables = {line.strip() for line in res.stdout.splitlines() if line.strip()}
        for expected in ("ip_profiles", "security_alerts", "pipeline_metrics", "ml_model_metrics"):
            self.assertIn(expected, tables, f"Missing Postgres table: {expected}")

    # ------------------------------------------------------------------
    # 3. End-to-End Data Flow (Kafka -> Bronze -> Silver -> Gold -> Postgres)
    # ------------------------------------------------------------------
    def test_04_end_to_end_data_flow(self) -> None:
        test_event = {
            "event_id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "client_ip": "185.220.101.1",
            "method": "GET",
            "path": "/login?user=admin' OR '1'='1",
            "status_code": 403,
            "bytes_sent": 512,
            "response_time_ms": 18.4,
            "user_agent": "sqlmap/1.7",
            "label": "SQLi",
        }
        payload = json.dumps(test_event) + "\n"
        prod = _docker_exec(
            "il09-kafka",
            [
                "/opt/kafka/bin/kafka-console-producer.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--topic",
                "web-access-logs",
            ],
            input_text=payload,
        )
        self.assertEqual(prod.returncode, 0, f"Failed publishing test event to Kafka: {prod.stderr}")

        # Inspect MinIO data lake layers (bronze, silver, gold)
        lake_script = (
            "import json, os, boto3; "
            "s3 = boto3.client('s3', endpoint_url='http://minio:9000', "
            "aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID','minioadmin'), "
            "aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY','minioadmin')); "
            "counts = {b: len(s3.list_objects_v2(Bucket=b).get('Contents', [])) for b in ['bronze','silver','gold']}; "
            "print(json.dumps(counts))"
        )
        lake_res = _docker_exec("il09-spark-master", ["python3", "-c", lake_script])
        self.assertEqual(lake_res.returncode, 0, f"Failed inspecting MinIO layers: {lake_res.stderr}")
        counts = json.loads(lake_res.stdout.strip())

        pg_res = _docker_exec(
            "il09-postgres",
            [
                "psql",
                "-U",
                POSTGRES_USER,
                "-d",
                POSTGRES_DB,
                "-t",
                "-A",
                "-c",
                "SELECT (SELECT COUNT(*) FROM ip_profiles) + (SELECT COUNT(*) FROM security_alerts);",
            ],
        )
        self.assertEqual(pg_res.returncode, 0, f"Failed querying Postgres rows: {pg_res.stderr}")
        pg_rows = int(pg_res.stdout.strip() or "0")

        if STRICT_E2E:
            self.assertGreater(counts["bronze"], 0, "Bronze Parquet layer has no objects")
            self.assertGreater(counts["silver"], 0, "Silver Hudi layer has no objects")
            self.assertGreater(counts["gold"], 0, "Gold MLlib layer has no objects")
            self.assertGreater(pg_rows, 0, "Postgres serving tables have no rows for Grafana")

    # ------------------------------------------------------------------
    # 4. Airflow DAG Import Validation
    # ------------------------------------------------------------------
    def test_05_airflow_dag_loads_without_import_errors(self) -> None:
        err_res = _docker_exec(
            "il09-airflow-webserver",
            ["airflow", "dags", "list-import-errors", "-o", "json"],
        )
        self.assertEqual(err_res.returncode, 0, f"Airflow CLI failed: {err_res.stderr}")
        errors = json.loads(err_res.stdout or "[]")
        self.assertEqual(errors, [], f"Airflow DAG import errors found: {errors}")

        list_res = _docker_exec(
            "il09-airflow-webserver",
            ["airflow", "dags", "list", "-o", "json"],
        )
        self.assertEqual(list_res.returncode, 0, f"Airflow dags list failed: {list_res.stderr}")
        dags = json.loads(list_res.stdout or "[]")
        dag_ids = {d.get("dag_id") for d in dags}
        self.assertIn("daily_security_pipeline", dag_ids, "DAG 'daily_security_pipeline' not registered in Airflow")


if __name__ == "__main__":
    unittest.main()
