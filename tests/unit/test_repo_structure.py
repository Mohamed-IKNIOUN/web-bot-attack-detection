"""Offline unit & structural validation tests for IL-09 M5 deliverables."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]


class TestRepoStructure(unittest.TestCase):
    def test_required_files_exist(self) -> None:
        required = [
            "docker-compose.yml",
            ".env.example",
            "scripts/init_db.sql",
            "airflow/dags/daily_security_pipeline.py",
            "grafana/provisioning/datasources/postgres.yml",
            "grafana/provisioning/dashboards/dashboard.yml",
            "grafana/dashboards/security_overview.json",
            "docker/spark/Dockerfile",
            "docker/spark/spark-defaults.conf",
            "docker/producer/Dockerfile",
            "src/producer/simulator.py",
            "DEMO_GUIDE.md",
            "scripts/run_demo.ps1",
            "scripts/run_demo.sh",
            "scripts/run_all_tests.ps1",
        ]
        for rel in required:
            with self.subTest(file=rel):
                self.assertTrue((REPO_ROOT / rel).is_file(), f"Missing required file: {rel}")

    def test_compose_has_no_version_key_and_has_security_net(self) -> None:
        content = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotRegex(content, r"(?m)^version\s*:")
        self.assertIn("security-net:", content)
        self.assertIn("apache/kafka:3.9.0", content)
        self.assertIn("cgr.dev/chainguard/minio:latest", content)
        self.assertIn("postgres:15-alpine", content)
        self.assertIn("apache/spark:3.5.3", (REPO_ROOT / "docker/spark/Dockerfile").read_text(encoding="utf-8"))
        self.assertIn("apache/airflow:2.9.1-python3.11", content)
        self.assertIn("grafana/grafana:10.4.2", content)

    def test_grafana_dashboard_is_valid_json(self) -> None:
        data = json.loads((REPO_ROOT / "grafana/dashboards/security_overview.json").read_text(encoding="utf-8"))
        self.assertEqual(data.get("uid"), "il09-security-overview")
        self.assertGreaterEqual(len(data.get("panels", [])), 4)

    def test_python_files_parse_cleanly(self) -> None:
        py_files = [
            "airflow/dags/daily_security_pipeline.py",
            "src/producer/simulator.py",
            "tests/integration/test_stack_integration.py",
            "tests/performance/benchmark_pipeline.py",
        ]
        for rel in py_files:
            with self.subTest(file=rel):
                src = (REPO_ROOT / rel).read_text(encoding="utf-8")
                ast.parse(src, filename=rel)


if __name__ == "__main__":
    unittest.main()
