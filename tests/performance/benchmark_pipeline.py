"""Performance & Load Benchmark Suite for IL-09 Security Pipeline.

Measures:
  1. Kafka producer throughput at configurable event rates (e.g. 20, 100, 500 eps).
  2. Spark Bronze micro-batch latency, Silver Hudi write duration, Gold MLlib execution time.
  3. Container CPU & RAM usage snapshot (`docker stats --no-stream`) during load.

Outputs:
  - JSON report: reports/performance_benchmark.json
  - Markdown summary: docs/performance_report.md
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time
import uuid

REPO_ROOT = Path(__file__).resolve().parents[2]
JSON_REPORT_PATH = REPO_ROOT / "reports" / "performance_benchmark.json"
MD_REPORT_PATH = REPO_ROOT / "docs" / "performance_report.md"


def measure_kafka_throughput(rates: list[int], duration_sec: float = 3.0, dry_run: bool = False) -> list[dict]:
    results = []
    for target_eps in rates:
        total_events = max(int(target_eps * duration_sec), 10)
        start = time.perf_counter()
        if dry_run:
            time.sleep(0.05)
            actual_eps = float(target_eps)
            status = "simulated"
        else:
            payload_lines = "\n".join(
                json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "client_ip": f"10.0.1.{(i % 200) + 1}",
                        "method": "GET",
                        "path": "/products",
                        "status_code": 200,
                        "bytes_sent": 1024,
                        "response_time_ms": 12.5,
                        "user_agent": "benchmark-runner",
                        "label": "normal",
                    }
                )
                for i in range(total_events)
            ) + "\n"
            proc = subprocess.run(
                [
                    "docker",
                    "exec",
                    "-i",
                    "il09-kafka",
                    "/opt/kafka/bin/kafka-console-producer.sh",
                    "--bootstrap-server",
                    "localhost:9092",
                    "--topic",
                    "web-access-logs",
                ],
                input=payload_lines,
                text=True,
                capture_output=True,
                timeout=60,
                check=False,
            )
            elapsed = max(time.perf_counter() - start, 0.001)
            actual_eps = round(total_events / elapsed, 2)
            status = "ok" if proc.returncode == 0 else f"error:{proc.returncode}"

        elapsed = round(time.perf_counter() - start, 3)
        results.append(
            {
                "target_eps": target_eps,
                "events_sent": total_events,
                "elapsed_sec": elapsed,
                "measured_eps": actual_eps,
                "status": status,
            }
        )
    return results


def measure_spark_stages(dry_run: bool = False) -> dict:
    """Query Postgres `pipeline_metrics` for latest stage timings, or measure fallback."""
    stages = {"bronze_microbatch_ms": None, "silver_hudi_write_ms": None, "gold_mllib_exec_ms": None}
    if dry_run:
        return {"bronze_microbatch_ms": 420.0, "silver_hudi_write_ms": 1850.0, "gold_mllib_exec_ms": 2340.0, "source": "dry_run"}

    sql = (
        "SELECT stage || ':' || COALESCE(ROUND(AVG(duration_ms)::numeric, 2)::text, '0') "
        "FROM pipeline_metrics GROUP BY stage;"
    )
    proc = subprocess.run(
        [
            "docker",
            "exec",
            "il09-postgres",
            "psql",
            "-U",
            "security_user",
            "-d",
            "security_db",
            "-t",
            "-A",
            "-c",
            sql,
        ],
        text=True,
        capture_output=True,
        timeout=15,
        check=False,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        mapping = {"bronze": "bronze_microbatch_ms", "silver": "silver_hudi_write_ms", "gold": "gold_mllib_exec_ms"}
        for line in proc.stdout.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                if k.strip() in mapping:
                    stages[mapping[k.strip()]] = float(v.strip())
        stages["source"] = "postgres_pipeline_metrics"
    else:
        stages["source"] = "unavailable_no_metrics_recorded"
    return stages


def capture_docker_stats(dry_run: bool = False) -> list[dict]:
    if dry_run:
        return [{"name": "il09-kafka", "cpu": "1.2%", "mem_usage": "380MiB / 4GiB", "mem_perc": "9.3%"}]

    proc = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            '{"name":"{{.Name}}","cpu":"{{.CPUPerc}}","mem_usage":"{{.MemUsage}}","mem_perc":"{{.MemPerc}}"}',
        ],
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )
    stats = []
    if proc.returncode == 0:
        for line in proc.stdout.splitlines():
            line = line.strip()
            if line.startswith("{"):
                stats.append(json.loads(line))
    return stats


def write_reports(report: dict) -> None:
    JSON_REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    MD_REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    JSON_REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    lines = [
        "# IL-09 Pipeline Performance & Load Report",
        "",
        f"- **Generated (UTC):** {report['timestamp_utc']}",
        f"- **Mode:** {'Dry Run' if report['dry_run'] else 'Live Stack'}",
        "",
        "## 1. Kafka Producer Throughput",
        "",
        "| Target Rate (eps) | Events Sent | Elapsed (s) | Measured (eps) | Status |",
        "|---:|---:|---:|---:|:---|",
    ]
    for r in report["kafka_throughput"]:
        lines.append(
            f"| {r['target_eps']} | {r['events_sent']} | {r['elapsed_sec']} | {r['measured_eps']} | {r['status']} |"
        )

    s = report["spark_stages"]
    lines.extend(
        [
            "",
            "## 2. Spark Processing Latency",
            "",
            f"- **Source:** `{s.get('source')}`",
            f"- **Bronze Micro-batch Latency (ms):** {s.get('bronze_microbatch_ms')}",
            f"- **Silver Hudi Write Duration (ms):** {s.get('silver_hudi_write_ms')}",
            f"- **Gold MLlib Execution Time (ms):** {s.get('gold_mllib_exec_ms')}",
            "",
            "## 3. Container CPU & RAM Snapshot (`docker stats --no-stream`)",
            "",
            "| Container | CPU % | Memory Usage | Memory % |",
            "|:---|---:|:---|---:|",
        ]
    )
    for c in report["container_stats"]:
        lines.append(f"| {c['name']} | {c['cpu']} | {c['mem_usage']} | {c['mem_perc']} |")

    MD_REPORT_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="IL-09 Pipeline Performance Benchmark")
    parser.add_argument("--rates", default="20,100,500", help="Comma-separated target events/sec rates")
    parser.add_argument("--duration", type=float, default=3.0, help="Seconds per rate tier")
    parser.add_argument("--dry-run", action="store_true", help="Run without requiring live Docker containers")
    args = parser.parse_args()

    rates = [int(r.strip()) for r in args.rates.split(",") if r.strip()]
    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "dry_run": args.dry_run,
        "kafka_throughput": measure_kafka_throughput(rates, duration_sec=args.duration, dry_run=args.dry_run),
        "spark_stages": measure_spark_stages(dry_run=args.dry_run),
        "container_stats": capture_docker_stats(dry_run=args.dry_run),
    }
    write_reports(report)
    print(f"Saved JSON report to {JSON_REPORT_PATH}")
    print(f"Saved Markdown report to {MD_REPORT_PATH}")


if __name__ == "__main__":
    main()
