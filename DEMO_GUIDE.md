# Web Bot & Attack Detection (IL-09) — Final Demo & Delivery Guide

This guide provides the end-to-end live presentation script, service URLs, default credentials, and Windows/Docker troubleshooting steps for **Milestone M5 — Integration & Delivery**.

---

## 1. Service UI URLs & Default Credentials

| Service | URL | Username | Password | Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Grafana** | <http://localhost:3000> | `admin` | `admin` | Auto-provisioned `SecurityPostgres` datasource & `IL-09 Web Bot & Attack Detection` dashboard |
| **Airflow Webserver** | <http://localhost:8085> | `admin` | `admin` | DAG: `daily_security_pipeline` (mapped to `8085` to avoid Windows `8080` conflicts) |
| **Spark Master WebUI** | <http://localhost:8082> | — | — | Mapped to `8082` to avoid Windows `8080` conflicts |
| **Spark Worker WebUI** | <http://localhost:8083> | — | — | Shows executor allocation (`2G`, `2 cores`) |
| **MinIO Console** | <http://localhost:9001> | `minioadmin` | `minioadmin` | Buckets: `bronze`, `silver`, `gold`, `reports` |
| **MinIO S3 API** | <http://localhost:9000> | `minioadmin` | `minioadmin` | S3A endpoint for Spark & Hudi |
| **PostgreSQL** | `localhost:5432` | `security_user` | `security_pass` | Databases: `security_db`, `airflow` |
| **Kafka (External)** | `localhost:9094` | — | — | KRaft mode; topic `web-access-logs` (internal: `kafka:9092`) |

---

## 2. Step-by-Step Live Demo Script

### Automated Launch (Recommended)
- **Windows (PowerShell):**
  ```powershell
  .\scripts\run_demo.ps1
  ```
- **Linux / macOS:**
  ```bash
  chmod +x scripts/run_demo.sh
  ./scripts/run_demo.sh
  ```

### Manual Walkthrough (for Presentation Narration)

1. **Prepare Environment & Start Core Stack**
   ```powershell
   Copy-Item .env.example .env -ErrorAction SilentlyContinue
   docker compose up -d --build
   ```
   Wait until `docker compose ps` shows `kafka`, `postgres`, `spark-master`, `spark-worker`, `airflow-webserver`, and `grafana` as `healthy` (and `kafka-init`, `minio-init`, `airflow-init` as `Exited (0)`).

2. **Stream Simulated Web Traffic & Attacks (M1)**
   ```powershell
   docker compose --profile simulator up -d --build producer
   docker compose logs -f --tail=20 producer
   ```
   Verify events are flowing into Kafka `web-access-logs`.

3. **Run Bronze -> Silver Hudi -> Gold MLlib Stages (M2–M4)**
   Submit your team's Spark jobs to `spark://spark-master:7077` (or trigger via Airflow):
   ```powershell
   # Example Spark submit template (with Ivy cache in /tmp/.ivy2):
   docker exec il09-spark-master /opt/spark/bin/spark-submit `
     --master spark://spark-master:7077 `
     --conf spark.jars.ivy=/tmp/.ivy2 `
     /opt/spark/work-dir/src/spark/bronze_ingest.py
   ```

4. **Show MinIO Data Lake Buckets**
   Open <http://localhost:9001> (`minioadmin` / `minioadmin`) and browse:
   - `bronze` — raw Parquet micro-batches
   - `silver` — cleaned Apache Hudi tables
   - `gold` — MLlib bot/attack scores & IP profiles
   - `reports` — exported benchmark & daily summary reports

5. **Show Apache Airflow Orchestration**
   Open <http://localhost:8085> (`admin` / `admin`), unpause `daily_security_pipeline`, and click **Trigger DAG** to show end-to-end orchestration.

6. **Show Grafana Live Security Dashboard**
   Open <http://localhost:3000> (`admin` / `admin`) -> **Dashboards** -> **IL-09 Security** -> **IL-09 Web Bot & Attack Detection**.

7. **Run Automated Verification & Benchmarks**
   ```powershell
   .\scripts\run_all_tests.ps1
   ```

---

## 3. Troubleshooting (Windows & Docker)

- **Port `8080` already in use on Windows:**
  Spark Master UI is mapped to **`8082`** and Airflow Webserver to **`8085`** specifically to avoid conflicts with Windows services or local IIS/proxies on `8080`.
- **Kafka KRaft volume permission errors (`AccessDeniedException` on `/var/lib/kafka/data`):**
  `docker-compose.yml` sets `user: "0:0"` on the `kafka` service so KRaft can initialize and write logs cleanly on Docker Desktop for Windows.
- **Spark `--packages` Ivy permission error (`/.ivy2` not writable):**
  `docker/spark/Dockerfile` and `spark-defaults.conf` configure `spark.jars.ivy=/tmp/.ivy2` backed by the named volume `spark_ivy_cache`.
- **Airflow `airflow-webserver` slow to become healthy:**
  Allow 30–60 seconds on first boot while `airflow-init` completes `airflow db migrate`. Check progress with `docker compose logs -f airflow-init`.
- **Line endings (CRLF vs LF) in shell scripts on Windows:**
  If `run_demo.sh` or `airflow` bash scripts fail with `\r: command not found`, convert line endings to LF (`git config --global core.autocrlf input`).
- **WSL2 / Docker Desktop memory exhaustion:**
  Ensure Docker Desktop has at least **6–8 GB RAM** allocated in *Settings -> Resources* when running Kafka + Spark + Airflow + Grafana simultaneously.
