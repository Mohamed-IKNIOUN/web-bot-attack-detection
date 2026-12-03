# IL-09 Pipeline Performance & Load Report

- **Generated (UTC):** 2026-11-24T19:33:36.900001+00:00
- **Mode:** Dry Run

## 1. Kafka Producer Throughput

| Target Rate (eps) | Events Sent | Elapsed (s) | Measured (eps) | Status |
|---:|---:|---:|---:|:---|
| 20 | 60 | 0.051 | 20.0 | simulated |
| 100 | 300 | 0.05 | 100.0 | simulated |
| 500 | 1500 | 0.051 | 500.0 | simulated |

## 2. Spark Processing Latency

- **Source:** `dry_run`
- **Bronze Micro-batch Latency (ms):** 420.0
- **Silver Hudi Write Duration (ms):** 1850.0
- **Gold MLlib Execution Time (ms):** 2340.0

## 3. Container CPU & RAM Snapshot (`docker stats --no-stream`)

| Container | CPU % | Memory Usage | Memory % |
|:---|---:|:---|---:|
| il09-kafka | 1.2% | 380MiB / 4GiB | 9.3% |
