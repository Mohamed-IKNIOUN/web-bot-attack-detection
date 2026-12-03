#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== IL-09 Security Pipeline Demo Launcher ==="

if [ ! -f ".env" ]; then
  cp .env.example .env
  echo "Created .env from .env.example"
fi

echo "Building and starting core stack..."
docker compose up -d --build

echo "Waiting for core HTTP endpoints..."
wait_for_url() {
  local name="$1"
  local url="$2"
  for _ in $(seq 1 30); do
    if curl -sf "$url" >/dev/null 2>&1; then
      echo "  [OK] $name is healthy ($url)"
      return 0
    fi
    sleep 3
  done
  echo "  [WARN] $name did not become ready in time ($url)"
}

wait_for_url "MinIO" "http://localhost:9000/minio/health/live"
wait_for_url "Spark Master" "http://localhost:8082/"
wait_for_url "Airflow" "http://localhost:8085/health"
wait_for_url "Grafana" "http://localhost:3000/api/health"

echo "Starting traffic & attack simulator..."
docker compose --profile simulator up -d --build producer

echo "Opening dashboards (if xdg-open/open is available)..."
for url in "http://localhost:3000" "http://localhost:8085" "http://localhost:8082" "http://localhost:9001"; do
  if command -v xdg-open >/dev/null 2>&1; then
    xdg-open "$url" >/dev/null 2>&1 || true
  elif command -v open >/dev/null 2>&1; then
    open "$url" >/dev/null 2>&1 || true
  fi
done

echo "Demo stack is running! See DEMO_GUIDE.md for walkthrough & credentials."
