"""Web traffic & attack simulator integration stub (M1 interface).

Produces JSON web-access-log events to Kafka topic `web-access-logs`.
M1 teammates can extend or replace this module while keeping the CLI flags
(`--bootstrap-servers`, `--topic`, `--rate`, `--count`, `--attack-ratio`).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
import random
import time
import uuid

NORMAL_PATHS = ["/", "/products", "/api/v1/items", "/login", "/search?q=shoes", "/about"]
ATTACK_PATHS = [
    "/login?user=admin' OR '1'='1",
    "/api/v1/items?id=1 UNION SELECT * FROM users",
    "/../../etc/passwd",
    "/wp-admin/install.php",
    "/search?q=<script>alert(1)</script>",
]
USER_AGENTS_NORMAL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Safari/605.1.15",
]
USER_AGENTS_BOT = ["sqlmap/1.7", "python-requests/2.31.0", "Nikto/2.1.6", "curl/8.4.0"]


def build_event(attack_ratio: float = 0.2) -> dict:
    is_attack = random.random() < attack_ratio
    if is_attack:
        ip = random.choice(["185.220.101.1", "45.155.205.99", "192.168.50.66"])
        path = random.choice(ATTACK_PATHS)
        ua = random.choice(USER_AGENTS_BOT)
        status = random.choice([401, 403, 404, 500])
        attack_type = random.choice(["SQLi", "XSS", "BruteForce", "PathTraversal", "ScraperBot"])
    else:
        ip = f"10.0.{random.randint(1, 20)}.{random.randint(10, 240)}"
        path = random.choice(NORMAL_PATHS)
        ua = random.choice(USER_AGENTS_NORMAL)
        status = random.choice([200, 200, 200, 304])
        attack_type = "normal"

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "client_ip": ip,
        "method": random.choice(["GET", "POST"]),
        "path": path,
        "status_code": status,
        "bytes_sent": random.randint(250, 8192),
        "response_time_ms": round(random.uniform(5.0, 450.0), 2),
        "user_agent": ua,
        "label": attack_type,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="IL-09 Web Traffic & Attack Simulator")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_WEB_LOGS", "web-access-logs"))
    parser.add_argument("--rate", type=float, default=float(os.getenv("SIMULATOR_RATE_EPS", "25")))
    parser.add_argument("--count", type=int, default=0, help="0 means run continuously")
    parser.add_argument("--attack-ratio", type=float, default=float(os.getenv("SIMULATOR_ATTACK_RATIO", "0.20")))
    args = parser.parse_args()

    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    interval = 1.0 / max(args.rate, 0.1)
    sent = 0
    print(f"Streaming to {args.topic} on {args.bootstrap_servers} at ~{args.rate} eps...")
    try:
        while args.count == 0 or sent < args.count:
            event = build_event(args.attack_ratio)
            producer.send(args.topic, value=event)
            sent += 1
            if sent % 100 == 0:
                producer.flush()
                print(f"Sent {sent} events...")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("Simulator stopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"Total events sent: {sent}")


if __name__ == "__main__":
    main()
