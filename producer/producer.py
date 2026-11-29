import argparse
import time
from kafka import KafkaProducer

p = argparse.ArgumentParser()
p.add_argument("--file", required=True)
p.add_argument("--topic", default="acces_web")
p.add_argument("--broker", default="localhost:9092")
p.add_argument("--limit", type=int, default=0)      # 0 = whole file
p.add_argument("--delay", type=float, default=0.0)  # seconds between messages
p.add_argument("--rate", type=float, default=0.0)  # messages per second, 0 = as fast as possible
args = p.parse_args()

producer = KafkaProducer(bootstrap_servers=args.broker)
sent = 0
with open(args.file, "r", encoding="utf-8", errors="replace") as f:
    for line in f:
        line = line.rstrip("\n")
        if not line:
            continue
        producer.send(args.topic, line.encode("utf-8"))
        sent += 1
        if sent % 1000 == 0:
            print(f"sent {sent}")
        if args.limit and sent >= args.limit:
            break
        if args.rate:
            time.sleep(1 / args.rate)
        elif args.delay:
           time.sleep(args.delay)

producer.flush()
print(f"done: {sent} lines sent to {args.topic}")