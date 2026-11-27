import argparse
from kafka import KafkaConsumer

p = argparse.ArgumentParser()
p.add_argument("--topic", default="acces_web")
p.add_argument("--broker", default="localhost:9092")
p.add_argument("--show", type=int, default=5)  # how many lines to print
args = p.parse_args()

consumer = KafkaConsumer(
    args.topic,
    bootstrap_servers=args.broker,
    auto_offset_reset="earliest",  # start from the first message
    group_id=None,                 # don't save progress: every run reads from the start
    consumer_timeout_ms=5000,      # stop after 5 s with no new message
)

count = 0
for msg in consumer:
    count += 1
    if count <= args.show:
        print(f"partition={msg.partition} offset={msg.offset} | {msg.value.decode('utf-8')}")

print(f"total messages read from {args.topic}: {count}")