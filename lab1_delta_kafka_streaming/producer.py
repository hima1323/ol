"""Lab 1b: Kafka producer that replays Olist orders as live JSON events.

Each event is one order (customer, status, payment, items with category),
keyed by order_id, in purchase-time order. event_time is the replay time.

  python producer.py --rate 50              # 50 orders/sec, forever-ish
  python producer.py --limit 2000 --rate 0  # 2000 orders as fast as possible
"""
import sys, pathlib, json, time, argparse
from datetime import datetime, timezone
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from kafka import KafkaProducer
from common.config import KAFKA, TOPIC
from common.events import load_order_events


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--rate", type=float, default=20, help="orders per second (0 = no limit)")
    ap.add_argument("--limit", type=int, default=None)
    args = ap.parse_args()

    prod = KafkaProducer(bootstrap_servers=KAFKA, acks="all", linger_ms=20, retries=5,
                         key_serializer=str.encode,
                         value_serializer=lambda v: json.dumps(v).encode())
    n, t0 = 0, time.time()
    try:
        for ev in load_order_events(args.limit):
            ev["event_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            prod.send(args.topic, key=ev["order_id"], value=ev)
            n += 1
            if n % 500 == 0:
                print(f"sent {n} orders ({n / (time.time() - t0):.0f}/s)", flush=True)
            if args.rate > 0:
                time.sleep(max(0.0, n / args.rate - (time.time() - t0)))
    except KeyboardInterrupt:
        pass
    prod.flush()
    print(f"done: {n} orders to topic '{args.topic}' in {time.time() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
