"""Lab 1c: plain Kafka consumer (no Spark) that prints a running summary."""
import sys, pathlib, json, argparse
from collections import Counter
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from kafka import KafkaConsumer
from common.config import KAFKA, TOPIC


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--group", default="olist-console")
    ap.add_argument("--max", type=int, default=None, help="stop after N messages")
    args = ap.parse_args()

    c = KafkaConsumer(args.topic, bootstrap_servers=KAFKA, group_id=args.group,
                      auto_offset_reset="earliest", enable_auto_commit=True,
                      consumer_timeout_ms=10000, value_deserializer=lambda b: json.loads(b))
    n, rev, states = 0, 0.0, Counter()
    for m in c:
        e = m.value
        n += 1
        rev += e["payment_value"] or 0
        states[e["customer_state"]] += 1
        if n <= 3:
            print(f"p{m.partition}@{m.offset} {e['order_id']} {e['customer_state']} R${e['payment_value']} items={len(e['items'])}")
        if n % 500 == 0:
            print(f"{n} orders  revenue=R${rev:,.0f}  top states={states.most_common(3)}")
        if args.max and n >= args.max:
            break
    print(f"consumed {n} orders  revenue=R${rev:,.0f}  top states={states.most_common(5)}")
    c.close()


if __name__ == "__main__":
    main()
