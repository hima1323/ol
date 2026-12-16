# Lab 1: Delta tables, Kafka, stream processing

| Script | What it shows |
|---|---|
| `delta_basics.py` | Create a Delta table, then UPDATE, DELETE, MERGE (upsert), schema evolution, `DESCRIBE HISTORY`, time travel (`versionAsOf`), `OPTIMIZE ... ZORDER BY` |
| `producer.py` | Kafka producer replaying Olist orders as JSON events (key = `order_id`, `acks=all`), at a set rate |
| `consumer.py` | Plain Kafka consumer (consumer group, offsets) printing a running revenue summary |
| `stream_to_console.py` | Spark Structured Streaming: Kafka → parse JSON → console (raw rows + running total per state) |
| `stream_to_delta.py` | Kafka → Delta sink with a checkpoint (exactly-once; reused by the Lab 5 recovery test) |

```bash
docker compose up -d
python lab1_delta_kafka_streaming/delta_basics.py
python lab1_delta_kafka_streaming/producer.py --limit 2000 --rate 0
python lab1_delta_kafka_streaming/consumer.py --max 2000
python lab1_delta_kafka_streaming/stream_to_console.py --seconds 30
python lab1_delta_kafka_streaming/stream_to_delta.py --once
```

Output from a test run:
```
v0 CREATE  rows=45430
v1 UPDATE  lost orders=195
v2 DELETE  rows=45139
v3 MERGE   rows=99150  returned=1
v4 SCHEMA  columns=[order_id, customer_id, order_status, order_purchase_timestamp, channel]
Time travel: versionAsOf 0: 45430 rows | versionAsOf 2: 45139 | versionAsOf 4: 99155
OPTIMIZE: 36 small files compacted into 10

consumed 2000 orders  revenue=R$338,138  top states=[(SP, 722), (RJ, 303), (MG, 278), ...]
streaming olist_orders -> data/lake/orders_stream   table rows: 2000
```
