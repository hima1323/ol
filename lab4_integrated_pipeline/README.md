# Lab 4: integrated pipeline (Kafka → Spark → Delta Lake) + Streamlit/Plotly dashboard

```
producer.py ──► Kafka topic olist_orders (3 partitions)
                     │
                     ▼  Spark Structured Streaming (5 queries, 10 s micro-batches)
          bronze_orders   raw Kafka records
                     ▼
          silver_orders   parsed JSON, typed, de-duplicated by order_id (10-min watermark)
                     ▼
          gold_category / gold_state / gold_timeline   complete-mode aggregates
                     ▼
          dashboard/app.py (reads Delta with delta-rs, refreshes every 5 s)
```

Run it live (three terminals):
```bash
python lab4_integrated_pipeline/pipeline.py --fresh          # 1. pipeline
python lab1_delta_kafka_streaming/producer.py --rate 200     # 2. events
DASH_SOURCE=live streamlit run dashboard/app.py              # 3. dashboard
```

`export_for_dashboard.py` writes a small snapshot of the gold tables and every lab's
results to `dashboard/data/`; the deployed dashboard reads that snapshot.

Test run: all 99,441 orders replayed at 400/s → bronze 99,441, silver 99,441 (no duplicates),
gold_category 74 categories, gold_state 27 states, gold_timeline 29 ten-second windows.
