# Olist real-time e-commerce analytics (Kafka · Spark · Delta Lake · MongoDB · Streamlit)

A big data course project on the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(99,441 orders, 2016–2018). Olist orders are replayed as live Kafka events, processed with Spark
Structured Streaming into a Delta Lake (bronze → silver → gold), analysed with SparkSQL, MongoDB and
Spark MLlib, and shown on a Streamlit + Plotly dashboard.

**Live dashboard:** https://olist-bigdata.streamlit.app

![Dashboard charts: revenue map, monthly revenue, category trends, reviews, recovery and optimisation](docs/dashboard_preview.png)

```
           CSV (Olist) ──► Lab 2 ETL ──► Parquet ──► SparkSQL / trends / K-means (Lab 2, 3)
                                            └──────► MongoDB reviews: CRUD + aggregation (Lab 3)
 producer.py ──► Kafka ──► Spark Structured Streaming ──► Delta: bronze ► silver ► gold (Lab 1, 4)
                                                                 │
                                                  Streamlit + Plotly dashboard (Lab 4)
            optimisation timings + crash/restart + time travel (Lab 5)
```

| Lab | Focus | Folder |
|---|---|---|
| 1 | Delta tables; Kafka setup, producer–consumer; stream processing Kafka → Spark → console / Delta | [`lab1_delta_kafka_streaming`](lab1_delta_kafka_streaming) |
| 2 | SparkSQL queries; ETL pipeline CSV → cleaned → Parquet | [`lab2_sparksql_etl`](lab2_sparksql_etl) |
| 3 | MongoDB CRUD + aggregation; Spark trend detection and K-means clustering | [`lab3_mongodb_analytics`](lab3_mongodb_analytics) |
| 4 | Integrated pipeline Kafka → Spark → Delta Lake; Streamlit / Plotly dashboard | [`lab4_integrated_pipeline`](lab4_integrated_pipeline), [`dashboard`](dashboard) |
| 5 | Spark job optimisation; recovery simulation | [`lab5_optimization_recovery`](lab5_optimization_recovery) |

## Quick start

Needs Java 17 or 21, Python 3.10+ and Docker.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./scripts/download_data.sh          # or unzip the Kaggle download into data/raw/
docker compose up -d                # Kafka (KRaft, localhost:9092) + MongoDB (localhost:27017)
./run_all.sh                        # every lab in order (about 15 minutes)
streamlit run dashboard/app.py      # http://localhost:8501
```

Live mode (three terminals):
```bash
python lab4_integrated_pipeline/pipeline.py --fresh
python lab1_delta_kafka_streaming/producer.py --rate 200
DASH_SOURCE=live streamlit run dashboard/app.py
```

The first Spark run downloads the Delta and Kafka connector jars from Maven Central.
Settings can be changed with environment variables: `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`,
`MONGO_URI`, `SPARK_DRIVER_MEMORY`, `OLIST_DATA`.

## Results (test run, 4-core machine)

- **Streaming:** all 99,441 orders through Kafka → bronze → silver → gold; silver de-duplicates by `order_id`.
- **SQL:** SP brings R$5.07M of R$13.2M delivered-order revenue; late orders average **2.55 stars vs 4.28** on time.
- **MongoDB:** 77.5% of 1-star reviews have a comment vs 36% of 5-star ones.
- **Trends:** 8 categories rising (pet_shop +10.5%/month), 21 falling (computers_accessories −15.5%).
- **K-means:** k = 5 (silhouette 0.535): recent one-timers, lapsed one-timers, big spenders, repeat buyers, loyal.
- **Optimisation:** caching 8.3x, shuffle partitions 3.0x, broadcast join 1.7x, whole pipeline 3.0x faster.
- **Recovery:** stream killed with SIGKILL at 1,740/5,000 rows → restart → 5,000 rows, 0 duplicates, 0 missing.
  Losing the checkpoint instead gives 5,000 duplicates. `RESTORE` undoes a corrupting write exactly.

## Deploying the dashboard

Free hosts can't run Kafka and Spark, so the deployed app reads the snapshot in `dashboard/data/`
(written by `lab4_integrated_pipeline/export_for_dashboard.py`, about 0.3 MB).

- **Streamlit Community Cloud:** push this repo to GitHub → share.streamlit.io → New app →
  main file `dashboard/app.py` (it installs `dashboard/requirements.txt`).
- **Render:** New → Blueprint → pick the repo; `render.yaml` sets the build and start commands.

## Layout

```
common/            config, Spark session (Delta + Kafka jars), event builder, schemas, helpers
data/raw/          Olist CSVs (not committed)
data/parquet/      cleaned tables (Lab 2)        data/lake/  Delta tables (Labs 1, 4, 5)
data/checkpoints/  streaming checkpoints         data/outputs/  results used by the dashboard
dashboard/         Streamlit app + data snapshot
```

## Credits

- Data: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (CC BY-NC-SA 4.0).
- Brazil state outlines in `dashboard/data/brazil_states.geojson`: simplified from
  [click_that_hood](https://github.com/codeforgermany/click_that_hood) (MIT licence).
