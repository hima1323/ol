#!/usr/bin/env bash
# Runs every lab end to end. Needs: Java 17+, Python 3.10+, Docker.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PY:-python}

./scripts/download_data.sh
docker compose up -d
sleep 10

echo "== Lab 1: Delta basics, Kafka producer/consumer, streaming =="
$PY lab1_delta_kafka_streaming/delta_basics.py
$PY lab1_delta_kafka_streaming/producer.py --limit 2000 --rate 0
$PY lab1_delta_kafka_streaming/consumer.py --max 2000
$PY lab1_delta_kafka_streaming/stream_to_console.py --seconds 30
$PY lab1_delta_kafka_streaming/stream_to_delta.py --once

echo "== Lab 2: ETL and SparkSQL =="
$PY lab2_sparksql_etl/etl_csv_to_parquet.py
$PY lab2_sparksql_etl/sparksql_queries.py

echo "== Lab 3: MongoDB and Spark analytics =="
$PY lab3_mongodb_analytics/mongo_crud.py
$PY lab3_mongodb_analytics/mongo_aggregations.py
$PY lab3_mongodb_analytics/spark_trends.py
$PY lab3_mongodb_analytics/spark_clustering.py

echo "== Lab 4: integrated pipeline (5 minutes) =="
$PY lab4_integrated_pipeline/pipeline.py --fresh --seconds 330 &
PIPE=$!
sleep 20
$PY lab1_delta_kafka_streaming/producer.py --rate 400
wait $PIPE

echo "== Lab 5: optimisation and recovery =="
$PY lab5_optimization_recovery/optimize_jobs.py
$PY lab5_optimization_recovery/recovery_simulation.py

$PY lab4_integrated_pipeline/export_for_dashboard.py
echo "Done. Start the dashboard with: streamlit run dashboard/app.py"
