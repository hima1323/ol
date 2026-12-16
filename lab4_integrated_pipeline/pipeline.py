"""Lab 4: integrated streaming pipeline  Kafka -> Spark -> Delta Lake (medallion).

  bronze_orders   raw Kafka records (key, value, partition, offset, timestamp)
  silver_orders   parsed, typed, de-duplicated by order_id (watermark 10 min)
  gold_*          complete-mode aggregates rewritten every micro-batch:
                  gold_category (revenue per category), gold_state (per state),
                  gold_timeline (orders and revenue per 10-second event-time window)

The Streamlit dashboard (dashboard/app.py, DASH_SOURCE=live) reads gold and
silver straight from Delta while this runs.

  python pipeline.py               # run until Ctrl+C
  python pipeline.py --seconds 120 # run for 2 minutes
"""
import sys, pathlib, argparse, time, shutil
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark import get_spark
from common.config import KAFKA, TOPIC, LAKE, CKPT
from common.schemas import ORDER_EVENT


def wait_for(path):
    """A downstream stream can only start once its upstream Delta table has a first commit."""
    while not (path / "_delta_log").exists():
        time.sleep(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--trigger", type=int, default=10)
    ap.add_argument("--seconds", type=int, default=0)
    ap.add_argument("--fresh", action="store_true", help="empty the topic and delete lake tables and checkpoints first")
    args = ap.parse_args()

    if args.fresh:
        from common.kafka_admin import reset_topic
        reset_topic(args.topic)
        for d in ["bronze_orders", "silver_orders", "gold_category", "gold_state", "gold_timeline"]:
            shutil.rmtree(LAKE / d, ignore_errors=True)
            shutil.rmtree(CKPT / d, ignore_errors=True)

    spark = get_spark("lab4-pipeline", kafka=True, shuffle=4)
    trig = f"{args.trigger} seconds"

    def sink(df, name, mode="append"):
        return (df.writeStream.format("delta").outputMode(mode).queryName(name)
                .option("checkpointLocation", str(CKPT / name)).trigger(processingTime=trig)
                .start(str(LAKE / name)))

    # BRONZE: raw Kafka records, nothing parsed
    kafka = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
             .option("subscribe", args.topic).option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", 5000).load())
    sink(kafka.select(F.col("key").cast("string"), F.col("value").cast("string"),
                      "topic", "partition", "offset", "timestamp"), "bronze_orders")

    # SILVER: read bronze as a stream, parse, type, de-duplicate
    wait_for(LAKE / "bronze_orders")
    bronze = spark.readStream.format("delta").load(str(LAKE / "bronze_orders"))
    silver = (bronze.select(F.from_json("value", ORDER_EVENT).alias("e"), F.col("timestamp").alias("kafka_ts"))
              .select("e.*", "kafka_ts")
              .withColumn("event_time", F.to_timestamp("event_time"))
              .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
              .withColumn("n_items", F.size("items"))
              .withColumn("items_value", F.aggregate("items", F.lit(0.0), lambda a, x: a + x["price"]))
              .filter(F.col("order_id").isNotNull())
              .withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["order_id"]))
    sink(silver, "silver_orders")

    # GOLD: aggregates over silver
    wait_for(LAKE / "silver_orders")
    s = spark.readStream.format("delta").load(str(LAKE / "silver_orders"))

    cat = (s.select("order_id", F.explode("items").alias("i"))
           .groupBy(F.col("i.category").alias("category"))
           .agg(F.count("*").alias("items"),
                F.round(F.sum("i.price"), 2).alias("revenue")))
    sink(cat, "gold_category", "complete")

    st = (s.groupBy("customer_state")
          .agg(F.count("*").alias("orders"), F.round(F.sum("payment_value"), 2).alias("revenue"),
               F.round(F.avg("payment_value"), 2).alias("avg_order_value")))
    sink(st, "gold_state", "complete")

    mn = (s.groupBy(F.window("event_time", "10 seconds").alias("w"))
          .agg(F.count("*").alias("orders"), F.round(F.sum("payment_value"), 2).alias("revenue"))
          .select(F.col("w.start").alias("window_start"), "orders", "revenue"))
    sink(mn, "gold_timeline", "complete")

    print("running queries:", [q.name for q in spark.streams.active], flush=True)
    if args.seconds:
        end = time.time() + args.seconds
        while time.time() < end and spark.streams.active:
            time.sleep(5)
        for q in spark.streams.active:
            q.stop()
        for t in ["bronze_orders", "silver_orders", "gold_category", "gold_state", "gold_timeline"]:
            print(f"{t:<15} rows={spark.read.format('delta').load(str(LAKE / t)).count()}")
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
