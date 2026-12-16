"""Lab 1d: Spark Structured Streaming  Kafka -> console.

Parses the JSON events and prints, every 5 s, the micro-batch's orders and a
running revenue total per state.
"""
import sys, pathlib, argparse
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark import get_spark
from common.config import KAFKA, TOPIC
from common.schemas import ORDER_EVENT


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = run until Ctrl+C)")
    args = ap.parse_args()

    spark = get_spark("lab1-console", kafka=True, shuffle=4)
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", args.topic).option("startingOffsets", "earliest").load())
    ev = raw.select(F.from_json(F.col("value").cast("string"), ORDER_EVENT).alias("e")).select("e.*")

    q1 = (ev.select("order_id", "customer_state", "order_status", "payment_value", F.size("items").alias("n_items"))
          .writeStream.format("console").option("numRows", 5).option("truncate", False)
          .trigger(processingTime="5 seconds").start())
    q2 = (ev.groupBy("customer_state").agg(F.count("*").alias("orders"), F.round(F.sum("payment_value"), 2).alias("revenue"))
          .orderBy(F.desc("revenue"))
          .writeStream.outputMode("complete").format("console").option("numRows", 5)
          .trigger(processingTime="5 seconds").start())
    if args.seconds:
        spark.streams.awaitAnyTermination(args.seconds)
        q1.stop(); q2.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
