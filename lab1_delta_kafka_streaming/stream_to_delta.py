"""Lab 1e: Spark Structured Streaming  Kafka -> Delta sink (exactly-once).

The checkpoint stores Kafka offsets and the Delta sink commits each
micro-batch atomically, so a restart resumes where it stopped with no lost
or duplicated rows. Lab 5's recovery simulation drives this script.
"""
import sys, pathlib, argparse
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark import get_spark
from common.config import KAFKA, TOPIC, LAKE, CKPT
from common.schemas import ORDER_EVENT


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--table", default=str(LAKE / "orders_stream"))
    ap.add_argument("--checkpoint", default=str(CKPT / "orders_stream"))
    ap.add_argument("--max-offsets", type=int, default=1000, help="max Kafka records per micro-batch")
    ap.add_argument("--trigger", type=int, default=5, help="seconds between micro-batches")
    ap.add_argument("--once", action="store_true", help="process everything available, then stop")
    ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = run forever)")
    args = ap.parse_args()

    spark = get_spark("lab1-delta-sink", kafka=True, shuffle=4)
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", args.topic).option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", args.max_offsets).load())
    ev = (raw.select("partition", "offset", F.col("timestamp").alias("kafka_ts"),
                     F.from_json(F.col("value").cast("string"), ORDER_EVENT).alias("e"))
          .select("e.*", "partition", "offset", "kafka_ts")
          .withColumn("event_time", F.to_timestamp("event_time"))
          .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp")))

    w = ev.writeStream.format("delta").option("checkpointLocation", args.checkpoint).outputMode("append")
    w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime=f"{args.trigger} seconds")
    q = w.start(args.table)
    print(f"streaming {args.topic} -> {args.table}", flush=True)

    if args.once:
        q.awaitTermination()
    elif args.seconds:
        q.awaitTermination(args.seconds); q.stop()
    else:
        q.awaitTermination()
    n = spark.read.format("delta").load(args.table).count()
    print(f"table rows: {n}", flush=True)


if __name__ == "__main__":
    main()
