"""Lab 1a: Working with Delta tables.

Creates a Delta table of orders from the raw CSV, then shows UPDATE, DELETE,
MERGE (upsert), schema evolution, table history, time travel and OPTIMIZE.
"""
import sys, pathlib, shutil
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common.spark import get_spark
from common.config import RAW, LAKE

PATH = str(LAKE / "orders_delta")


def main():
    spark = get_spark("lab1-delta")
    shutil.rmtree(PATH, ignore_errors=True)

    orders = (spark.read.option("header", True).csv(str(RAW / "olist_orders_dataset.csv"))
              .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
              .select("order_id", "customer_id", "order_status", "order_purchase_timestamp"))
    old, new = orders.filter("order_purchase_timestamp < '2018-01-01'"), orders.filter("order_purchase_timestamp >= '2018-01-01'")

    # v0: CREATE
    old.write.format("delta").partitionBy("order_status").save(PATH)
    t = DeltaTable.forPath(spark, PATH)
    print(f"v0 CREATE  rows={t.toDF().count()}")

    # v1: UPDATE  (mark 'shipped' orders older than 2017-06 as 'lost')
    t.update("order_status = 'shipped' AND order_purchase_timestamp < '2017-06-01'", {"order_status": "'lost'"})
    lost = t.toDF().filter("order_status = 'lost'").count()
    print(f"v1 UPDATE  lost orders={lost}")

    # v2: DELETE  (drop cancelled orders)
    t.delete("order_status = 'canceled'")
    print(f"v2 DELETE  rows={t.toDF().count()}")

    # v3: MERGE   (upsert 2018 orders, plus a changed status for an existing one)
    one = old.filter("order_status = 'delivered'").limit(1).withColumn("order_status", F.lit("returned"))
    upd = new.unionByName(one)
    (t.alias("t").merge(upd.alias("s"), "t.order_id = s.order_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    ret = t.toDF().filter("order_status = 'returned'").count()
    print(f"v3 MERGE   rows={t.toDF().count()}  returned={ret}")

    # v4: schema evolution - append rows carrying a new column
    extra = new.limit(5).withColumn("order_id", F.concat(F.lit("new-"), "order_id")).withColumn("channel", F.lit("app"))
    extra.write.format("delta").mode("append").option("mergeSchema", "true").save(PATH)
    print(f"v4 SCHEMA  columns={spark.read.format('delta').load(PATH).columns}")

    print("\nHistory:")
    t.history().select("version", "operation", "operationMetrics.numOutputRows").show(truncate=False)

    print("Time travel:")
    for v in [0, 2, 4]:
        n = spark.read.format("delta").option("versionAsOf", v).load(PATH).count()
        print(f"  versionAsOf {v}: {n} rows")

    # OPTIMIZE (compaction + Z-order) and VACUUM dry run
    spark.sql(f"OPTIMIZE delta.`{PATH}` ZORDER BY (order_purchase_timestamp)").select("metrics.numFilesAdded", "metrics.numFilesRemoved").show()
    spark.sql(f"VACUUM delta.`{PATH}` RETAIN 168 HOURS DRY RUN").show(3, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
