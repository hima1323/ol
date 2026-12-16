"""Lab 5a: Spark job optimisation with before/after timings.

The order_items table is scaled up (default x20, about 2.25M rows) so the
differences are visible on a laptop. Each experiment runs a baseline and an
optimised version of the same job, 3 times each, and reports the median.
Jobs are forced with the 'noop' sink, so timings exclude writing output.

  1. Join strategy: sort-merge join vs broadcast join of small dimensions
  2. Shuffle partitions: 200 (default) vs sized to the data
  3. Caching: three aggregations re-reading the joined data vs one cached copy
  4. Partition pruning: filter one month on unpartitioned vs month-partitioned Parquet
  5. Everything together: naive pipeline vs optimised pipeline (with AQE)
"""
import sys, pathlib, time, json, shutil, argparse, statistics
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark import get_spark
from common.config import CLEAN, DATA, OUT

TMP = DATA / "opt"


def timed(fn, runs=3):
    fn()  # warm-up
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t0)
    return round(statistics.median(ts), 3)


def run(df):
    df.write.format("noop").mode("overwrite").save()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=int, default=20)
    args = ap.parse_args()

    spark = get_spark("lab5-optimise", shuffle=200)
    conf = spark.conf
    shutil.rmtree(TMP, ignore_errors=True)

    # build scaled fact tables once, stored as Parquet
    items = spark.read.parquet(str(CLEAN / "order_items"))
    orders = spark.read.parquet(str(CLEAN / "orders"))
    big_items = items.crossJoin(spark.range(args.scale).withColumnRenamed("id", "copy")) \
        .withColumn("order_id", F.concat_ws("-", "order_id", "copy")).drop("copy")
    big_orders = orders.crossJoin(spark.range(args.scale).withColumnRenamed("id", "copy")) \
        .withColumn("order_id", F.concat_ws("-", "order_id", "copy")).drop("copy")
    big_items.write.parquet(str(TMP / "items"))
    big_orders.write.parquet(str(TMP / "orders_flat"))
    big_orders.write.partitionBy("order_month").parquet(str(TMP / "orders_by_month"))

    it = spark.read.parquet(str(TMP / "items"))
    od = spark.read.parquet(str(TMP / "orders_flat"))
    prod = spark.read.parquet(str(CLEAN / "products")).select("product_id", "category")
    sel = spark.read.parquet(str(CLEAN / "sellers")).select("seller_id", "seller_state")
    print(f"scaled items: {it.count():,} rows, orders: {od.count():,} rows")

    results = []

    def record(name, base, opt, note):
        r = {"experiment": name, "baseline_s": base, "optimised_s": opt,
             "speedup": round(base / opt, 2) if opt else None, "change": note}
        results.append(r)
        print(f"{name:<22} baseline={base:>7.2f}s  optimised={opt:>7.2f}s  x{r['speedup']}  ({note})", flush=True)

    # fixed settings so each experiment changes one thing
    conf.set("spark.sql.adaptive.enabled", "false")

    # 1. join strategy
    job = lambda p, s: it.join(p, "product_id").join(s, "seller_id").groupBy("category", "seller_state").agg(F.sum("price"))
    conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    conf.set("spark.sql.shuffle.partitions", "16")
    b = timed(lambda: run(job(prod, sel)))
    o = timed(lambda: run(job(F.broadcast(prod), F.broadcast(sel))))
    record("broadcast join", b, o, "sort-merge join -> broadcast hint on products and sellers")

    # 2. shuffle partitions
    agg = lambda: it.groupBy("seller_id").agg(F.sum("price"), F.count("*"))
    conf.set("spark.sql.shuffle.partitions", "200")
    b = timed(lambda: run(agg()))
    conf.set("spark.sql.shuffle.partitions", str(spark.sparkContext.defaultParallelism * 2))
    o = timed(lambda: run(agg()))
    record("shuffle partitions", b, o, f"200 -> {spark.sparkContext.defaultParallelism * 2} partitions")

    # 3. caching a reused intermediate result
    joined = it.join(od.select("order_id", "order_month", "order_status"), "order_id")
    def three(df):
        run(df.groupBy("order_month").agg(F.sum("price")))
        run(df.groupBy("order_status").count())
        run(df.groupBy("seller_id").agg(F.avg("freight_value")))
    b = timed(lambda: three(joined), runs=2)
    cached = joined.cache()
    cached.count()
    o = timed(lambda: three(cached), runs=2)
    cached.unpersist()
    record("cache reused data", b, o, "re-join for each query -> cache() the join once")

    # 4. partition pruning
    flat = spark.read.parquet(str(TMP / "orders_flat"))
    part = spark.read.parquet(str(TMP / "orders_by_month"))
    b = timed(lambda: run(flat.filter("order_month = '2018-03'").groupBy("order_status").count()))
    o = timed(lambda: run(part.filter("order_month = '2018-03'").groupBy("order_status").count()))
    record("partition pruning", b, o, "scan all files -> partitionBy(order_month), read 1 folder")

    # 5. whole pipeline: naive vs optimised
    def pipeline(optimised):
        if optimised:
            conf.set("spark.sql.adaptive.enabled", "true")
            conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
            conf.set("spark.sql.shuffle.partitions", str(spark.sparkContext.defaultParallelism * 2))
            o_src = part.filter("order_month >= '2018-01'")
            p, s = F.broadcast(prod), F.broadcast(sel)
        else:
            conf.set("spark.sql.adaptive.enabled", "false")
            conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
            conf.set("spark.sql.shuffle.partitions", "200")
            o_src = flat.filter("order_month >= '2018-01'")
            p, s = prod, sel
        df = it.join(o_src.select("order_id", "order_month"), "order_id").join(p, "product_id").join(s, "seller_id")
        run(df.groupBy("order_month", "category").agg(F.sum("price")))
    b = timed(lambda: pipeline(False), runs=2)
    o = timed(lambda: pipeline(True), runs=2)
    record("full pipeline", b, o, "AQE + broadcast + right-sized shuffle + pruning")

    print("\nPhysical plan of the optimised join (look for BroadcastHashJoin):")
    job(F.broadcast(prod), F.broadcast(sel)).explain()

    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "optimization_results.json").write_text(json.dumps(results, indent=1))
    shutil.rmtree(TMP, ignore_errors=True)
    spark.stop()


if __name__ == "__main__":
    main()
