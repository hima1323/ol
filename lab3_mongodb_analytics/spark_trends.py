"""Lab 3c: Spark trend detection on monthly category sales.

For each category: monthly revenue, 3-month moving average, month-over-month
growth, and the slope of a least-squares line over the last 6 full months
(computed with covar_samp / var_samp). Slope as % of mean revenue per month
labels the category rising, falling or stable. Months more than 2 standard
deviations above the category's own mean are flagged as spikes.
"""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.spark import get_spark
from common.config import CLEAN, OUT

FIRST, LAST = "2017-01", "2018-08"   # months with complete data
WINDOW = 6
THRESH = 5.0                          # % per month


def main():
    spark = get_spark("lab3-trends")
    o = spark.read.parquet(str(CLEAN / "orders")).filter(F.col("order_status") != "canceled")
    i = spark.read.parquet(str(CLEAN / "order_items"))
    p = spark.read.parquet(str(CLEAN / "products")).select("product_id", "category").filter("category != 'unknown'")

    m = (i.join(o.select("order_id", "order_month"), "order_id").join(p, "product_id")
         .filter(F.col("order_month").between(FIRST, LAST))
         .groupBy("category", "order_month").agg(F.round(F.sum("price"), 2).alias("revenue"),
                                                 F.count("*").alias("items")))
    m = m.withColumn("t", F.months_between(F.to_date(F.concat("order_month", F.lit("-01"))),
                                           F.to_date(F.lit(FIRST + "-01"))).cast("int"))

    w = Window.partitionBy("category").orderBy("t")
    m = (m.withColumn("ma3", F.round(F.avg("revenue").over(w.rowsBetween(-2, 0)), 2))
         .withColumn("mom_pct", F.round(100 * (F.col("revenue") / F.lag("revenue").over(w) - 1), 1)))

    stats = m.groupBy("category").agg(F.avg("revenue").alias("mu"), F.stddev("revenue").alias("sd"))
    m = (m.join(stats, "category")
         .withColumn("z", F.round((F.col("revenue") - F.col("mu")) / F.col("sd"), 2))
         .withColumn("spike", F.col("z") > 2).drop("mu", "sd"))
    m.cache()

    max_t = m.agg(F.max("t")).first()[0]
    recent = m.filter(F.col("t") > max_t - WINDOW)
    trend = (recent.groupBy("category")
             .agg(F.count("*").alias("months"),
                  (F.covar_samp("t", "revenue") / F.var_samp("t")).alias("slope"),
                  F.avg("revenue").alias("mean_rev"),
                  F.sum("revenue").alias("rev_6m"))
             .filter((F.col("months") == WINDOW) & (F.col("rev_6m") > 20000))
             .withColumn("slope_pct", F.round(100 * F.col("slope") / F.col("mean_rev"), 1))
             .withColumn("trend", F.when(F.col("slope_pct") > THRESH, "rising")
                         .when(F.col("slope_pct") < -THRESH, "falling").otherwise("stable"))
             .select("category", F.round("rev_6m", 0).alias("rev_6m"), F.round("slope", 0).alias("slope_per_month"),
                     "slope_pct", "trend")
             .orderBy(F.desc("slope_pct")))

    print(f"Trend over the last {WINDOW} months ({LAST} back), categories with > R$20k revenue:")
    trend.show(50, truncate=False)
    print("Trend counts:")
    trend.groupBy("trend").count().show()
    print("Spike months (revenue > 2 sd above the category mean):")
    m.filter("spike").select("category", "order_month", "revenue", "z").orderBy(F.desc("z")).show(10, truncate=False)

    OUT.mkdir(parents=True, exist_ok=True)
    trend.write.mode("overwrite").parquet(str(OUT / "category_trends"))
    m.drop("t").write.mode("overwrite").parquet(str(OUT / "category_monthly"))
    spark.stop()


if __name__ == "__main__":
    main()
