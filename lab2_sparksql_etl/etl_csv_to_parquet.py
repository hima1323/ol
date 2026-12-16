"""Lab 2a: ETL pipeline  raw CSV -> cleaned -> Parquet.

Cleaning steps per table: typed schema, trimmed strings, timestamps parsed,
duplicates dropped, nulls handled, categories translated to English and
derived columns added (delivery days, late flag, order month).
"""
import sys, pathlib, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark import get_spark
from common.config import RAW, CLEAN


def read(spark, name):
    return (spark.read.option("header", True).option("multiLine", True)
            .option("escape", '"').option("inferSchema", True)
            .csv(str(RAW / f"{name}.csv")))


def trim_all(df):
    return df.select([F.trim(F.col(c)).alias(c) if t == "string" else F.col(c) for c, t in df.dtypes])


def report(name, before, df):
    after = df.count()
    print(f"{name:<14} raw={before:>7}  clean={after:>7}  dropped={before - after}")


def main():
    spark = get_spark("lab2-etl")
    t0 = time.time()

    tr = read(spark, "product_category_name_translation")
    tr = tr.toDF("product_category_name", "category")

    # customers
    raw = read(spark, "olist_customers_dataset")
    cust = (trim_all(raw).dropDuplicates(["customer_id"])
            .withColumn("customer_zip_code_prefix", F.lpad(F.col("customer_zip_code_prefix").cast("string"), 5, "0"))
            .withColumn("customer_city", F.initcap("customer_city"))
            .withColumn("customer_state", F.upper("customer_state")))
    report("customers", raw.count(), cust)
    cust.write.mode("overwrite").parquet(str(CLEAN / "customers"))

    # sellers
    raw = read(spark, "olist_sellers_dataset")
    sel = (trim_all(raw).dropDuplicates(["seller_id"])
           .withColumn("seller_city", F.initcap("seller_city"))
           .withColumn("seller_state", F.upper("seller_state")))
    report("sellers", raw.count(), sel)
    sel.write.mode("overwrite").parquet(str(CLEAN / "sellers"))

    # products: translate category, fill missing with 'unknown', median-fill weight
    raw = read(spark, "olist_products_dataset")
    med = raw.approxQuantile("product_weight_g", [0.5], 0.01)[0]
    prod = (trim_all(raw).dropDuplicates(["product_id"])
            .join(F.broadcast(tr), "product_category_name", "left")
            .withColumn("category", F.coalesce("category", "product_category_name", F.lit("unknown")))
            .withColumnRenamed("product_name_lenght", "name_length")
            .withColumnRenamed("product_description_lenght", "description_length")
            .fillna({"product_weight_g": med, "product_photos_qty": 0}))
    report("products", raw.count(), prod)
    prod.write.mode("overwrite").parquet(str(CLEAN / "products"))

    # orders: parse timestamps, drop rows with no purchase time, derive delivery metrics
    raw = read(spark, "olist_orders_dataset")
    ts_cols = [c for c in raw.columns if "timestamp" in c or c.endswith("_at") or c.endswith("_date")]
    ords = trim_all(raw).dropDuplicates(["order_id"])
    for c in ts_cols:
        ords = ords.withColumn(c, F.to_timestamp(c))
    ords = (ords.filter(F.col("order_purchase_timestamp").isNotNull())
            .withColumn("order_month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
            .withColumn("delivery_days", F.round((F.unix_timestamp("order_delivered_customer_date") -
                                                  F.unix_timestamp("order_purchase_timestamp")) / 86400, 1))
            .withColumn("is_late", F.when(F.col("order_delivered_customer_date").isNull(), None)
                        .otherwise(F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"))))
    report("orders", raw.count(), ords)
    ords.write.mode("overwrite").partitionBy("order_month").parquet(str(CLEAN / "orders"))

    # order items: drop non-positive prices
    raw = read(spark, "olist_order_items_dataset")
    items = (trim_all(raw).dropDuplicates(["order_id", "order_item_id"])
             .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
             .filter(F.col("price") > 0)
             .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2)))
    report("order_items", raw.count(), items)
    items.write.mode("overwrite").parquet(str(CLEAN / "order_items"))

    # payments: drop zero-value payments, normalise 'not_defined'
    raw = read(spark, "olist_order_payments_dataset")
    pays = (trim_all(raw).dropDuplicates(["order_id", "payment_sequential"])
            .filter(F.col("payment_value") > 0)
            .withColumn("payment_type", F.when(F.col("payment_type") == "not_defined", "unknown").otherwise(F.col("payment_type"))))
    report("payments", raw.count(), pays)
    pays.write.mode("overwrite").parquet(str(CLEAN / "payments"))

    # reviews: some rows have broken ids/scores; keep valid 1-5 scores, latest review per order
    raw = read(spark, "olist_order_reviews_dataset")
    from pyspark.sql.window import Window
    w = Window.partitionBy("order_id").orderBy(F.col("review_answer_timestamp").desc())
    rev = (trim_all(raw)
           .withColumn("review_score", F.col("review_score").cast("int"))
           .filter(F.col("review_score").between(1, 5) & (F.length("order_id") == 32))
           .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
           .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
           .withColumn("has_comment", F.col("review_comment_message").isNotNull())
           .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn"))
    report("reviews", raw.count(), rev)
    rev.write.mode("overwrite").parquet(str(CLEAN / "reviews"))

    print(f"\nParquet written to {CLEAN} in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
