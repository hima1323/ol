"""Lab 3d: K-means customer segmentation on RFM features.

Recency = days since last order, Frequency = number of orders,
Monetary = total paid. Frequency and Monetary are log-scaled, then all three
are standardised. k is chosen by silhouette score over k = 3..6.
"""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from common.spark import get_spark
from common.config import CLEAN, OUT


def label(r, med):
    if r["frequency"] >= 3:
        return "Loyal (3+ orders)"
    if r["frequency"] >= 1.5:
        return "Repeat buyers"
    if r["monetary"] > 2 * med["monetary"]:
        return "Big spenders"
    if r["recency"] < med["recency"]:
        return "Recent one-timers"
    return "Lapsed one-timers"


def main():
    spark = get_spark("lab3-kmeans")
    o = spark.read.parquet(str(CLEAN / "orders")).filter(F.col("order_status") == "delivered")
    c = spark.read.parquet(str(CLEAN / "customers")).select("customer_id", "customer_unique_id", "customer_state")
    pay = spark.read.parquet(str(CLEAN / "payments")).groupBy("order_id").agg(F.sum("payment_value").alias("paid"))

    ref = o.agg(F.max("order_purchase_timestamp")).first()[0]
    rfm = (o.join(c, "customer_id").join(pay, "order_id")
           .groupBy("customer_unique_id")
           .agg(F.datediff(F.lit(ref), F.max("order_purchase_timestamp")).alias("recency"),
                F.countDistinct("order_id").alias("frequency"),
                F.round(F.sum("paid"), 2).alias("monetary"),
                F.first("customer_state").alias("state"))
           .withColumn("log_f", F.log1p("frequency")).withColumn("log_m", F.log1p("monetary")))
    rfm.cache()
    print(f"Customers: {rfm.count()}")

    prep = Pipeline(stages=[VectorAssembler(inputCols=["recency", "log_f", "log_m"], outputCol="raw"),
                            StandardScaler(inputCol="raw", outputCol="features", withMean=True)]).fit(rfm)
    X = prep.transform(rfm).cache()

    ev = ClusteringEvaluator(featuresCol="features")
    best = None
    for k in range(3, 7):
        model = KMeans(k=k, seed=42, featuresCol="features").fit(X)
        s = ev.evaluate(model.transform(X))
        print(f"k={k}  silhouette={s:.3f}")
        if best is None or s > best[1]:
            best = (k, s, model)
    k, s, model = best
    print(f"Chosen k={k} (silhouette {s:.3f})")

    res = model.transform(X).select("customer_unique_id", "state", "recency", "frequency", "monetary",
                                    F.col("prediction").alias("cluster"))
    prof = (res.groupBy("cluster").agg(F.count("*").alias("customers"),
                                       F.round(F.avg("recency"), 0).alias("recency"),
                                       F.round(F.avg("frequency"), 2).alias("frequency"),
                                       F.round(F.avg("monetary"), 2).alias("monetary"))
            .orderBy("cluster").toPandas())
    med = {"recency": rfm.approxQuantile("recency", [0.5], 0.01)[0],
           "monetary": rfm.approxQuantile("monetary", [0.5], 0.01)[0]}
    prof["segment"] = [label(r, med) for _, r in prof.iterrows()]
    print(prof.to_string(index=False))

    seg = spark.createDataFrame(prof[["cluster", "segment"]])
    OUT.mkdir(parents=True, exist_ok=True)
    res.join(seg, "cluster").write.mode("overwrite").parquet(str(OUT / "customer_segments"))
    prof.to_json(OUT / "cluster_profiles.json", orient="records", indent=1)
    spark.stop()


if __name__ == "__main__":
    main()
