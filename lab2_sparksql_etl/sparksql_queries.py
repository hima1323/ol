"""Lab 2b: SparkSQL queries on the cleaned Parquet tables (registered as temp views)."""
import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from common.spark import get_spark
from common.config import CLEAN, OUT

QUERIES = {
    "revenue_by_state": """
        SELECT c.customer_state AS state,
               COUNT(DISTINCT o.order_id) AS orders,
               ROUND(SUM(i.price), 2) AS revenue,
               ROUND(SUM(i.price) / COUNT(DISTINCT o.order_id), 2) AS avg_order_value
        FROM orders o
        JOIN customers c ON o.customer_id = c.customer_id
        JOIN order_items i ON o.order_id = i.order_id
        WHERE o.order_status = 'delivered'
        GROUP BY c.customer_state
        ORDER BY revenue DESC""",

    "top_categories": """
        SELECT p.category, COUNT(*) AS items_sold, ROUND(SUM(i.price), 2) AS revenue
        FROM order_items i JOIN products p ON i.product_id = p.product_id
        GROUP BY p.category ORDER BY revenue DESC LIMIT 10""",

    "monthly_gmv": """
        SELECT o.order_month, COUNT(DISTINCT o.order_id) AS orders, ROUND(SUM(i.price), 2) AS gmv
        FROM orders o JOIN order_items i ON o.order_id = i.order_id
        GROUP BY o.order_month ORDER BY o.order_month""",

    "late_delivery_by_state": """
        SELECT c.customer_state AS state,
               COUNT(*) AS delivered,
               ROUND(100 * AVG(CAST(o.is_late AS INT)), 1) AS late_pct,
               ROUND(AVG(o.delivery_days), 1) AS avg_days
        FROM orders o JOIN customers c ON o.customer_id = c.customer_id
        WHERE o.is_late IS NOT NULL
        GROUP BY c.customer_state HAVING COUNT(*) >= 100
        ORDER BY late_pct DESC""",

    "review_vs_late": """
        SELECT CASE WHEN o.is_late THEN 'late' ELSE 'on time' END AS delivery,
               ROUND(AVG(r.review_score), 2) AS avg_score, COUNT(*) AS reviews
        FROM orders o JOIN reviews r ON o.order_id = r.order_id
        WHERE o.is_late IS NOT NULL GROUP BY 1""",

    "top_sellers_per_state": """
        WITH s AS (
          SELECT se.seller_state AS state, i.seller_id, ROUND(SUM(i.price), 2) AS revenue,
                 RANK() OVER (PARTITION BY se.seller_state ORDER BY SUM(i.price) DESC) AS rnk
          FROM order_items i JOIN sellers se ON i.seller_id = se.seller_id
          GROUP BY se.seller_state, i.seller_id)
        SELECT state, seller_id, revenue FROM s WHERE rnk = 1 ORDER BY revenue DESC LIMIT 10""",

    "payment_mix": """
        SELECT payment_type, COUNT(*) AS payments, ROUND(SUM(payment_value), 2) AS value,
               ROUND(AVG(payment_installments), 1) AS avg_installments
        FROM payments GROUP BY payment_type ORDER BY value DESC""",
}


def main():
    spark = get_spark("lab2-sql")
    for t in ["orders", "customers", "order_items", "products", "sellers", "payments", "reviews"]:
        spark.read.parquet(str(CLEAN / t)).createOrReplaceTempView(t)

    out = OUT / "sql"
    out.mkdir(parents=True, exist_ok=True)
    for name, q in QUERIES.items():
        print(f"\n=== {name} ===")
        df = spark.sql(q)
        df.show(10, truncate=False)
        df.toPandas().to_json(out / f"{name}.json", orient="records")

    print("Partition pruning check (only 2018-01 files scanned):")
    spark.sql("SELECT COUNT(*) FROM orders WHERE order_month = '2018-01'").explain()
    spark.stop()


if __name__ == "__main__":
    main()
