# Lab 2: SparkSQL and ETL (CSV → cleaned → Parquet)

`etl_csv_to_parquet.py` cleans each raw table and writes Parquet to `data/parquet/`:

| Table | Cleaning |
|---|---|
| customers / sellers | trim, de-duplicate on id, zip codes padded to 5 digits, city in title case, state upper case |
| products | category translated to English (broadcast join), missing category → `unknown`, missing weight → median |
| orders | timestamps parsed, `order_month`, `delivery_days`, `is_late` added; **partitioned by `order_month`** |
| order_items | non-positive prices dropped, `item_total` added |
| payments | zero-value payments dropped (9 rows), `not_defined` → `unknown` |
| reviews | invalid scores and broken ids dropped, latest review per order kept (559 rows dropped) |

`sparksql_queries.py` registers the Parquet tables as temp views and runs 7 SQL queries
(joins, `GROUP BY ... HAVING`, CTE + `RANK() OVER`), saving results to `data/outputs/sql/`:

```
revenue_by_state      SP R$5.07M (40,501 orders), RJ R$1.76M, MG R$1.55M ...
top_categories        health_beauty R$1.26M, watches_gifts R$1.21M, bed_bath_table R$1.04M ...
late_delivery_by_state AL 23.9% late, MA 19.7%, PI 16.0% ...
review_vs_late        on time 4.28 stars vs late 2.55 stars
```

It ends with `EXPLAIN` on a month filter to show partition pruning (`PartitionFilters: [order_month = 2018-01]`).
