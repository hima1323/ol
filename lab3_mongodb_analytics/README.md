# Lab 3: MongoDB CRUD + aggregation, Spark trend detection and clustering

Run Lab 2's ETL first (these read `data/parquet/`).

| Script | What it shows |
|---|---|
| `mongo_crud.py` | Loads 99k reviews (with state, category, delivery info as an embedded doc) into `olist.reviews`; indexes; Create / Read / Update (`update_many`, `$inc`) / Delete |
| `mongo_aggregations.py` | 5 pipelines: avg score by category, score distribution with %, late vs on-time score per state (`$cond`), monthly reviews (`$dateToString`), comment rate by score |
| `spark_trends.py` | Monthly revenue per category, 3-month moving average and month-on-month growth (window functions), least-squares slope over the last 6 months (`covar_samp / var_samp`) → rising / stable / falling, z-score spike detection |
| `spark_clustering.py` | RFM features per customer → log + StandardScaler → K-means, k chosen by silhouette (k = 3..6), segments labelled from cluster profiles |

Results from a test run:
```
Mongo: 1-star reviews have a written comment 77.5% of the time vs 36% for 5-star;
       late delivery drops the average score by ~2 stars in RJ, CE, PA, PE.
Trends (Mar-Aug 2018): 8 rising (e.g. pet_shop +10.5%/month, telephony +10.2%),
       21 falling (e.g. computers_accessories -15.5%, cool_stuff -17.3%).
K-means: k=5 (silhouette 0.535)
  Recent one-timers 35,830 | Lapsed one-timers 26,997 | Big spenders 27,729
  Repeat buyers 2,573      | Loyal (3+ orders) 228
```
