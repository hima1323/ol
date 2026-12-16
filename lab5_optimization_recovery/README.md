# Lab 5: Spark job optimisation and recovery simulation

## `optimize_jobs.py`
order_items scaled x20 (2.25M rows); each job timed 3 times (median), forced with the `noop` sink.

| Experiment | Baseline | Optimised | Speed-up | Change |
|---|---|---|---|---|
| broadcast join | 1.51 s | 0.87 s | 1.7x | sort-merge join → `broadcast()` on products and sellers |
| shuffle partitions | 0.57 s | 0.19 s | 3.0x | 200 → 8 partitions |
| cache reused data | 3.99 s | 0.48 s | 8.3x | re-join for each of 3 queries → `cache()` once |
| partition pruning | 0.12 s | 0.10 s | 1.2x | scan all files → `partitionBy(order_month)` |
| full pipeline | 5.35 s | 1.76 s | 3.0x | AQE + broadcast + right-sized shuffle + pruning |

(Times are from a 4-core sandbox; yours will differ. Pruning gains little here because
Parquet min/max statistics already skip most row groups on data this size.)

## `recovery_simulation.py`
1. Produces 5,000 orders to a fresh topic.
2. Starts `stream_to_delta.py` (250 records per batch) and **kills it with SIGKILL** at ~30%.
3. Restarts from the same checkpoint.
4. Checks every Kafka `(partition, offset)` appears in Delta exactly once.
5. Contrast: deletes the checkpoint and restarts → the topic is replayed → duplicates.
6. A "buggy job" multiplies SP payments by 100 and deletes delivered orders;
   `DESCRIBE HISTORY` + `versionAsOf` show the damage, `RESTORE TABLE ... TO VERSION AS OF` undoes it.

Test run:
```
CRASH: killed the stream with SIGKILL at 1740/5000 rows
after recovery:      rows 5000, duplicates 0, missing 0
without checkpoint:  rows 10000, duplicates 5000
good v10: rows 5000, revenue 847,670.20 | after bad writes: rows 353, revenue 2,725,286.61
after RESTORE: rows 5000, revenue 847,670.20  (matches)
```
