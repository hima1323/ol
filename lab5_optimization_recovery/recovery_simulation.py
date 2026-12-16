"""Lab 5b: failure and recovery simulation.

1. Produce N orders to a fresh Kafka topic.
2. Start the Kafka -> Delta stream (lab1/stream_to_delta.py) in small batches.
3. Kill it with SIGKILL part-way through (a crash, not a clean stop).
4. Restart it from the same checkpoint and let it catch up.
5. Check: every Kafka (partition, offset) is in Delta exactly once.
6. Contrast: losing the checkpoint replays the topic and creates duplicates.
7. Delta time travel: a buggy job corrupts the table; RESTORE undoes it.
"""
import sys, pathlib, os, signal, subprocess, time, shutil, json
ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka import KafkaConsumer, TopicPartition
from common.config import KAFKA, LAKE, CKPT, OUT
from common.delta_read import read_delta
from common.kafka_admin import reset_topic

TOPIC = "olist_recovery"
N = int(os.getenv("RECOVERY_N", 5000))
TABLE, CK = LAKE / "recovery_orders", CKPT / "recovery_orders"
TABLE2, CK2 = LAKE / "recovery_no_checkpoint", CKPT / "recovery_no_checkpoint"
PY = sys.executable
STREAM = str(ROOT / "lab1_delta_kafka_streaming" / "stream_to_delta.py")


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def end_offsets():
    c = KafkaConsumer(bootstrap_servers=KAFKA)
    tps = [TopicPartition(TOPIC, p) for p in c.partitions_for_topic(TOPIC)]
    e = c.end_offsets(tps)
    c.close()
    return {tp.partition: off for tp, off in e.items()}


def rows(path):
    try:
        return len(read_delta(path, ["order_id"]))
    except Exception:
        return 0


def stream(table, ck, *extra, **kw):
    return subprocess.Popen([PY, STREAM, "--topic", TOPIC, "--table", str(table), "--checkpoint", str(ck), *extra],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, **kw)


def check(path, offsets):
    df = read_delta(path, ["order_id", "partition", "offset"])
    expected = sum(offsets.values())
    dup = int(df.duplicated(["partition", "offset"]).sum())
    seen = set(zip(df.partition, df.offset))
    missing = sum(1 for p, n in offsets.items() for o in range(n) if (p, o) not in seen)
    return {"rows": len(df), "expected": expected, "duplicates": dup, "missing": missing,
            "distinct_orders": int(df.order_id.nunique())}


def main():
    for p in [TABLE, CK, TABLE2, CK2]:
        shutil.rmtree(p, ignore_errors=True)
    res = {}

    log(f"1. producing {N} orders to '{TOPIC}'")
    reset_topic(TOPIC)
    subprocess.run([PY, str(ROOT / "lab1_delta_kafka_streaming" / "producer.py"), "--topic", TOPIC,
                    "--limit", str(N), "--rate", "0"], check=True, stdout=subprocess.DEVNULL)
    offs = end_offsets()
    log(f"   topic end offsets {offs} (total {sum(offs.values())})")

    log("2. starting stream: 250 records per micro-batch, one batch every 2 s")
    p = stream(TABLE, CK, "--max-offsets", "250", "--trigger", "2")
    while rows(TABLE) < N * 0.3:
        time.sleep(1)
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    at_kill = rows(TABLE)
    res["rows_at_crash"] = at_kill
    log(f"3. CRASH: killed the stream with SIGKILL at {at_kill}/{N} rows")

    log("4. restarting from the same checkpoint")
    t0 = time.time()
    stream(TABLE, CK, "--once").wait()
    res["catch_up_seconds"] = round(time.time() - t0, 1)
    res["with_checkpoint"] = check(TABLE, offs)
    log(f"5. after recovery: {res['with_checkpoint']}")

    log("6. contrast: same stream, but the checkpoint is lost after the first run")
    stream(TABLE2, CK2, "--once").wait()
    shutil.rmtree(CK2)
    stream(TABLE2, CK2, "--once").wait()
    res["checkpoint_lost"] = check(TABLE2, offs)
    log(f"   without checkpoint: {res['checkpoint_lost']}")

    log("7. Delta time travel: corrupting the table, then RESTORE")
    from common.spark import get_spark
    from delta.tables import DeltaTable
    spark = get_spark("lab5-timetravel")
    t = DeltaTable.forPath(spark, str(TABLE))
    total = lambda df: round(df.agg({"payment_value": "sum"}).first()[0], 2)
    good_v = t.history(1).first()["version"]
    good = {"rows": t.toDF().count(), "revenue": total(t.toDF())}

    # the 'buggy job': a currency bug multiplies SP payments by 100, then a bad filter deletes delivered orders
    t.update("customer_state = 'SP'", {"payment_value": "payment_value * 100"})
    t.delete("order_status = 'delivered'")
    bad = {"rows": t.toDF().count(), "revenue": total(t.toDF())}
    log(f"   good v{good_v}: {good}")
    log(f"   after bad writes: {bad}")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLE}`").select("version", "operation", "operationParameters").show(5, truncate=60)

    old = spark.read.format("delta").option("versionAsOf", good_v).load(str(TABLE))
    log(f"   versionAsOf {good_v} still reads: rows={old.count()} revenue={total(old)}")
    spark.sql(f"RESTORE TABLE delta.`{TABLE}` TO VERSION AS OF {good_v}")
    fixed = {"rows": t.toDF().count(), "revenue": total(t.toDF())}
    log(f"   after RESTORE: {fixed}  matches good version: {fixed == good}")
    res["time_travel"] = {"good_version": int(good_v), "good": good, "corrupted": bad, "restored": fixed,
                          "restored_ok": fixed == good}
    spark.stop()

    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "recovery_results.json").write_text(json.dumps(res, indent=1))
    ok = res["with_checkpoint"]["duplicates"] == 0 and res["with_checkpoint"]["missing"] == 0
    log(f"RESULT: exactly-once after crash = {ok}; RESTORE ok = {res['time_travel']['restored_ok']}")


if __name__ == "__main__":
    main()
