"""Lab 4b: export pipeline and batch outputs into dashboard/data/.

The deployed dashboard reads this snapshot (small Parquet/JSON files), since
free hosting can't run Kafka and Spark. Locally, DASH_SOURCE=live makes the
dashboard read the Delta tables directly instead.
"""
import sys, pathlib, shutil, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import pandas as pd
from common.config import LAKE, OUT, DASH
from common.delta_read import read_delta


def main():
    DASH.mkdir(parents=True, exist_ok=True)
    for t in ["gold_category", "gold_state", "gold_timeline"]:
        df = read_delta(LAKE / t)
        df.to_parquet(DASH / f"{t}.parquet", index=False)
        print(f"{t:<22} {len(df):>6} rows")

    s = read_delta(LAKE / "silver_orders", ["order_id", "customer_state", "order_status", "payment_value",
                                            "payment_type", "n_items", "event_time"])
    s.sort_values("event_time").tail(500).to_parquet(DASH / "latest_orders.parquet", index=False)
    totals = {"orders": int(len(s)), "revenue": round(float(s.payment_value.sum()), 2),
              "first_event": str(s.event_time.min()), "last_event": str(s.event_time.max())}
    (DASH / "live_totals.json").write_text(json.dumps(totals))
    print(f"silver totals          {totals}")

    pd.read_parquet(OUT / "category_trends").to_parquet(DASH / "category_trends.parquet", index=False)
    pd.read_parquet(OUT / "category_monthly").to_parquet(DASH / "category_monthly.parquet", index=False)
    seg = pd.read_parquet(OUT / "customer_segments")
    seg.sample(min(4000, len(seg)), random_state=1).to_parquet(DASH / "segments_sample.parquet", index=False)
    seg.groupby("segment").size().rename("customers").reset_index().to_parquet(DASH / "segment_sizes.parquet", index=False)

    for f in ["cluster_profiles.json", "optimization_results.json", "recovery_results.json"]:
        if (OUT / f).exists():
            shutil.copy(OUT / f, DASH / f)
    for sub in ["sql", "mongo"]:
        (DASH / sub).mkdir(exist_ok=True)
        for f in (OUT / sub).glob("*.json"):
            shutil.copy(f, DASH / sub / f.name)
    size = sum(f.stat().st_size for f in DASH.rglob("*") if f.is_file())
    print(f"snapshot written to {DASH} ({size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
