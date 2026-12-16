"""Lab 3b: MongoDB aggregation pipelines on the `reviews` collection."""
import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pymongo import MongoClient
from common.config import MONGO_URI, MONGO_DB, OUT

PIPELINES = {
    # average score by category (categories with >= 200 reviews), worst first
    "score_by_category": [
        {"$match": {"category": {"$ne": "unknown"}}},
        {"$group": {"_id": "$category", "avg_score": {"$avg": "$score"}, "reviews": {"$sum": 1}}},
        {"$match": {"reviews": {"$gte": 200}}},
        {"$project": {"_id": 0, "category": "$_id", "avg_score": {"$round": ["$avg_score", 2]}, "reviews": 1}},
        {"$sort": {"avg_score": 1}},
    ],
    # score distribution (1-5 stars) with share of total
    "score_distribution": [
        {"$group": {"_id": "$score", "n": {"$sum": 1}}},
        {"$group": {"_id": None, "total": {"$sum": "$n"}, "rows": {"$push": {"score": "$_id", "n": "$n"}}}},
        {"$unwind": "$rows"},
        {"$project": {"_id": 0, "score": "$rows.score", "reviews": "$rows.n",
                      "pct": {"$round": [{"$multiply": [{"$divide": ["$rows.n", "$total"]}, 100]}, 1]}}},
        {"$sort": {"score": 1}},
    ],
    # late vs on-time delivery effect on score, per state ($facet-free, uses $cond)
    "late_effect_by_state": [
        {"$match": {"delivery.late": {"$ne": None}}},
        {"$group": {"_id": "$state",
                    "late_avg": {"$avg": {"$cond": ["$delivery.late", "$score", None]}},
                    "ontime_avg": {"$avg": {"$cond": ["$delivery.late", None, "$score"]}},
                    "n": {"$sum": 1}}},
        {"$match": {"n": {"$gte": 500}}},
        {"$project": {"_id": 0, "state": "$_id", "n": 1,
                      "late_avg": {"$round": ["$late_avg", 2]}, "ontime_avg": {"$round": ["$ontime_avg", 2]},
                      "gap": {"$round": [{"$subtract": ["$ontime_avg", "$late_avg"]}, 2]}}},
        {"$sort": {"gap": -1}},
    ],
    # monthly review volume and average score
    "monthly_reviews": [
        {"$match": {"created_at": {"$ne": None}}},
        {"$group": {"_id": {"$dateToString": {"format": "%Y-%m", "date": "$created_at"}},
                    "reviews": {"$sum": 1}, "avg_score": {"$avg": "$score"}}},
        {"$project": {"_id": 0, "month": "$_id", "reviews": 1, "avg_score": {"$round": ["$avg_score", 2]}}},
        {"$sort": {"month": 1}},
    ],
    # share of reviews that leave a written comment, by score
    "comment_rate_by_score": [
        {"$group": {"_id": "$score", "with_comment": {"$sum": {"$cond": [{"$ne": ["$comment", None]}, 1, 0]}},
                    "n": {"$sum": 1}}},
        {"$project": {"_id": 0, "score": "$_id",
                      "comment_pct": {"$round": [{"$multiply": [{"$divide": ["$with_comment", "$n"]}, 100]}, 1]}}},
        {"$sort": {"score": 1}},
    ],
}


def main():
    col = MongoClient(MONGO_URI)[MONGO_DB].reviews
    out = OUT / "mongo"
    out.mkdir(parents=True, exist_ok=True)
    for name, p in PIPELINES.items():
        rows = list(col.aggregate(p))
        print(f"\n=== {name} ({len(rows)} rows) ===")
        for r in rows[:8]:
            print("  ", r)
        (out / f"{name}.json").write_text(json.dumps(rows, indent=1))


if __name__ == "__main__":
    main()
