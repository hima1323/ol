"""Lab 3a: MongoDB CRUD.

Loads cleaned reviews (joined with order state and product category) into the
`reviews` collection, then demonstrates Create / Read / Update / Delete.
"""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import pandas as pd
from pymongo import MongoClient, ASCENDING
from common.config import CLEAN, MONGO_URI, MONGO_DB


def build_docs():
    rev = pd.read_parquet(CLEAN / "reviews")
    ords = pd.read_parquet(CLEAN / "orders", columns=["order_id", "customer_id", "is_late", "delivery_days"])
    cust = pd.read_parquet(CLEAN / "customers", columns=["customer_id", "customer_state"])
    items = pd.read_parquet(CLEAN / "order_items", columns=["order_id", "product_id", "price"])
    prod = pd.read_parquet(CLEAN / "products", columns=["product_id", "category"])
    first = items.sort_values("price", ascending=False).drop_duplicates("order_id").merge(prod, on="product_id")
    df = (rev.merge(ords, on="order_id", how="left").merge(cust, on="customer_id", how="left")
          .merge(first[["order_id", "category", "price"]], on="order_id", how="left"))
    df["category"] = df["category"].fillna("unknown")
    df = df.astype(object).where(pd.notnull(df), None)
    for r in df.to_dict("records"):
        yield {
            "_id": r["review_id"] + "_" + r["order_id"],
            "order_id": r["order_id"],
            "score": int(r["review_score"]),
            "title": r["review_comment_title"],
            "comment": r["review_comment_message"],
            "created_at": r["review_creation_date"].to_pydatetime() if r["review_creation_date"] is not None else None,
            "state": r["customer_state"],
            "category": r["category"],
            "price": r["price"],
            "delivery": {"late": r["is_late"], "days": r["delivery_days"]},
        }


def main():
    db = MongoClient(MONGO_URI)[MONGO_DB]
    col = db.reviews
    col.drop()

    # CREATE
    docs = list(build_docs())
    col.insert_many(docs, ordered=False)
    col.create_index([("category", ASCENDING), ("score", ASCENDING)])
    col.create_index("state")
    print(f"CREATE  inserted {col.count_documents({})} reviews, indexes: {list(col.index_information())}")

    # READ
    q = {"category": "health_beauty", "score": 1, "comment": {"$ne": None}}
    print(f"READ    1-star health_beauty reviews with a comment: {col.count_documents(q)}")
    d = col.find_one(q, {"_id": 0, "score": 1, "comment": 1, "state": 1})
    print(f"        example: {d}")

    # UPDATE: tag reviews of late deliveries
    r = col.update_many({"delivery.late": True}, {"$set": {"tags": ["late_delivery"]}})
    print(f"UPDATE  tagged {r.modified_count} late-delivery reviews")
    r = col.update_one({"_id": docs[0]["_id"]}, {"$inc": {"helpful_votes": 1}})
    print(f"        incremented helpful_votes on one review: modified={r.modified_count}")

    # DELETE: remove reviews of orders that have no purchased item (cancelled / unavailable)
    r = col.delete_many({"price": None})
    print(f"DELETE  removed {r.deleted_count} reviews of orders with no items")
    print(f"Final count: {col.count_documents({})}")


if __name__ == "__main__":
    main()
