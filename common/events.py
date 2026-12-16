"""Builds one JSON-ready event per order (order + customer + items + payments)."""
import pandas as pd
from common.config import RAW


def load_order_events(limit=None):
    o = pd.read_csv(RAW / "olist_orders_dataset.csv")
    c = pd.read_csv(RAW / "olist_customers_dataset.csv", dtype={"customer_zip_code_prefix": str})
    it = pd.read_csv(RAW / "olist_order_items_dataset.csv")
    p = pd.read_csv(RAW / "olist_products_dataset.csv")
    pay = pd.read_csv(RAW / "olist_order_payments_dataset.csv")
    tr = pd.read_csv(RAW / "product_category_name_translation.csv", encoding="utf-8-sig")

    p = p.merge(tr, on="product_category_name", how="left")
    p["category"] = p["product_category_name_english"].fillna(p["product_category_name"]).fillna("unknown")
    it = it.merge(p[["product_id", "category"]], on="product_id", how="left")
    it["category"] = it["category"].fillna("unknown")

    o = o.merge(c[["customer_id", "customer_unique_id", "customer_city", "customer_state"]], on="customer_id", how="left")
    o = o.sort_values("order_purchase_timestamp").reset_index(drop=True)
    if limit:
        o = o.head(limit)

    items = {}
    for r in it[it.order_id.isin(o.order_id)].itertuples(index=False):
        items.setdefault(r.order_id, []).append(
            {"order_item_id": int(r.order_item_id), "product_id": r.product_id, "seller_id": r.seller_id,
             "category": r.category, "price": float(r.price), "freight_value": float(r.freight_value)})
    pays = pay.groupby("order_id").agg(payment_value=("payment_value", "sum"),
                                       payment_type=("payment_type", "first"),
                                       installments=("payment_installments", "max"))
    pays = {r.order_id: r for r in pays.reset_index().itertuples(index=False)}

    for r in o.itertuples(index=False):
        pv = pays.get(r.order_id)
        yield {
            "order_id": r.order_id,
            "customer_id": r.customer_id,
            "customer_unique_id": r.customer_unique_id,
            "customer_city": r.customer_city,
            "customer_state": r.customer_state,
            "order_status": r.order_status,
            "order_purchase_timestamp": r.order_purchase_timestamp,
            "payment_type": None if pv is None else pv.payment_type,
            "payment_value": None if pv is None else round(float(pv.payment_value), 2),
            "installments": None if pv is None else int(pv.installments),
            "items": items.get(r.order_id, []),
        }
