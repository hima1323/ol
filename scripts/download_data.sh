#!/usr/bin/env bash
# Downloads the Olist Brazilian E-Commerce CSVs (public GitHub mirror of the Kaggle dataset).
# Or download from https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce and unzip into data/raw/.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw
B=https://raw.githubusercontent.com/spdrio/Brazilian-E-Commerce-Public-Dataset-by-Olist/master/files
for f in olist_customers_dataset olist_order_items_dataset olist_order_payments_dataset \
         olist_order_reviews_dataset olist_orders_dataset olist_products_dataset \
         olist_sellers_dataset product_category_name_translation; do
  [ -f "data/raw/$f.csv" ] || curl -fsSL -o "data/raw/$f.csv" "$B/$f.csv"
  echo "ok  data/raw/$f.csv"
done
