import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.getenv("OLIST_DATA", ROOT / "data"))
RAW = DATA / "raw"
CLEAN = DATA / "parquet"
LAKE = DATA / "lake"
CKPT = DATA / "checkpoints"
OUT = DATA / "outputs"
DASH = ROOT / "dashboard" / "data"

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "olist_orders")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "olist")

SPARK_VER = "4.0.1"
