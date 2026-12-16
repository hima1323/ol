from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, ArrayType)

ITEM = StructType([
    StructField("order_item_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
])

ORDER_EVENT = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
    StructField("order_status", StringType()),
    StructField("order_purchase_timestamp", StringType()),
    StructField("payment_type", StringType()),
    StructField("payment_value", DoubleType()),
    StructField("installments", IntegerType()),
    StructField("items", ArrayType(ITEM)),
    StructField("event_time", StringType()),
])
