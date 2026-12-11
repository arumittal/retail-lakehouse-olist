# Databricks notebook source
"""Silver layer: clean, typed and deduplicated versions of the bronze tables.

What happens here:
- Cast strings to proper types (timestamps, integers, decimals).
- Trim text and standardise case for city names.
- Drop rows with a missing business key.
- Remove duplicates on each table's business key.
- Fix the misspelled Olist column names (e.g. product_name_lenght).
"""

# COMMAND ----------

import os
import sys

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:  # running as a Databricks notebook
    _here = os.getcwd()
_root = os.path.abspath(os.path.join(_here, "..", ".."))
if _root not in sys.path:
    sys.path.insert(0, _root)

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from src.config import TABLE_FORMAT, table

spark = SparkSession.builder.getOrCreate()

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"

# COMMAND ----------


def bronze(name: str) -> DataFrame:
    """Read a bronze table without its audit columns."""
    return spark.table(table("bronze", name)).drop("_ingested_at", "_source_file")


def to_ts(col: str):
    return F.to_timestamp(F.col(col), TS_FORMAT)


def clean_text(col: str):
    return F.trim(F.col(col))


def dedupe(df: DataFrame, keys: list) -> DataFrame:
    """Drop rows with a null key, then keep one row per key."""
    return df.dropna(subset=keys).dropDuplicates(keys)


def save(df: DataFrame, name: str) -> int:
    (
        df.withColumn("_processed_at", F.current_timestamp())
        .write.format(TABLE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table("silver", name))
    )
    count = spark.table(table("silver", name)).count()
    print(f"silver_{name:<22} {count:>10,} rows")
    return count


# COMMAND ----------


def build_customers() -> DataFrame:
    df = bronze("customers").select(
        clean_text("customer_id").alias("customer_id"),
        clean_text("customer_unique_id").alias("customer_unique_id"),
        clean_text("customer_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(clean_text("customer_city")).alias("city"),
        F.upper(clean_text("customer_state")).alias("state"),
    )
    return dedupe(df, ["customer_id"])


def build_geolocation() -> DataFrame:
    # The raw file has many rows per zip prefix; keep one averaged point per prefix.
    df = bronze("geolocation").select(
        clean_text("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        F.col("geolocation_lat").cast("double").alias("lat"),
        F.col("geolocation_lng").cast("double").alias("lng"),
        F.initcap(clean_text("geolocation_city")).alias("city"),
        F.upper(clean_text("geolocation_state")).alias("state"),
    )
    return (
        df.dropna(subset=["zip_code_prefix"])
        .groupBy("zip_code_prefix")
        .agg(
            F.avg("lat").alias("lat"),
            F.avg("lng").alias("lng"),
            F.first("city", ignorenulls=True).alias("city"),
            F.first("state", ignorenulls=True).alias("state"),
        )
    )


def build_orders() -> DataFrame:
    df = bronze("orders").select(
        clean_text("order_id").alias("order_id"),
        clean_text("customer_id").alias("customer_id"),
        F.lower(clean_text("order_status")).alias("order_status"),
        to_ts("order_purchase_timestamp").alias("purchased_at"),
        to_ts("order_approved_at").alias("approved_at"),
        to_ts("order_delivered_carrier_date").alias("delivered_to_carrier_at"),
        to_ts("order_delivered_customer_date").alias("delivered_to_customer_at"),
        to_ts("order_estimated_delivery_date").alias("estimated_delivery_at"),
    )
    return dedupe(df, ["order_id"])


def build_order_items() -> DataFrame:
    df = bronze("order_items").select(
        clean_text("order_id").alias("order_id"),
        F.col("order_item_id").cast("int").alias("order_item_id"),
        clean_text("product_id").alias("product_id"),
        clean_text("seller_id").alias("seller_id"),
        to_ts("shipping_limit_date").alias("shipping_limit_at"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
    )
    return dedupe(df, ["order_id", "order_item_id"])


def build_order_payments() -> DataFrame:
    df = bronze("order_payments").select(
        clean_text("order_id").alias("order_id"),
        F.col("payment_sequential").cast("int").alias("payment_sequential"),
        F.lower(clean_text("payment_type")).alias("payment_type"),
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
    )
    return dedupe(df, ["order_id", "payment_sequential"])


def build_order_reviews() -> DataFrame:
    # review_id is not unique on its own in Olist; one review can cover several orders.
    df = bronze("order_reviews").select(
        clean_text("review_id").alias("review_id"),
        clean_text("order_id").alias("order_id"),
        F.col("review_score").cast("int").alias("review_score"),
        clean_text("review_comment_title").alias("comment_title"),
        clean_text("review_comment_message").alias("comment_message"),
        to_ts("review_creation_date").alias("created_at"),
        to_ts("review_answer_timestamp").alias("answered_at"),
    )
    return dedupe(df, ["review_id", "order_id"])


def build_products() -> DataFrame:
    translation = bronze("category_translation").select(
        clean_text("product_category_name").alias("category_pt"),
        clean_text("product_category_name_english").alias("category"),
    )
    df = bronze("products").select(
        clean_text("product_id").alias("product_id"),
        clean_text("product_category_name").alias("category_pt"),
        F.col("product_name_lenght").cast("int").alias("name_length"),
        F.col("product_description_lenght").cast("int").alias("description_length"),
        F.col("product_photos_qty").cast("int").alias("photos_qty"),
        F.col("product_weight_g").cast("int").alias("weight_g"),
        F.col("product_length_cm").cast("int").alias("length_cm"),
        F.col("product_height_cm").cast("int").alias("height_cm"),
        F.col("product_width_cm").cast("int").alias("width_cm"),
    )
    df = dedupe(df, ["product_id"])
    return (
        df.join(F.broadcast(translation), "category_pt", "left")
        .withColumn("category", F.coalesce("category", "category_pt", F.lit("unknown")))
        .drop("category_pt")
    )


def build_sellers() -> DataFrame:
    df = bronze("sellers").select(
        clean_text("seller_id").alias("seller_id"),
        clean_text("seller_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(clean_text("seller_city")).alias("city"),
        F.upper(clean_text("seller_state")).alias("state"),
    )
    return dedupe(df, ["seller_id"])


BUILDERS = {
    "customers": build_customers,
    "geolocation": build_geolocation,
    "orders": build_orders,
    "order_items": build_order_items,
    "order_payments": build_order_payments,
    "order_reviews": build_order_reviews,
    "products": build_products,
    "sellers": build_sellers,
}


def build_all() -> dict:
    return {name: save(builder(), name) for name, builder in BUILDERS.items()}


# COMMAND ----------

if __name__ == "__main__":
    build_all()
