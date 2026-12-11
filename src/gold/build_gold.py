# Databricks notebook source
"""Gold layer: a star schema and business metrics built from silver.

Star schema
- fact_order_items  one row per item sold (grain: order_id + order_item_id)
- dim_customer      one row per customer_id, with location
- dim_product       one row per product, with English category
- dim_seller        one row per seller, with location
- dim_date          one row per calendar day in the data

Metrics
- monthly_sales     revenue, orders and average order value by month
- category_sales    revenue and items sold by product category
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

# COMMAND ----------


def silver(name: str) -> DataFrame:
    return spark.table(table("silver", name)).drop("_processed_at")


def save(df: DataFrame, name: str) -> int:
    (
        df.write.format(TABLE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table("gold", name))
    )
    count = spark.table(table("gold", name)).count()
    print(f"gold_{name:<24} {count:>10,} rows")
    return count


# COMMAND ----------


def build_dim_customer() -> DataFrame:
    geo = silver("geolocation").select("zip_code_prefix", "lat", "lng")
    return silver("customers").join(geo, "zip_code_prefix", "left")


def build_dim_product() -> DataFrame:
    return silver("products")


def build_dim_seller() -> DataFrame:
    geo = silver("geolocation").select("zip_code_prefix", "lat", "lng")
    return silver("sellers").join(geo, "zip_code_prefix", "left")


def build_dim_date() -> DataFrame:
    bounds = silver("orders").agg(
        F.to_date(F.min("purchased_at")).alias("start"),
        F.to_date(F.max("purchased_at")).alias("end"),
    )
    days = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_order_items() -> DataFrame:
    orders = silver("orders")
    items = silver("order_items")
    return (
        items.join(orders, "order_id", "inner")
        .select(
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "seller_id",
            F.date_format("purchased_at", "yyyyMMdd").cast("int").alias("purchase_date_key"),
            "purchased_at",
            "order_status",
            "price",
            "freight_value",
            (F.col("price") + F.col("freight_value")).alias("total_value"),
            F.datediff("delivered_to_customer_at", "purchased_at").alias("delivery_days"),
            (F.col("delivered_to_customer_at") > F.col("estimated_delivery_at")).alias("is_late"),
        )
    )


def build_monthly_sales(fact: DataFrame) -> DataFrame:
    delivered = fact.filter(F.col("order_status") == "delivered")
    return (
        delivered.groupBy(F.date_format("purchased_at", "yyyy-MM").alias("month"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items_sold"),
            F.sum("price").alias("revenue"),
            F.round(F.sum("price") / F.countDistinct("order_id"), 2).alias("avg_order_value"),
            F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
        )
        .orderBy("month")
    )


def build_category_sales(fact: DataFrame, dim_product: DataFrame) -> DataFrame:
    delivered = fact.filter(F.col("order_status") == "delivered")
    return (
        delivered.join(dim_product.select("product_id", "category"), "product_id", "left")
        .groupBy("category")
        .agg(
            F.count("*").alias("items_sold"),
            F.sum("price").alias("revenue"),
            F.round(F.avg("price"), 2).alias("avg_price"),
        )
        .orderBy(F.desc("revenue"))
    )


def build_all() -> dict:
    counts = {
        "dim_customer": save(build_dim_customer(), "dim_customer"),
        "dim_product": save(build_dim_product(), "dim_product"),
        "dim_seller": save(build_dim_seller(), "dim_seller"),
        "dim_date": save(build_dim_date(), "dim_date"),
        "fact_order_items": save(build_fact_order_items(), "fact_order_items"),
    }
    fact = spark.table(table("gold", "fact_order_items"))
    dim_product = spark.table(table("gold", "dim_product"))
    counts["monthly_sales"] = save(build_monthly_sales(fact), "monthly_sales")
    counts["category_sales"] = save(build_category_sales(fact, dim_product), "category_sales")
    return counts


# COMMAND ----------

if __name__ == "__main__":
    build_all()
