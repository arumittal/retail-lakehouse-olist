"""Shared settings for the retail lakehouse pipeline.

Change the values in this file to match your environment. Every layer
(bronze, silver, gold) reads its paths and table names from here.
"""

# --- Where the tables are stored -------------------------------------------
# Databricks Free Edition: catalog "workspace", schema of your choice.
# Local PySpark run: set CATALOG = "spark_catalog" and SCHEMA = "default".
CATALOG = "workspace"
SCHEMA = "olist"

# --- Where the raw Olist CSVs live -----------------------------------------
# Databricks: upload the 9 CSVs to a Unity Catalog volume, for example
#   /Volumes/workspace/olist/raw
# Local run: point this at your data/ folder, for example "data".
RAW_PATH = "/Volumes/workspace/olist/raw"

# --- Table format -----------------------------------------------------------
# "delta" on Databricks. Use "parquet" only for a quick local test without Delta.
TABLE_FORMAT = "delta"

# --- Source files: bronze table name -> CSV file name -----------------------
SOURCE_FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def table(layer: str, name: str) -> str:
    """Full table name, e.g. table("bronze", "orders") -> workspace.olist.bronze_orders."""
    return f"{CATALOG}.{SCHEMA}.{layer}_{name}"
