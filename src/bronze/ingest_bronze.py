# Databricks notebook source
"""Bronze layer: load the raw Olist CSVs into tables exactly as they arrive.

Rules for bronze:
- Keep every column as a string. No cleaning, no type casting.
- Add audit columns: when the row was ingested and which file it came from.
- Overwrite on each run, so the job can be re-run safely (idempotent).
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

from src.config import CATALOG, SCHEMA, RAW_PATH, TABLE_FORMAT, SOURCE_FILES, table

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------


def read_raw_csv(file_name: str) -> DataFrame:
    """Read one Olist CSV with every column as a string."""
    path = f"{RAW_PATH}/{file_name}"
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)  # bronze keeps raw strings
        .option("multiLine", True)  # review comments contain line breaks
        .option("quote", '"')
        .option("escape", '"')
        .csv(path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(file_name))
    )


def ingest_all() -> dict:
    """Load every source file into its bronze table and return row counts."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    counts = {}
    for name, file_name in SOURCE_FILES.items():
        df = read_raw_csv(file_name)
        (
            df.write.format(TABLE_FORMAT)
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table("bronze", name))
        )
        counts[name] = spark.table(table("bronze", name)).count()
        print(f"bronze_{name:<22} {counts[name]:>10,} rows")
    return counts


# COMMAND ----------

if __name__ == "__main__":
    ingest_all()
