# Databricks notebook source
"""Run the whole pipeline in order: bronze -> silver -> gold."""

# COMMAND ----------

import os
import sys
import time

try:
    _root = os.path.dirname(os.path.abspath(__file__))
except NameError:  # running as a Databricks notebook
    _root = os.getcwd()
if _root not in sys.path:
    sys.path.insert(0, _root)

from src.bronze import ingest_bronze
from src.silver import build_silver
from src.gold import build_gold

# COMMAND ----------

if __name__ == "__main__":
    start = time.time()
    print("== Bronze ==")
    ingest_bronze.ingest_all()
    print("== Silver ==")
    build_silver.build_all()
    print("== Gold ==")
    build_gold.build_all()
    print(f"Pipeline finished in {time.time() - start:.1f} seconds")
