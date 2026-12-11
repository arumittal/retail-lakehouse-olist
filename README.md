# Retail Lakehouse on Databricks (Olist E-Commerce)

An end-to-end data engineering project that turns raw e-commerce data into analytics-ready tables using a **medallion architecture** (bronze → silver → gold) on **Databricks** with **PySpark** and **Delta Lake**.

> Status: 🚧 In progress — bronze layer under construction.

## Why this project

Retail teams need clean, trustworthy sales data to answer questions like *which products sell best*, *how revenue changes month over month* and *how fast orders are delivered*. This project builds that data foundation the way production teams do: layered, tested and reproducible.

## Architecture

```
Olist CSVs ──► Bronze (raw Delta) ──► Silver (clean, deduplicated) ──► Gold (star schema + metrics)
                                          │
                                    Data quality checks
```

<!-- Replace with a diagram image later: ![Architecture](docs/architecture.png) -->

| Layer | What happens | Tables |
|---|---|---|
| Bronze | Raw CSVs loaded as-is into Delta, with an ingestion timestamp | `bronze_orders`, `bronze_customers`, ... |
| Silver | Types fixed, nulls handled, duplicates removed, data quality checks applied | `silver_orders`, `silver_customers`, ... |
| Gold | Star schema and business metrics | `fact_orders`, `dim_customer`, `dim_product`, `dim_seller` |

## Tech stack

PySpark · Spark SQL · Delta Lake · Databricks (Free Edition) · Python · pytest

## Dataset

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce): about 100k orders from 2016 to 2018 across 9 linked tables (orders, customers, order items, payments, reviews, products, sellers, geolocation, category translation).

The raw files are **not** stored in this repository. To get them:

1. Download the dataset from Kaggle.
2. Unzip the CSVs into the `data/` folder.

## Project structure

```
retail-lakehouse-olist/
├── data/              # raw Olist CSVs (git-ignored)
├── notebooks/         # exploration notebooks
├── src/
│   ├── bronze/        # raw ingestion
│   ├── silver/        # cleaning and deduplication
│   └── gold/          # star schema and metrics
├── tests/             # data quality and unit tests
├── docs/              # architecture diagram
├── requirements.txt
└── README.md
```

## How to run

### On Databricks Free Edition (recommended)

1. In Databricks, go to **Workspace → Create → Git folder** and paste `https://github.com/arumittal/retail-lakehouse-olist.git`.
2. Create a schema and a volume for the raw files (run once in a SQL cell):
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.olist;
   CREATE VOLUME IF NOT EXISTS workspace.olist.raw;
   ```
3. Upload the 9 Olist CSVs to the volume: **Catalog → workspace → olist → raw → Upload to this volume**.
4. Check the settings in `src/config.py` (catalog, schema, raw path).
5. Open `run_pipeline.py` and click **Run all**. It builds bronze, silver and gold in order.

### Locally with PySpark

```bash
pip install -r requirements.txt
```
Set `CATALOG = "spark_catalog"`, `SCHEMA = "olist"`, `RAW_PATH = "data"` and `TABLE_FORMAT = "parquet"` in `src/config.py`, then run `python run_pipeline.py`.

## Results

<!-- Fill these in as you build. Real numbers make the project stand out. -->

| Metric | Value |
|---|---|
| Rows processed | _to be added_ |
| Data quality checks | _to be added_ |
| Pipeline runtime | _to be added_ |

## Roadmap

- [ ] Bronze ingestion for all 9 tables
- [ ] Silver cleaning and data quality checks
- [ ] Gold star schema and business metrics
- [ ] SCD Type 2 for the customer dimension
- [ ] Streaming: replay orders through Kafka with Spark Structured Streaming
- [ ] Performance tuning with before/after benchmarks

## Author

**Aru Mittal**, Data Engineer · [LinkedIn](https://linkedin.com/in/aru-mittal) · arumittal533@gmail.com
