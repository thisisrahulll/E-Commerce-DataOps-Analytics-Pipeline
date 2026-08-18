# E-Commerce DataOps & Analytics Pipeline

An end-to-end data engineering pipeline for processing and analyzing e-commerce data using Azure Databricks, ADLS, Google Colab, Files.io MySQL, and MongoDB.

## Project Overview

This project demonstrates a complete data engineering pipeline built through cloud UI interfaces (Azure Portal, Databricks, Google Colab). Raw CSV data is stored in Azure Data Lake Storage (ADLS) and processed through a series of Databricks notebooks into a cleaned Parquet silver layer. A separate Google Colab script uploads data to Files.io MySQL and MongoDB.

**Key Achievement**: Built a data pipeline using cloud-native tools without writing everything locally, demonstrating proficiency with Azure Data Lake Storage, Databricks, and managed database services.

## Architecture

```
                         CSV Raw Data (6 tables)
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Azure Databricks — 4 sequential notebooks                                  │
│                                                                              │
│  01_ingestion.py    Read 6 CSVs from ADLS → register temp views             │
│         │                                                                    │
│         ▼                                                                    │
│  02_transformation.py  Clean, dedupe, convert dates, delivery metrics       │
│         │                                                                    │
│         ▼                                                                    │
│  03_join_enrichment.py  Left-join 6 tables + MongoDB category translations  │
│         │                                                                    │
│         ▼                                                                    │
│  04_upload.py  Write final Parquet to ADLS silver/                          │
└──────────────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
              ADLS silver/ layer (Parquet)

┌──────────────────────────────────────────────────────────────────────────────┐
│  Google Colab — upload_databases.py                                         │
│                                                                              │
│  MySQL Upload    order_payments.csv → Files.io MySQL (batch inserts)        │
│  MongoDB Upload  category_translation.csv → Files.io MongoDB (insert_many)  │
└──────────────────────────────────────────────────────────────────────────────┘
```

## Technology Stack

| Category | Technology | Purpose |
|----------|------------|---------|
| **Data Processing** | Azure Databricks | PySpark notebooks (ingest → transform → join → upload) |
| **Data Lake** | Azure Data Lake Storage (ADLS) | Raw CSVs and cleaned Parquet storage |
| **Database (SQL)** | Files.io MySQL | Order payments storage |
| **Database (NoSQL)** | Files.io MongoDB | Product categories storage |
| **Development** | Google Colab | Database uploads |
| **Language** | Python, PySpark | Data processing |

## Dataset

Six source tables stored in ADLS (`abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/raw/`):

| Table | File | Key Columns |
|-------|------|-------------|
| Orders | `olist_orders_dataset.csv` | order_id, customer_id, order_status, timestamps |
| Payments | `olist_order_payments_dataset.csv` | order_id, payment_type, payment_value |
| Items | `olist_order_items_dataset.csv` | order_id, product_id, seller_id, price |
| Products | `olist_products_dataset.csv` | product_id, product_category_name |
| Sellers | `olist_sellers_dataset.csv` | seller_id, seller_city, seller_state |
| Customers | `olist_customers_dataset.csv` | customer_id, customer_city, customer_state |

## Databricks Notebooks

### 01_ingestion.py — Read Raw Data
- Reads all 6 CSV tables from ADLS using `spark.read.csv()`
- Registers each DataFrame as a temporary view for downstream notebooks

### 02_transformation.py — Clean & Transform
- Deduplicates rows and drops all-null rows
- Converts timestamp strings to date types
- Calculates delivery metrics (actual delivery time, estimated time, delay)

### 03_join_enrichment.py — Join & Enrich
- Left-joins all 6 tables into a single wide table
- Reads product category translations from Files.io MongoDB via pymongo
- Removes duplicate columns produced by joins

### 04_upload.py — Write Silver Layer
- Writes the final enriched DataFrame to ADLS `silver/` as Parquet

## Google Colab Processing

### upload_databases.py — MySQL & MongoDB Uploads

- **MySQL**: Creates `olist_order_payments` table, uploads CSV in batches of 500 records via Files.io
- **MongoDB**: Uploads `product_category_name_translation.csv` via `insert_many()` to Files.io

## Files.io Services

| Service | Host | Port | Database | Table / Collection |
|---------|------|------|----------|-------------------|
| MySQL | wap8nx.h.filess.io | 3307 | ProjectBrazilian | olist_order_payments |
| MongoDB | nx1y7k.h.filess.io | 61004 | ProjectMongoDB | product_categories |

## Project Structure

```
e-commerce-dataops-analytics-pipeline/
│
├── README.md
├── architecture/
│   └── architecture.md
├── databricks/
│   └── notebooks/
│       ├── 01_ingestion.py           # Step 1: Read raw CSVs from ADLS
│       ├── 02_transformation.py      # Step 2: Clean, dedupe, dates, metrics
│       ├── 03_join_enrichment.py     # Step 3: Join 6 tables + MongoDB
│       └── 04_upload.py              # Step 4: Write Parquet to silver
├── googlecolab/
│   └── upload_databases.py           # MySQL + MongoDB uploads (Files.io)
├── screenshots/
│   ├── azure/
│   └── databricks/
└── docs/
    └── troubleshooting.md
```

## Running the Notebooks

1. Upload all 4 Databricks notebooks to your Databricks workspace
2. Run them **in order** (01 → 02 → 03 → 04) — each depends on temp views from the previous
3. In Google Colab, install dependencies and run `upload_databases.py`

## Learning Outcomes

- **Azure Data Lake Storage**: Storing raw CSVs and writing cleaned Parquet to silver layer
- **PySpark Data Processing**: Joining 6 tables, cleaning, and transforming at scale
- **Date Transformations**: Converting timestamps and calculating delivery metrics
- **Left Join Pipelines**: Building a wide table through sequential joins
- **Cross-Service Integration**: Reading MongoDB data into Spark, uploading to Files.io databases
- **Cloud-Native Pipelines**: Building data workflows through Azure Portal and Databricks UI

## Challenges & Solutions

### Challenge 1: Joining Many Tables
**Problem**: Need to combine 6 separate CSV tables into a single analytical dataset.
**Solution**: Used sequential left joins to build the wide table incrementally, then removed duplicate columns.

### Challenge 2: Delivery Metrics
**Problem**: Needed to calculate how long deliveries took and how much they exceeded estimates.
**Solution**: Used `datediff()` to compute delivery time and delay from timestamp columns.

### Challenge 3: Cross-Service Data Enrichment
**Problem**: Product category names were in Portuguese; needed English translations stored in a separate MongoDB database.
**Solution**: Read MongoDB data via pymongo into pandas, converted to Spark DataFrame, and joined on `product_category_name`.

### Challenge 4: Batch Data Insertion
**Problem**: Large CSV files need efficient insertion into Files.io MySQL.
**Solution**: Implemented batch insertion with 500-record batches in Google Colab.

## Future Improvements

- [ ] Upgrade to Delta Lake for ACID transactions and time travel
- [ ] Implement Databricks Workflows for scheduled pipeline runs
- [ ] Add data quality checks with Great Expectations
- [ ] Create dashboard for visualization
- [ ] Implement automated testing
