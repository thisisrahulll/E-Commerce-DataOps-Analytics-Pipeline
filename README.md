# E-Commerce DataOps & Analytics Pipeline

An end-to-end data engineering pipeline for processing and analyzing e-commerce data using Azure Databricks, ADLS, Google Colab, Files.io MySQL, and MongoDB.

## Project Overview

This project demonstrates a complete data engineering pipeline built through cloud UI interfaces (Azure Portal, Databricks, Google Colab). Raw CSV data is stored in Azure Data Lake Storage (ADLS) and processed with PySpark in Databricks into a cleaned Parquet silver layer. A separate Google Colab notebook uploads payment data to Files.io MySQL and product category translations to Files.io MongoDB.

**Key Achievement**: Built a data pipeline using cloud-native tools without writing everything locally, demonstrating proficiency with Azure Data Lake Storage, Databricks, and managed database services.

## Architecture

```
                         CSV Raw Data
                              │
                              ▼
              ┌───────────────────────────────────────┐
              │    Azure Data Lake Storage (ADLS)     │
              │    olisthappystorage / happykacontainer│
              └───────────────────────────────────────┘
                              │
                              ▼
              ┌───────────────────────────────────────┐
              │          Azure Databricks             │
              │  ┌─────────────────────────────────┐  │
              │  │   PySpark Transformation        │  │
              │  │   1. Read 6 raw CSV tables       │  │
              │  │   2. Clean & deduplicate         │  │
              │  │   3. Convert date columns        │  │
              │  │   4. Calculate delivery metrics  │  │
              │  │   5. Join all tables (5 lefts)   │  │
              │  │   6. Enrich with MongoDB lookup  │  │
              │  │   7. Remove duplicate columns    │  │
              │  │   8. Write Parquet to silver/    │  │
              │  └─────────────────────────────────┘  │
              └───────────────────────────────────────┘
                              │
                              ▼
              ┌───────────────────────────────────────┐
              │    ADLS silver/ layer (Parquet)       │
              └───────────────────────────────────────┘

              ┌───────────────────────────────────────┐
              │          Google Colab                 │
              │  ┌──────────────┐  ┌───────────────┐  │
              │  │ MySQL Upload │  │ MongoDB Upload│  │
              │  │ (Files.io)   │  │ (Files.io)    │  │
              │  └──────────────┘  └───────────────┘  │
              └───────────────────────────────────────┘
```

## Technology Stack

| Category | Technology | Purpose |
|----------|------------|---------|
| **Data Processing** | Azure Databricks | PySpark-based data transformation |
| **Data Lake** | Azure Data Lake Storage (ADLS) | Raw CSV and cleaned Parquet storage |
| **Database (SQL)** | Files.io MySQL | Order payments storage |
| **Database (NoSQL)** | Files.io MongoDB | Product categories storage |
| **Development** | Google Colab | Database uploads |
| **Language** | Python, PySpark | Data processing |

## Dataset

The pipeline processes e-commerce data from six source tables stored in ADLS:

| Table | File | Key Columns |
|-------|------|-------------|
| Orders | `olist_orders_dataset.csv` | order_id, customer_id, order_status, timestamps |
| Payments | `olist_order_payments_dataset.csv` | order_id, payment_type, payment_value |
| Items | `olist_order_items_dataset.csv` | order_id, product_id, seller_id, price |
| Products | `olist_products_dataset.csv` | product_id, product_category_name |
| Sellers | `olist_sellers_dataset.csv` | seller_id, seller_city, seller_state |
| Customers | `olist_customers_dataset.csv` | customer_id, customer_city, customer_state |

**Source**: E-Commerce Dataset (uploaded to ADLS `abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/raw/`)

## Databricks Processing

### Notebook: Data Transformation

The Databricks notebook reads raw CSVs from ADLS, joins all six tables, and writes a single cleaned Parquet file to the silver layer:

#### 1. Data Ingestion
- Read all six CSV tables from ADLS using `spark.read.csv()`

#### 2. Cleaning & Deduplication
```python
def clean_dataframe(df, name):
    print('cleaning ' + name)
    return df.dropDuplicates().na.drop('all')

orders_df = clean_dataframe(orders_df, 'Orders')
```

#### 3. Date Conversion
```python
from pyspark.sql.functions import to_date, col

orders_df = orders_df.withColumn('order_purchase_timestamp', to_date(col('order_purchase_timestamp'))) \
    .withColumn('order_delivered_customer_date', to_date(col('order_delivered_customer_date'))) \
    .withColumn('order_estimated_delivery_date', to_date(col('order_estimated_delivery_date')))
```

#### 4. Delivery Metrics
```python
from pyspark.sql.functions import datediff

orders_df = orders_df.withColumn('order_delivery_time',
    datediff(col('order_delivered_customer_date'), col('order_purchase_timestamp')))

orders_df = orders_df.withColumn('order_estimated_delivery_time',
    datediff(col('order_estimated_delivery_date'), col('order_purchase_timestamp')))

orders_df = orders_df.withColumn('delay time',
    col('order_delivery_time') - col('order_estimated_delivery_time'))
```

#### 5. Join Operations (5 left joins)
```python
final_df = orders_df \
    .join(customers_df,  orders_df.customer_id == customers_df.customer_id,  'left') \
    .join(payments_df,   orders_df.order_id    == payments_df.order_id,      'left') \
    .join(items_df,      'order_id', 'left') \
    .join(products_df,   items_df.product_id   == products_df.product_id,   'left') \
    .join(sellers_df,    items_df.seller_id    == sellers_df.seller_id,     'left')
```

#### 6. MongoDB Enrichment
```python
# Product category translations from MongoDB (Files.io)
mongo_spark_df = spark.createDataFrame(mongo_df)
final_df = final_df.join(mongo_spark_df, 'product_category_name', 'left')
```

#### 7. Duplicate Column Cleanup
```python
def remove_duplicate_columns(df):
    seen = set()
    to_drop = [c for c in df.columns if c in seen or seen.add(c)]
    return df.drop(*to_drop)

final_df = remove_duplicate_columns(final_df)
```

#### 8. Write to Silver Layer
```python
final_df.write.mode('overwrite').parquet(
    'abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/silver'
)
```

## Google Colab Processing

### MySQL Upload (Files.io)

The Google Colab notebook connects to Files.io MySQL and uploads order payments data in batches of 500 records to the `olist_order_payments` table.

### MongoDB Upload (Files.io)

The Google Colab notebook connects to Files.io MongoDB and uploads product category translation data using `insert_many()` to the `product_categories` collection.

## Files.io Services

| Service | Host | Port | Database | Table / Collection |
|---------|------|------|----------|-------------------|
| MySQL | wap8nx.h.filess.io | 3307 | ProjectBrazilian | olist_order_payments |
| MongoDB | nx1y7k.h.filess.io | 61004 | ProjectMongoDB | product_categories |

## Project Structure

```
e-commerce-dataops-analytics-pipeline/
│
├── README.md                           # This file
├── mycodes/
│   ├── Databricks Transormation.ipynb  # Original Databricks notebook
│   └── googlecolabcodes.py             # Original Google Colab code
├── databricks/
│   └── notebooks/
│       └── 01_ingestion.py             # Cleaned Databricks notebook
├── architecture/
│   └── architecture.md                 # System architecture
├── screenshots/                        # Cloud UI screenshots
│   ├── azure/
│   └── databricks/
└── docs/                               # Documentation
    └── troubleshooting.md
```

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
