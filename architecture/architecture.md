# System Architecture

## Overview

This document describes the architecture of the E-Commerce DataOps & Analytics Pipeline, a data engineering solution built through cloud UI interfaces using Azure Data Lake Storage (ADLS), Databricks, and managed database services.

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                  Azure Data Lake Storage (ADLS)                            │
│                  olisthappystorage / happykacontainer                       │
│                                                                             │
│  raw/                                                                      │
│  ├── olist_orders_dataset.csv                                               │
│  ├── olist_order_payments_dataset.csv                                       │
│  ├── olist_order_items_dataset.csv                                          │
│  ├── olist_products_dataset.csv                                             │
│  ├── olist_sellers_dataset.csv                                              │
│  └── olist_customers_dataset.csv                                            │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      │ spark.read.csv()
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                        Azure Databricks Workspace                           │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    Databricks Cluster                               │   │
│  │                                                                     │   │
│  │  ┌─────────────────────────────────────────────────────────────┐   │   │
│  │  │              Data Transformation Notebook                  │   │   │
│  │  │                                                             │   │   │
│  │  │  1. Read 6 raw CSV tables from ADLS                        │   │   │
│  │  │  2. Clean & deduplicate orders                              │   │   │
│  │  │  3. Convert date columns                                    │   │   │
│  │  │  4. Calculate delivery time & delay metrics                 │   │   │
│  │  │  5. Left-join all 6 tables                                  │   │   │
│  │  │  6. Enrich with MongoDB product category translations       │   │   │
│  │  │  7. Remove duplicate columns from joins                     │   │   │
│  │  │  8. Write cleaned Parquet to silver/                        │   │   │
│  │  └─────────────────────────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      │ .write.mode("overwrite").parquet()
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    ADLS silver/ layer (Parquet)                             │
│                  abfss://happykacontainer@olisthappystorage                 │
│                         .dfs.core.windows.net/silver                        │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                        Google Colab                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    Database Upload Scripts                          │   │
│  │                                                                     │   │
│  │  ┌─────────────────────────────────────────────────────────────┐   │   │
│  │  │              MySQL Upload (Files.io)                        │   │   │
│  │  │                                                             │   │   │
│  │  │  1. Connect to Files.io MySQL                               │   │   │
│  │  │  2. Create olist_order_payments table                       │   │   │
│  │  │  3. Upload order_payments CSV in batches                    │   │   │
│  │  └─────────────────────────────────────────────────────────────┘   │   │
│  │                                                                     │   │
│  │  ┌─────────────────────────────────────────────────────────────┐   │   │
│  │  │              MongoDB Upload (Files.io)                      │   │   │
│  │  │                                                             │   │   │
│  │  │  1. Connect to Files.io MongoDB                             │   │   │
│  │  │  2. Upload product_category_name_translation.csv            │   │   │
│  │  │  3. Insert into product_categories collection               │   │   │
│  │  └─────────────────────────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                          ┌───────────┴───────────┐
                          │                       │
                          ▼                       ▼
┌─────────────────────────────┐     ┌─────────────────────────────┐
│      Files.io MySQL         │     │      Files.io MongoDB       │
│   (Structured Data)         │     │    (Unstructured Data)      │
│                             │     │                             │
│  Host: wap8nx.h.filess.io  │     │  Host: nx1y7k.h.filess.io  │
│  Port: 3307                │     │  Port: 61004               │
│  Database: ProjectBrazilian │     │  Database: ProjectMongoDB   │
│  Table: olist_order_payments│     │  Collection: product_       │
│                             │     │           categories        │
│  • order_id                │     │                             │
│  • payment_sequential      │     │  • product_category_name    │
│  • payment_type            │     │  • product_category_name_   │
│  • payment_installments    │     │           english           │
│  • payment_value           │     │                             │
└─────────────────────────────┘     └─────────────────────────────┘
```

## Data Flow

### Phase 1: Data Processing (Databricks + ADLS)

1. **Data Ingestion**
   - Source: ADLS (`abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/raw/`)
   - Files: 6 CSV tables (orders, payments, items, products, sellers, customers)
   - Method: `spark.read.csv()` with header and inferSchema

2. **Data Cleaning**
   - Deduplicate rows and drop all-null rows
   - Convert timestamp strings to date types
   - Calculate delivery metrics (actual delivery time, estimated time, delay)

3. **Join Operations**
   - Left-join all 6 tables into a single wide table:
     orders → customers → payments → items → products → sellers
   - Enrich with MongoDB product category translations (read via pymongo from Files.io)

4. **Data Export**
   - Remove duplicate columns produced by joins
   - Write single cleaned Parquet to ADLS silver layer

### Phase 2: Database Uploads (Google Colab)

1. **MySQL Upload (Files.io)**
   - Source: `olist_order_payments_dataset.csv`
   - Connection: Files.io MySQL service
   - Method: Batch insertion (500 records per batch)
   - Table: `olist_order_payments`

2. **MongoDB Upload (Files.io)**
   - Source: `product_category_name_translation.csv`
   - Connection: Files.io MongoDB service
   - Method: `insert_many()` for bulk insertion
   - Collection: `product_categories`

## Technology Components

### Azure Databricks
- **Workspace**: Cloud-based Spark environment
- **Cluster**: Managed Spark cluster
- **Notebooks**: PySpark code execution

### Azure Data Lake Storage (ADLS)
- **Storage Account**: olisthappystorage
- **Container**: happykacontainer
- **raw/**: Source CSV files (6 tables)
- **silver/**: Cleaned Parquet output

### Google Colab
- **Environment**: Cloud-based Python environment
- **Libraries**: mysql-connector-python, pymongo, pandas
- **Purpose**: Database uploads to Files.io services

### Files.io Services
- **MySQL**: Structured data storage for order payments
- **MongoDB**: Document store for product categories

### Data Formats
- **CSV**: Input format for raw data in ADLS
- **Parquet**: Output format for cleaned data in silver layer

## Data Schema

### Orders Table (ADLS raw/)
```
order_id: string
customer_id: string
order_status: string
order_purchase_timestamp: string → date
order_approved_at: string
order_delivered_carrier_date: string → date
order_delivered_customer_date: string → date
order_estimated_delivery_date: string → date
order_delivery_time: int (calculated, days)
order_estimated_delivery_time: int (calculated, days)
delay_time: int (calculated, days)
```

### Customers Table (ADLS raw/)
```
customer_id: string
customer_unique_id: string
customer_zip_code_prefix: string
customer_city: string
customer_state: string
```

### Payments Table (ADLS raw/ + Files.io MySQL)
```
order_id: string
payment_sequential: int
payment_type: string
payment_installments: int
payment_value: float
```

### Items Table (ADLS raw/)
```
order_id: string
order_item_id: int
product_id: string
seller_id: string
shipping_limit_date: string
price: float
freight_value: float
```

### Products Table (ADLS raw/)
```
product_id: string
product_category_name: string
product_name_lenght: int
product_description_lenght: int
product_photos_qty: int
product_weight_g: int
product_length_cm: int
product_height_cm: int
product_width_cm: int
```

### Sellers Table (ADLS raw/)
```
seller_id: string
seller_zip_code_prefix: string
seller_city: string
seller_state: string
```

### Product Categories Collection (Files.io MongoDB)
```
{
  "product_category_name": "string",
  "product_category_name_english": "string"
}
```

## Key Operations

### PySpark Operations
```python
# Cleaning
df.dropDuplicates().na.drop('all')

# Date conversion
orders_df = orders_df.withColumn('order_purchase_timestamp', to_date(col('order_purchase_timestamp')))

# Delivery metrics
orders_df = orders_df.withColumn('order_delivery_time',
    datediff(col('order_delivered_customer_date'), col('order_purchase_timestamp')))

# 5-way left join
final_df = orders_df \
    .join(customers_df,  orders_df.customer_id == customers_df.customer_id,  'left') \
    .join(payments_df,   orders_df.order_id    == payments_df.order_id,      'left') \
    .join(items_df,      'order_id', 'left') \
    .join(products_df,   items_df.product_id   == products_df.product_id,   'left') \
    .join(sellers_df,    items_df.seller_id    == sellers_df.seller_id,     'left')

# Remove duplicate columns from joins
def remove_duplicate_columns(df):
    seen = set()
    to_drop = [c for c in df.columns if c in seen or seen.add(c)]
    return df.drop(*to_drop)
```

### ADLS Write
```python
final_df.write.mode('overwrite').parquet(
    'abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/silver'
)
```

### MongoDB Operations
```python
# Read from Files.io MongoDB into Spark
mongo_spark_df = spark.createDataFrame(mongo_df)
final_df = final_df.join(mongo_spark_df, 'product_category_name', 'left')
```

### MySQL Operations (Google Colab)
```python
# Batch insertion
cursor.executemany(insert_query, batch_records)
connection.commit()
```

## Performance Considerations

### Databricks + ADLS
- **Lazy Evaluation**: Spark transformations are lazy
- **Parquet Format**: Columnar storage for efficient reads in silver layer
- **Delta Format**: Can be upgraded to Delta Lake for ACID transactions

### Google Colab
- **Batch Processing**: 500 records per batch for MySQL
- **Connection Management**: Proper connection closing

### Files.io Services
- **Connection Pooling**: Managed by Files.io
- **Indexing**: Automatic indexing on primary keys

## Security

### Credentials
- **Databricks + ADLS**: Managed by Azure AD / Service Principals
- **Files.io**: Connection strings stored as Databricks secrets or environment variables (never hardcoded)

### Data Protection
- **Encryption**: TLS for data in transit, Azure encryption at rest
- **Access Control**: ADLS ACLs and Databricks workspace permissions

## Scalability

### Databricks + ADLS
- **Auto-scaling**: Databricks clusters scale automatically
- **ADLS**: Virtually unlimited storage capacity
- **File Format**: Parquet supports efficient partition pruning

### Files.io Services
- **Managed Scaling**: Files.io handles database scaling
