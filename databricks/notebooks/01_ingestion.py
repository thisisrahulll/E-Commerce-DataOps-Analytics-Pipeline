# Databricks Notebook: 01 — Data Ingestion
# Reads raw CSV files from ADLS and registers them as temporary views

# COMMAND ----------

ADLS_BASE = 'abfss://happykacontainer@olisthappystorage.dfs.core.windows.net'

# COMMAND ----------

orders_path     = f'{ADLS_BASE}/raw/olist_orders_dataset.csv'
payments_path   = f'{ADLS_BASE}/raw/olist_order_payments_dataset.csv'
items_path      = f'{ADLS_BASE}/raw/olist_order_items_dataset.csv'
products_path   = f'{ADLS_BASE}/raw/olist_products_dataset.csv'
sellers_path    = f'{ADLS_BASE}/raw/olist_sellers_dataset.csv'
customers_path  = f'{ADLS_BASE}/raw/olist_customers_dataset.csv'

# COMMAND ----------

orders_df   = spark.read.csv(orders_path,   header=True, inferSchema=True)
payments_df = spark.read.csv(payments_path, header=True, inferSchema=True)
items_df    = spark.read.csv(items_path,    header=True, inferSchema=True)
products_df = spark.read.csv(products_path, header=True, inferSchema=True)
sellers_df  = spark.read.csv(sellers_path,  header=True, inferSchema=True)
customers_df = spark.read.csv(customers_path, header=True, inferSchema=True)

# COMMAND ----------

orders_df.createOrReplaceTempView('raw_orders')
payments_df.createOrReplaceTempView('raw_payments')
items_df.createOrReplaceTempView('raw_items')
products_df.createOrReplaceTempView('raw_products')
sellers_df.createOrReplaceTempView('raw_sellers')
customers_df.createOrReplaceTempView('raw_customers')

# COMMAND ----------

print('Ingested tables:')
for view in ['raw_orders', 'raw_payments', 'raw_items', 'raw_products', 'raw_sellers', 'raw_customers']:
    count = spark.sql(f'SELECT COUNT(*) AS cnt FROM {view}').collect()[0]['cnt']
    print(f'  {view}: {count} rows')

# COMMAND ----------

display(orders_df.limit(5))
display(customers_df.limit(5))
