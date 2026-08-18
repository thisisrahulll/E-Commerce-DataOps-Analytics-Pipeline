# Databricks Notebook: E-Commerce Data Transformation
# Reads raw CSV data from ADLS, joins all tables, and writes cleaned Parquet to silver layer

# COMMAND ----------

# Databricks provides a Spark session automatically
spark

# COMMAND ----------

display(dbutils.fs.ls('abfss://happykacontainer@olisthappystorage.dfs.core.windows.net/'))

# COMMAND ----------

ADLS_BASE = 'abfss://happykacontainer@olisthappystorage.dfs.core.windows.net'

# COMMAND ----------

# Set up paths for all datasets
orders_path        = f'{ADLS_BASE}/raw/olist_orders_dataset.csv'
payments_path      = f'{ADLS_BASE}/raw/olist_order_payments_dataset.csv'
items_path         = f'{ADLS_BASE}/raw/olist_order_items_dataset.csv'
products_path      = f'{ADLS_BASE}/raw/olist_products_dataset.csv'
sellers_path       = f'{ADLS_BASE}/raw/olist_sellers_dataset.csv'
customers_path     = f'{ADLS_BASE}/raw/olist_customers_dataset.csv'

# COMMAND ----------

orders_df   = spark.read.csv(orders_path,   header=True, inferSchema=True)
payments_df = spark.read.csv(payments_path, header=True, inferSchema=True)
items_df    = spark.read.csv(items_path,    header=True, inferSchema=True)
products_df = spark.read.csv(products_path, header=True, inferSchema=True)
sellers_df  = spark.read.csv(sellers_path,  header=True, inferSchema=True)
customers_df = spark.read.csv(customers_path, header=True, inferSchema=True)

# COMMAND ----------

# Install pymongo for MongoDB access
%pip install pymongo

# COMMAND ----------

from pymongo import MongoClient
import pandas as pd

# Connect to MongoDB (host provided by Files.io)
client     = MongoClient('mongodb://ProjectMongoDB_nameseeing:PASSWORD@nx1y7k.h.filess.io:61004/ProjectMongoDB_nameseeing')
db         = client['ProjectMongoDB_nameseeing']
collection = db['product_categories']
mongo_data = list(collection.find())
mongo_df   = pd.DataFrame(mongo_data)
display(mongo_df.head())

# COMMAND ----------

from pyspark.sql.functions import col, to_date, datediff, current_date, when

# COMMAND ----------

def clean_dataframe(df, name):
    print('cleaning ' + name)
    return df.dropDuplicates().na.drop('all')

orders_df = clean_dataframe(orders_df, 'Orders')
display(orders_df)

# COMMAND ----------

# Convert date columns
from pyspark.sql.functions import to_date, col

orders_df = orders_df.withColumn('order_purchase_timestamp', to_date(col('order_purchase_timestamp'))) \
    .withColumn('order_delivered_customer_date', to_date(col('order_delivered_customer_date'))) \
    .withColumn('order_estimated_delivery_date', to_date(col('order_estimated_delivery_date')))

# COMMAND ----------

# Calculate delivery and delay metrics
orders_df = orders_df.withColumn('order_delivery_time',
    datediff(col('order_delivered_customer_date'), col('order_purchase_timestamp')))

orders_df = orders_df.withColumn('order_estimated_delivery_time',
    datediff(col('order_estimated_delivery_date'), col('order_purchase_timestamp')))

orders_df = orders_df.withColumn('delay time',
    col('order_delivery_time') - col('order_estimated_delivery_time'))

display(orders_df.limit(5))

# COMMAND ----------

# Join all tables into a single wide table
orders_customers_df = orders_df.join(
    customers_df,
    orders_df.customer_id == customers_df.customer_id,
    'left'
)

orders_payments_df = orders_customers_df.join(
    payments_df,
    orders_customers_df.order_id == payments_df.order_id,
    'left'
)

orders_items_df = orders_payments_df.join(
    items_df,
    'order_id',
    'left'
)

orders_items_products_df = orders_items_df.join(
    products_df,
    orders_items_df.product_id == products_df.product_id,
    'left'
)

final_df = orders_items_products_df.join(
    sellers_df,
    orders_items_products_df.seller_id == sellers_df.seller_id,
    'left'
)

# COMMAND ----------

# Join with MongoDB product category translations
mongo_data_df = mongo_df.drop('_id', axis=1, inplace=True)
mongo_spark_df = spark.createDataFrame(mongo_df)
display(mongo_spark_df)

final_df = final_df.join(mongo_spark_df, 'product_category_name', 'left')

# COMMAND ----------

display(final_df)

# COMMAND ----------

# Remove duplicate columns produced by joins
def remove_duplicate_columns(df):
    columns = df.columns
    seen_columns = set()
    columns_to_drop = []

    for column in columns:
        if column in seen_columns:
            columns_to_drop.append(column)
        else:
            seen_columns.add(column)

    return df.drop(*columns_to_drop)

final_df = remove_duplicate_columns(final_df)

# COMMAND ----------

# Write cleaned data to ADLS silver layer
final_df.write.mode('overwrite').parquet(f'{ADLS_BASE}/silver')
