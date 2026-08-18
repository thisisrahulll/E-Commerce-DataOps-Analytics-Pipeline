# Databricks Notebook: 03 — Join & Enrichment
# Joins all 6 tables, enriches with MongoDB category translations, removes duplicate columns
# Depends on: 02_transformation.py (cleaned temp views)

# COMMAND ----------

# --- Load cleaned tables ---
orders_df    = spark.table('cleaned_orders')
customers_df = spark.table('cleaned_customers')
payments_df  = spark.table('cleaned_payments')
items_df     = spark.table('cleaned_items')
products_df  = spark.table('cleaned_products')
sellers_df   = spark.table('cleaned_sellers')

# COMMAND ----------

# --- Join all 6 tables (left joins) ---
joined_df = orders_df \
    .join(customers_df,  orders_df.customer_id == customers_df.customer_id,  'left') \
    .join(payments_df,   orders_df.order_id    == payments_df.order_id,      'left') \
    .join(items_df,      'order_id', 'left') \
    .join(products_df,   items_df.product_id   == products_df.product_id,   'left') \
    .join(sellers_df,    items_df.seller_id    == sellers_df.seller_id,     'left')

# COMMAND ----------

display(joined_df.limit(5))

# COMMAND ----------

# --- Remove duplicate columns produced by joins ---
def remove_duplicate_columns(df):
    seen = set()
    to_drop = [c for c in df.columns if c in seen or seen.add(c)]
    return df.drop(*to_drop)

joined_df = remove_duplicate_columns(joined_df)

# COMMAND ----------

# --- Enrich with MongoDB product category translations ---
%pip install pymongo

# COMMAND ----------

from pymongo import MongoClient
import pandas as pd

# Connect to MongoDB (Files.io) — replace PASSWORD with your Databricks secret
# client = MongoClient(dbutils.secrets.get(scope='mongo', key='conn'))
client     = MongoClient('mongodb://ProjectMongoDB_nameseeing:PASSWORD@nx1y7k.h.filess.io:61004/ProjectMongoDB_nameseeing')
db         = client['ProjectMongoDB_nameseeing']
collection = db['product_categories']

mongo_data = list(collection.find())
mongo_df   = pd.DataFrame(mongo_data).drop('_id', axis=1, inplace=True) or pd.DataFrame(mongo_data).drop(columns=['_id'])

# COMMAND ----------

mongo_spark_df = spark.createDataFrame(mongo_df)
display(mongo_spark_df.limit(5))

# COMMAND ----------

final_df = joined_df.join(mongo_spark_df, 'product_category_name', 'left')

# COMMAND ----------

display(final_df.limit(5))

# COMMAND ----------

# --- Register final table for the upload notebook ---
final_df.createOrReplaceTempView('final_enriched')
print(f'Join complete — final_enriched has {final_df.count()} rows and {len(final_df.columns)} columns')
