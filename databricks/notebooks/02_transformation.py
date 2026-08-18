# Databricks Notebook: 02 — Data Transformation
# Cleans, deduplicates, converts date columns, and calculates delivery metrics
# Depends on: 01_ingestion.py (must run first so temp views exist in the session)

# COMMAND ----------

from pyspark.sql.functions import col, to_date, datediff

# COMMAND ----------

# --- Clean Orders ---
def clean_dataframe(df, name):
    print('Cleaning ' + name)
    return df.dropDuplicates().na.drop('all')

# COMMAND ----------

orders_df   = clean_dataframe(spark.table('raw_orders'),   'Orders')
payments_df = clean_dataframe(spark.table('raw_payments'), 'Payments')
items_df    = clean_dataframe(spark.table('raw_items'),    'Items')
products_df = clean_dataframe(spark.table('raw_products'), 'Products')
sellers_df  = clean_dataframe(spark.table('raw_sellers'),  'Sellers')
customers_df = clean_dataframe(spark.table('raw_customers'), 'Customers')

# COMMAND ----------

display(orders_df.limit(5))

# COMMAND ----------

# --- Convert date columns in Orders ---
orders_df = orders_df \
    .withColumn('order_purchase_timestamp', to_date(col('order_purchase_timestamp'))) \
    .withColumn('order_delivered_customer_date', to_date(col('order_delivered_customer_date'))) \
    .withColumn('order_estimated_delivery_date', to_date(col('order_estimated_delivery_date')))

# COMMAND ----------

# --- Calculate delivery metrics ---
orders_df = orders_df \
    .withColumn('order_delivery_time',
        datediff(col('order_delivered_customer_date'), col('order_purchase_timestamp'))) \
    .withColumn('order_estimated_delivery_time',
        datediff(col('order_estimated_delivery_date'), col('order_purchase_timestamp'))) \
    .withColumn('delay_time',
        col('order_delivery_time') - col('order_estimated_delivery_time'))

# COMMAND ----------

display(orders_df.limit(5))

# COMMAND ----------

# --- Register cleaned data as temp views for the next notebook ---
orders_df.createOrReplaceTempView('cleaned_orders')
payments_df.createOrReplaceTempView('cleaned_payments')
items_df.createOrReplaceTempView('cleaned_items')
products_df.createOrReplaceTempView('cleaned_products')
sellers_df.createOrReplaceTempView('cleaned_sellers')
customers_df.createOrReplaceTempView('cleaned_customers')

print('Transformation complete — cleaned views registered')
