"""
Google Colab: Upload to Files.io MySQL and MongoDB

Run this in Google Colab. Upload the relevant CSVs from your local machine
when prompted, or place them in your Colab working directory.

Prerequisites (install in Colab):
    !pip install mysql-connector-python pymongo pandas
"""

import os
import pandas as pd
import mysql.connector
from pymongo import MongoClient

# =============================================================================
# MySQL Upload — olist_order_payments
# =============================================================================

hostname  = 'wap8nx.h.filess.io'
port      = 3307
database  = 'ProjectBrazilian_thatpassdo'
username  = 'ProjectBrazilian_thatpassdo'
password  = os.environ.get('MYSQL_PASSWORD', 'YOUR_PASSWORD')

connection = mysql.connector.connect(
    host=hostname,
    port=port,
    database=database,
    user=username,
    password=password,
)
cursor = connection.cursor()

# Create table
cursor.execute('''
    CREATE TABLE IF NOT EXISTS olist_order_payments (
        order_id VARCHAR(50),
        payment_sequential INT,
        payment_type VARCHAR(20),
        payment_installments INT,
        payment_value FLOAT
    )
''')
connection.commit()

# Load CSV — adjust path to where your file is in Colab
payments_csv = 'olist_order_payments_dataset.csv'
df_payments  = pd.read_csv(payments_csv)

insert_query = '''
    INSERT INTO olist_order_payments
        (order_id, payment_sequential, payment_type, payment_installments, payment_value)
    VALUES
        (%s, %s, %s, %s, %s)
'''

BATCH_SIZE = 500
records = df_payments.values.tolist()

for i in range(0, len(records), BATCH_SIZE):
    batch = records[i:i + BATCH_SIZE]
    cursor.executemany(insert_query, batch)
    connection.commit()
    print(f'Inserted batch {i // BATCH_SIZE + 1}: rows {i}–{i + len(batch)}')

cursor.close()
connection.close()
print('MySQL upload complete')

# =============================================================================
# MongoDB Upload — product_categories
# =============================================================================

mongo_host = 'nx1y7k.h.filess.io'
mongo_port = 61004
mongo_user = 'ProjectMongoDB_nameseeing'
mongo_pass = os.environ.get('MONGO_PASSWORD', 'YOUR_PASSWORD')

client     = MongoClient(f'mongodb://{mongo_user}:{mongo_pass}@{mongo_host}:{mongo_port}/ProjectMongoDB_nameseeing')
db         = client['ProjectMongoDB_nameseeing']
collection = db['product_categories']

# Load CSV — adjust path to where your file is in Colab
categories_csv = 'product_category_name_translation.csv'
df_categories  = pd.read_csv(categories_csv)

data_to_insert = df_categories.to_dict('records')
collection.insert_many(data_to_insert)

print(f'MongoDB upload complete — inserted {len(data_to_insert)} documents')
client.close()
