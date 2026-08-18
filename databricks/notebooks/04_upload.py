# Databricks Notebook: 04 — Upload to Silver Layer
# Writes the final enriched dataset to ADLS as Parquet
# Depends on: 03_join_enrichment.py (final_enriched temp view)

# COMMAND ----------

ADLS_BASE = 'abfss://happykacontainer@olisthappystorage.dfs.core.windows.net'

# COMMAND ----------

final_df = spark.table('final_enriched')

# COMMAND ----------

final_df.write.mode('overwrite').parquet(f'{ADLS_BASE}/silver')

# COMMAND ----------

print(f'Written {final_df.count()} rows to {ADLS_BASE}/silver')

# COMMAND ----------

# Verify the output
display(dbutils.fs.ls(f'{ADLS_BASE}/silver'))
