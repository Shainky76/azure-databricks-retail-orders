# Databricks notebook source
df_walmart=spark.read.format('csv')\
                     .option('header',True)\
                     .option('inferSchema',True)\
                     .load("abfss://<container>@<storage-account>.dfs.core.windows.net/raw/WalMart.csv")
df_walmart.show(10)

# COMMAND ----------

raw_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/raw/"

read_autoloader=spark.readStream.format('cloudFiles')\
                     .option('cloudFiles.format','csv')\
                     .option('header',True)\
                     .schema(spark.table('walmart_catalog.walmart_bronze.orders_bronze').schema)\
                     .load(raw_path)
new_orders = read_autoloader.filter("_metadata.file_name != 'WalMart.csv'")
checkpoint_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/_checkpoints/orders_bronze/"
writer = new_orders.writeStream.format("delta")\
                   .option("checkpointLocation", checkpoint_path)\
                   .trigger(availableNow=True)\
                   .toTable("walmart_catalog.walmart_bronze.orders_bronze")\
                   .awaitTermination()


# COMMAND ----------

df_walmart.printSchema()

print('total_records',df_walmart.count())

print('Duplicate_orders',df_walmart.count()
      -df_walmart.dropDuplicates(['order_id']).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS walmart_catalog
# MAGIC MANAGED LOCATION 'abfss://<container>@<storage-account>.dfs.core.windows.net/bronze/';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS walmart_catalog.walmart_bronze
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN walmart_catalog;

# COMMAND ----------

# df_walmart.write\
#     .format('delta')\
#     .mode('overwrite')\
#     .saveAsTable('walmart_catalog.walmart_bronze.orders_bronze')


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records FROM walmart_catalog.walmart_bronze.orders_bronze
