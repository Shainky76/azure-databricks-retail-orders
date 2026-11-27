# Databricks notebook source
df_orders=spark.read.format('csv')\
                     .option('header',True)\
                     .option('inferSchema',True)\
                     .load("abfss://<container>@<storage-account>.dfs.core.windows.net/raw/orders_initial.csv")
df_orders.show(10)

# COMMAND ----------

raw_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/raw/"

read_autoloader=spark.readStream.format('cloudFiles')\
                     .option('cloudFiles.format','csv')\
                     .option('header',True)\
                     .schema(spark.table('retail_catalog.retail_bronze.orders_bronze').schema)\
                     .load(raw_path)
new_orders = read_autoloader.filter("_metadata.file_name != 'orders_initial.csv'")
checkpoint_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/_checkpoints/orders_bronze/"
writer = new_orders.writeStream.format("delta")\
                   .option("checkpointLocation", checkpoint_path)\
                   .trigger(availableNow=True)\
                   .toTable("retail_catalog.retail_bronze.orders_bronze")\
                   .awaitTermination()


# COMMAND ----------

df_orders.printSchema()

print('total_records',df_orders.count())

print('Duplicate_orders',df_orders.count()
      -df_orders.dropDuplicates(['order_id']).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS retail_catalog
# MAGIC MANAGED LOCATION 'abfss://<container>@<storage-account>.dfs.core.windows.net/bronze/';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_catalog.retail_bronze
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN retail_catalog;

# COMMAND ----------

# df_orders.write\
#     .format('delta')\
#     .mode('overwrite')\
#     .saveAsTable('retail_catalog.retail_bronze.orders_bronze')


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records FROM retail_catalog.retail_bronze.orders_bronze
