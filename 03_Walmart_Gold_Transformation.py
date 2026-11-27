# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS walmart_catalog.walmart_gold

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

df_gold=spark.table('walmart_catalog.walmart_silver.orders_silver')

df_gold.printSchema()

# COMMAND ----------

# MAGIC %md 
# MAGIC
# MAGIC # df_delivered = df_gold.filter(col("order_status")=='Delivered')
# MAGIC #                                 #.agg(sum(col('quantity')))
# MAGIC                             
# MAGIC # delivered_orders=df_delivered.agg(count('*').alias('delivered_orders'),round(sum(col('order_amount')),2).alias('delivered_revenue'),round(avg(col('order_amount')),2).alias('avg_revenue'))
# MAGIC
# MAGIC delivered_orders.show()

# COMMAND ----------

from pyspark.sql.functions import *

df_min=df_gold.agg(min(col('order_amount')).alias('minimum_kpi'),max(col('order_amount')).alias('maximum_kpi'),round(sum(col('order_amount')),2).alias('total_kpi'))
                   
df_min.show()

# COMMAND ----------

df_delivered = df_gold.filter(col("order_status") == "Delivered")

df_kpis = df_delivered.agg(
    min("order_amount").alias("min_delivered_order_amount"),
    max("order_amount").alias("max_delivered_order_amount"),
    round(sum("order_amount"), 2).alias("total_delivered_order_amount")
)

df_kpis.show()

# COMMAND ----------

df_kpis.write.format('delta')\
             .mode('overwrite')\
             .saveAsTable("walmart_catalog.walmart_gold.orders_gold")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from walmart_catalog.walmart_gold.orders_gold

# COMMAND ----------
