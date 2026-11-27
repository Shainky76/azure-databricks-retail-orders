# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS walmart_catalog.walmart_silver

# COMMAND ----------


df_bronze=spark.table('walmart_catalog.walmart_bronze.orders_bronze')#for silver layer source will be bronze delta table not original csv

df_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Every order total value calculation

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC **order_amount=quantity * price_per_unit**

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

df_silver=df_bronze.withColumn(
    'order_amount',
    round(col('quantity')* col('price_per_unit'),2)
)

df_silver_cal=df_silver.select("order_date",'order_id','price_per_unit','quantity','order_amount','product_category','product_id',)

df_silver_cal.show(10)


# COMMAND ----------

df_silver_cal = (
    df_silver
    .withColumn("order_date", to_date(col("order_date")))
    .filter(col("order_id").isNotNull())
    .filter(col("quantity") > 0)
    .filter(col("price_per_unit") > 0)
)

df_silver_cal.printSchema()
print("Valid Records:", df_silver_cal.count())

# COMMAND ----------

# DBTITLE 1,Check duplicates
# Check duplicates
print("Before:", df_silver_cal.count())

df_silver_cal = df_silver_cal.dropDuplicates(["order_id"])

print("After:", df_silver_cal.count())

# COMMAND ----------

product_keys = ["product_id", "product_name", "product_category"]

product_lookup = (
    spark.table("walmart_catalog.walmart_bronze.orders_bronze")
    .select(*product_keys)
    .distinct()
)

df_silver_joined = df_silver_cal.join(product_lookup, product_keys, "left")

print(df_silver_joined.count())

# COMMAND ----------

df_silver_joined.createOrReplaceTempView("silver_source")

# COMMAND ----------

# df_silver_joined.write\
#     .format('delta')\
#     .mode('overwrite')\
#     .saveAsTable('walmart_catalog.walmart_silver.orders_silver')


# COMMAND ----------

# MAGIC %sql
# MAGIC Merge into walmart_catalog.walmart_silver.orders_silver AS target
# MAGIC USING silver_source AS source
# MAGIC ON target.order_id=source.order_id
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     COUNT(order_amount) AS orders_with_amount,
# MAGIC     SUM(CASE WHEN order_amount <= 0 THEN 1 ELSE 0 END) AS invalid_amounts,
# MAGIC     SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END) AS invalid_dates
# MAGIC FROM walmart_catalog.walmart_silver.orders_silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_status,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     ROUND(SUM(order_amount), 2) AS total_order_value
# MAGIC FROM walmart_catalog.walmart_silver.orders_silver
# MAGIC GROUP BY order_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH n1 as(
# MAGIC     SELECT DISTINCT product_id,product_category,product_name FROM walmart_catalog.walmart_bronze.orders_bronze
# MAGIC )
# MAGIC SELECT product_id,count(*)
# MAGIC from n1
# MAGIC group by product_id
# MAGIC having count(*) > 1
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT product_id, product_name, product_category
# MAGIC FROM walmart_catalog.walmart_bronze.orders_bronze
# MAGIC WHERE product_id = 'P445';

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH product_lookup AS (
# MAGIC     SELECT DISTINCT product_id, product_name, product_category
# MAGIC     FROM walmart_catalog.walmart_bronze.orders_bronze
# MAGIC )
# MAGIC SELECT COUNT(*) AS total_orders,
# MAGIC     COUNT(p.product_id) AS matched_orders,
# MAGIC     COUNT(*) - COUNT(p.product_id) AS unmatched_orders
# MAGIC FROM walmart_catalog.walmart_silver.orders_silver AS o
# MAGIC LEFT JOIN product_lookup AS p
# MAGIC     ON  o.product_id = p.product_id
# MAGIC     AND o.product_name = p.product_name
# MAGIC     AND o.product_category = p.product_category;
