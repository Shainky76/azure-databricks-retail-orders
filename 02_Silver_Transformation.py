# Databricks notebook source
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, round, to_date

# This path must be a persistent ADLS location, not a temporary folder.
dbutils.widgets.text("silver_checkpoint", "")
checkpoint_path = dbutils.widgets.get("silver_checkpoint")

if checkpoint_path == "":
    raise ValueError("Enter the Silver checkpoint path in the job parameter.")

spark.sql("""
ALTER TABLE retail_catalog.retail_bronze.orders_bronze
SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------

# Spark calls this function once for each batch of new Bronze changes.
def merge_silver(batch_df, batch_id):
    order_window = Window.partitionBy("order_id").orderBy(col("_commit_version").desc())

    silver_batch = (
        batch_df
        .filter(col("order_id").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("price_per_unit") > 0)
        .withColumn("order_date", to_date(col("order_date")))
        .filter(col("order_date").isNotNull())
        .withColumn("order_amount", round(col("quantity") * col("price_per_unit"), 2))
        .withColumn("row_number", row_number().over(order_window))
        .filter(col("row_number") == 1)
        .drop("row_number", "_change_type", "_commit_timestamp", "_commit_version")
    )

    silver_batch.createOrReplaceTempView("silver_source")

    spark.sql("""
    MERGE INTO retail_catalog.retail_silver.orders_silver AS target
    USING silver_source AS source
    ON target.order_id = source.order_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)

# Read only new inserts and updated rows from Bronze.
bronze_changes = (
    spark.readStream
    .option("readChangeFeed", "true")
    .table("retail_catalog.retail_bronze.orders_bronze")
    .filter(col("_change_type").isin("insert", "update_postimage"))
)

silver_query = (
    bronze_changes.writeStream
    .foreachBatch(merge_silver)
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)

silver_query.awaitTermination()
