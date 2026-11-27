# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("silver_checkpoint", "")
dbutils.widgets.dropdown("fail_after_merge", "false", ["false", "true"])

checkpoint = dbutils.widgets.get("silver_checkpoint").strip().rstrip("/")
if not checkpoint:
    raise ValueError("Set silver_checkpoint to a dedicated persistent storage path.")

bronze_table = "retail_catalog.retail_bronze.orders_bronze"
silver_table = "retail_catalog.retail_silver.orders_silver"
fail_after_merge = dbutils.widgets.get("fail_after_merge") == "true"

spark.sql(f"ALTER TABLE {bronze_table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql("CREATE SCHEMA IF NOT EXISTS retail_catalog.retail_silver")

# Derive the schema from Bronze without copying rows or replacing an existing Silver table.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_table}
    USING DELTA AS
    SELECT *, ROUND(quantity * price_per_unit, 2) AS order_amount
    FROM {bronze_table}
    WHERE FALSE
""")

# COMMAND ----------

def upsert_orders(batch, batch_id):
    valid = (
        batch.filter(F.col("order_id").isNotNull())
        .filter(F.col("quantity") > 0)
        .filter(F.col("price_per_unit") > 0)
        .withColumn("order_date", F.to_date("order_date"))
        .filter(F.col("order_date").isNotNull())
        .withColumn("order_amount", F.round(F.col("quantity") * F.col("price_per_unit"), 2))
        .drop("_change_type", "_commit_timestamp")
        .distinct()
    )
    by_order = Window.partitionBy("order_id").orderBy(F.col("_commit_version").desc())
    latest = (
        valid.withColumn("_version_rank", F.dense_rank().over(by_order))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_commit_version")
    )

    # A commit version establishes arrival order. Conflicting rows in the same
    # version need an upstream sequence before a safe winner can be chosen.
    if latest.groupBy("order_id").count().filter("count > 1").take(1):
        raise ValueError(f"Conflicting order rows at the latest version in batch {batch_id}.")

    target = DeltaTable.forName(batch.sparkSession, silver_table)
    comparison = " OR ".join(
        f"NOT (target.`{column}` <=> source.`{column}`)"
        for column in latest.columns
        if column != "order_id"
    )
    (
        target.alias("target")
        .merge(latest.alias("source"), "target.order_id = source.order_id")
        .whenMatchedUpdateAll(condition=comparison)
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Test-only fault after the Delta commit and before the stream can checkpoint.
    if fail_after_merge:
        raise RuntimeError(f"Recovery drill: failed after committing batch {batch_id}.")


changes = (
    spark.readStream.option("readChangeFeed", "true")
    .table(bronze_table)
    .filter(F.col("_change_type").isin("insert", "update_postimage"))
)

query = (
    changes.writeStream.foreachBatch(upsert_orders)
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
