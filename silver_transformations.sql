-- Run after the Silver notebook creates silver_source in this Spark session.
-- The target Silver Delta table must already exist.
MERGE INTO retail_catalog.retail_silver.orders_silver AS target
USING silver_source AS source
ON target.order_id = source.order_id
WHEN NOT MATCHED THEN INSERT *;

-- Validate the persisted Silver table.
SELECT COUNT(*) AS total_orders,
       COUNT(order_amount) AS orders_with_amount,
       SUM(CASE WHEN order_amount <= 0 THEN 1 ELSE 0 END) AS invalid_amounts,
       SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END) AS invalid_dates
FROM retail_catalog.retail_silver.orders_silver;
