-- Reference MERGE for a prepared change batch with one row per order ID.
-- The scheduled Silver notebook performs this upsert internally.
MERGE INTO retail_catalog.retail_silver.orders_silver AS target
USING silver_source AS source
ON target.order_id = source.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Validate the persisted Silver table.
SELECT COUNT(*) AS total_orders,
       COUNT(order_amount) AS orders_with_amount,
       SUM(CASE WHEN order_amount <= 0 THEN 1 ELSE 0 END) AS invalid_amounts,
       SUM(CASE WHEN order_date IS NULL THEN 1 ELSE 0 END) AS invalid_dates
FROM retail_catalog.retail_silver.orders_silver;
