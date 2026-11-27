-- Verify the delivered-order KPIs saved by the Gold notebook.
SELECT min_delivered_order_amount,
       max_delivered_order_amount,
       total_delivered_order_amount
FROM retail_catalog.retail_gold.orders_gold;
