# Walmart Orders Pipeline on Azure Databricks

Incremental CSV ingestion and reporting with ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart TD
  A["ADLS Gen2 order CSVs"] --> B["Bronze · Auto Loader and checkpoint"]
  B --> C["Silver · Clean orders and MERGE by order_id"]
  C --> D["Gold · Delivered-order KPIs"]
```

- **Bronze** appends records from newly discovered CSVs and tracks processed files in a persistent checkpoint.
- **Silver** computes `order_amount = quantity × price_per_unit` and inserts new order IDs with Delta MERGE.
- **Gold** refreshes the minimum, maximum, and total amount for delivered orders.

## Job schedules

| Schedule | Tasks |
| --- | --- |
| Every two days | Bronze → Silver |
| Monthly on the 28th at 09:00 IST | Bronze → Silver → Gold |

## Validation

- **Incremental ingestion.** Started with 1,000 orders. Two new CSV batches added four orders. Bronze reached 1,004 rows across successive runs using the same checkpoint.
- **Silver and job execution.** The insert-only Silver MERGE succeeded. The manual job run completed Bronze before Silver. Scheduled runs were subsequently verified in Databricks.
- **Gold reconciliation.** Three newly delivered orders added 426.87 to the delivered total, moving it from 42,223.79 to 42,650.66. The fourth order was Processing. The saved minimum and maximum were 15.11 and 497.00.

### Scale test scenario

Seed 1,000 synthetic orders and ingest 99,000 additional orders in three CSV batches of 33,000. Verify that Bronze and Silver reach 34,000, 67,000, and 100,000 rows. Run the same inputs again and verify zero additional inserts. Set the synthetic fixture’s expected delivered-order total to 4,200,000 (42 lakh) and reconcile the saved Gold total against an independent calculation from the input files. These figures are test targets.
