# Walmart Orders Pipeline on Azure Databricks

Incremental CSV ingestion and delivered-order reporting using ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart TD
    A["ADLS Gen2 raw/ · Order CSVs"] --> B["Bronze · Auto Loader and checkpoint"]
    B --> C["Silver · Clean orders and MERGE by order_id"]
    C --> D["Gold · Delivered order KPIs"]
```

- **Bronze:** Appends newly discovered CSVs to `orders_bronze`. A persistent checkpoint tracks processed files. The original CSV was loaded separately and is excluded from the stream.
- **Silver:** Computes `order_amount = quantity × price_per_unit` and inserts new order IDs into `orders_silver` using Delta MERGE.
- **Gold:** Refreshes a one-row summary in `orders_gold` with the minimum, maximum, and total amount for delivered orders.

## Job schedules

| Schedule | Tasks |
| --- | --- |
| Every two days | Bronze → Silver |
| Monthly on the 28th at 09:00 IST | Bronze → Silver → Gold |

## Validation

- Two incremental CSV batches raised the Bronze count from **1,000 to 1,004**.
- The insert-only Silver MERGE and the manual Bronze → Silver job run succeeded.
- The saved Gold results were **15.11 minimum**, **497.00 maximum**, and **42,650.66 total**.
- Automatic scheduled runs were pending verification at publication.
