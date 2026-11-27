# Walmart Orders Pipeline on Azure Databricks

Incremental order ingestion with ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart TD
  A["ADLS Gen2 order CSVs"] --> B["Bronze · Auto Loader and checkpoint"]
  B --> C["Silver · Clean orders and MERGE by order_id"]
  C --> D["Gold · Delivered-order KPIs"]
```

## Job schedules

| Schedule | Tasks |
| --- | --- |
| Every two days | Bronze → Silver |
| Monthly on the 28th at 09:00 IST | Bronze → Silver → Gold |

## Validation

- **Bronze ingestion:** Verified that Auto Loader discovered successive CSV batches and appended new records using the same checkpoint.
- **Silver merge:** Verified that the insert-only Delta MERGE added new order IDs without duplicating existing orders.
- **Gold reconciliation:** Verified the saved minimum, maximum, and total order amounts after incremental ingestion. Delivered orders contributed to the KPIs.
- **Job execution:** Verified Bronze ran before Silver and confirmed scheduled execution in Databricks.
