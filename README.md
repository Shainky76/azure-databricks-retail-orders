# Retail Orders Pipeline on Azure Databricks

Incremental retail order processing with ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart TD
    ADLS["ADLS Gen2 · Order CSV files"] --> BRZ["Bronze · Raw Delta table<br/>Auto Loader + checkpoint"]
    BRZ --> SLV["Silver · Validated orders<br/>Transform + Delta MERGE"]
    SLV --> GLD["Gold · Delivered order KPIs<br/>Min, max, total"]
    ALT["Alternate-day workflow"] -. "Refreshes Silver" .-> SLV
    MASTER["Monthly master workflow"] -. "Refreshes KPIs" .-> GLD
```

| Databricks job | Schedule | Task sequence |
| --- | --- | --- |
| Alternate-day workflow | Every two days | Bronze → Silver |
| Monthly master workflow | 28th of each month at 09:00 IST | Bronze → Silver → Gold |

Solid arrows show data flow. Dotted arrows show the output each workflow refreshes. The schedule table shows the full task order.

Auto Loader tracks processed files in a persistent checkpoint. Silver validates orders, calculates order amounts, and inserts new order IDs. Gold publishes the minimum, maximum, and total order amounts for delivered orders.

## Validation

- Verified that Auto Loader discovered successive CSV batches using the same checkpoint.
- Verified the insert-only Silver MERGE and reconciled the saved Gold KPIs.
- Verified Bronze → Silver task order and scheduled execution in Databricks.

See [SETUP.md](SETUP.md) to reproduce the project.
