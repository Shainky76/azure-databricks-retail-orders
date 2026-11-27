# Retail Orders Pipeline on Azure Databricks

Incremental retail order processing with ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart TD
    subgraph Orchestration["Orchestration · Azure Databricks Jobs"]
        INC["Incremental Ingestion Job"]
        MONTH["Monthly KPI Refresh Job"]
    end
    SRC["Source · Order CSV Files"] --> ADLS["Azure Data Lake Storage Gen2 · Raw Files"]
    ADLS --> BRZ["Bronze · Auto Loader + Checkpoint"]
    BRZ --> SLV["Silver · Validate, Transform & Delta MERGE"]
    SLV --> GLD["Gold · Delivered Order KPIs"]
    INC -. "Starts ingestion" .-> BRZ
    MONTH -. "Refreshes KPIs" .-> GLD
```

| Databricks job | Schedule | Task sequence |
| --- | --- | --- |
| Incremental Ingestion Job | Every two days | Bronze → Silver |
| Monthly KPI Refresh Job | 28th of each month at 09:00 IST | Bronze → Silver → Gold |

Solid arrows show data flow. Dotted arrows highlight each job’s purpose. The schedule table shows the full task order.

Auto Loader tracks processed files in a persistent checkpoint. Silver validates orders, calculates order amounts, and inserts new order IDs. Gold publishes the minimum, maximum, and total order amounts for delivered orders.

## Validation

- Verified that Auto Loader discovered successive CSV batches using the same checkpoint.
- Verified the insert-only Silver MERGE and reconciled the saved Gold KPIs.
- Verified Bronze → Silver task order and scheduled execution in Databricks.

See [SETUP.md](SETUP.md) to reproduce the project.
