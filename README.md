# Retail Orders Pipeline on Azure Databricks

Incremental retail order processing with ADLS Gen2, Auto Loader, PySpark, Delta Lake, and Databricks Jobs.

## Architecture

```mermaid
flowchart LR
    ADLS("ADLS Gen2<br/>Order CSV files")
    BRZ("Bronze<br/>Auto Loader + checkpoint")
    SLV("Silver<br/>Validation + Delta MERGE")
    GLD("Gold<br/>Delivered-order KPIs")
    ALT("Alternate-Day Workflow")
    MONTH("Monthly Master Workflow")

    ADLS ---> BRZ ---> SLV ---> GLD
    ALT -. "Refreshes Silver" .-> SLV
    MONTH -. "Refreshes Gold KPIs" .-> GLD

    classDef source fill:#E8F3FF,stroke:#6090BC,color:#133A5D
    classDef bronze fill:#FAEBDC,stroke:#AF7851,color:#5A3218
    classDef silver fill:#EDF1F6,stroke:#768DA6,color:#243B55
    classDef gold fill:#FFF2C2,stroke:#B98A25,color:#634700
    classDef workflow fill:#EDE9FC,stroke:#8A77BD,color:#3B2B63
    class ADLS source
    class BRZ bronze
    class SLV silver
    class GLD gold
    class ALT,MONTH workflow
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

## SQL queries

- [Silver MERGE and data-quality checks](silver_transformations.sql)
- [Gold KPI calculation and verification](gold_kpis.sql)

See [SETUP.md](SETUP.md) to reproduce the project.

## Incremental Silver upgrade

The [incremental upsert notebook](02_Silver_Incremental_Upsert.py) supports order status updates and processes Bronze changes using Delta Change Data Feed. The [upgrade guide](PRODUCTION_UPGRADE.md) includes deployment steps, a failure recovery drill, and alert configuration. The upgraded workflow awaits a Databricks validation run.
