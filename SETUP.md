# Databricks setup

1. Import the three Python source notebooks. Replace the storage placeholders in the Bronze notebook with your ADLS Gen2 container and account. Use compute with permissions to read the raw folder, write the checkpoint and manage the target tables.
2. Place the initial `WalMart.csv` in `raw/`. Run the Bronze catalog and schema creation cells first. Run the initial CSV read cell and create `walmart_catalog.walmart_bronze.orders_bronze` with that DataFrame. Use the commented Bronze write cell as a reference and omit overwrite for initial creation.
3. Configure and run the Silver notebook using [PRODUCTION_UPGRADE.md](PRODUCTION_UPGRADE.md). It creates the Silver table if needed and bootstraps the checkpoint.
4. Add subsequent CSV batches to `raw/` and run Bronze, Silver, then Gold. Keep the same checkpoint for subsequent Bronze runs. The original CSV is excluded from incremental ingestion because it was loaded during setup.
5. Use the included JSON files as templates for the two Databricks jobs. Replace each notebook path and select compute supported by your workspace. The templates start paused. Enable them once configured, and stagger any overlapping runs because both jobs use the same Bronze checkpoint.

The notebooks are source exports with storage identifiers replaced by placeholders. The job JSON files are portable templates based on the project schedules and task dependencies.
