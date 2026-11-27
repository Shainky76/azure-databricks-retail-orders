# Databricks setup

1. Import the three Python source notebooks. Replace the storage placeholders in the Bronze notebook with your ADLS Gen2 container and account. Use compute with permissions to read the raw folder, write the checkpoint and manage the target tables.
2. Place the initial `WalMart.csv` in `raw/`. Run the Bronze catalog and schema creation cells first. Run the initial CSV read cell and create `walmart_catalog.walmart_bronze.orders_bronze` with that DataFrame. Use the commented Bronze write cell as a reference and omit overwrite for initial creation.
3. Run Silver through the cell that creates the `silver_source` temporary view. Create the initial Silver Delta table with `CREATE TABLE walmart_catalog.walmart_silver.orders_silver USING DELTA AS SELECT * FROM silver_source`. Future runs use the existing MERGE cell.
4. Add subsequent CSV batches to `raw/` and run Bronze, Silver, then Gold. Keep the same checkpoint for subsequent Bronze runs. The original CSV is excluded from incremental ingestion because it was loaded during setup.
5. Use the included JSON files as templates for the two Databricks jobs. Replace each notebook path and select compute supported by your workspace. The templates start paused. Enable them once configured, and stagger any overlapping runs because both jobs use the same Bronze checkpoint.

The notebooks are source exports with storage identifiers replaced by placeholders. The job JSON files are portable templates based on the project schedules and task dependencies.
