# Incremental Silver and failure recovery

Use `02_Silver_Incremental_Upsert.py` in place of the baseline Silver notebook in both workflows. Bronze continues to ingest CSVs and Gold continues to aggregate delivered orders. The upgraded Silver notebook enables Delta Change Data Feed on Bronze. Its first run with a fresh checkpoint bootstraps from a Bronze snapshot. Later runs resume from the checkpoint and consume new change records.

## Deploy

1. Import the upgraded notebook and give the job identity permission to alter Bronze, write Silver, and write to persistent storage. Use Databricks compute that supports Change Data Feed and `foreachBatch`.
2. Set the Silver task parameter `silver_checkpoint` to a dedicated persistent path. Use the same path for both jobs and schedule their runs so they cannot overlap. Keep the Bronze checkpoint separate. Start with `fail_after_merge=false`.
3. Set the task's maximum retries to 1 and retry interval to 60 seconds. Under job notifications, add an email destination for job failures. `silver_job_settings.json` shows the corresponding settings. Replace the placeholder address. Keep the existing task dependencies and triggers.
4. Run Bronze → Silver → Gold. Confirm the initial Silver snapshot and the saved Gold KPIs. Keep the checkpoint across deployments. If the checkpoint falls behind retained CDF history, recover using a controlled snapshot bootstrap.

## Ordering and updates

An existing order ID can receive a new status or amount. The latest Bronze commit in the micro-batch wins. This assumes arrival order reflects business order. If the source sends late revisions out of order, add an upstream revision sequence before using this implementation. Conflicting records for the same order in the latest commit fail the batch for investigation. Bronze is append-only for this pipeline. The upgrade applies inserts and update postimages, and does not propagate deletes.

## Recovery drill

Use an isolated test checkpoint and tables for the drill. Start with a Processing order, then ingest a later CSV with the same order ID marked Delivered. Run Silver with `fail_after_merge=true` and retries disabled for the drill. The task should fail after the Silver write and the configured job failure notification should arrive. Run Silver again with `fail_after_merge=false` and the same checkpoint. Verify that exactly one row exists for the order ID and its status is Delivered. Run Gold and check that the delivered amount is counted once. Re-running the same micro-batch applies the same values without inserting duplicates.

The upgrade has source-level checks. Databricks execution, the forced failure, and alert delivery require a workspace run.
