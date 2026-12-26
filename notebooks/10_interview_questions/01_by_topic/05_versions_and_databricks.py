# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: versions and Databricks
# MAGIC Say your answer aloud, then compare with the next cell.
# MAGIC
# MAGIC Related notebooks: `06_versions`, `07_databricks` and `08_migration`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What are the important changes in Hudi 1.x?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **New timeline** with completion times, and a history that scales (LSM tree).
# MAGIC - **More indexes:** secondary and expression indexes, and a partitioned record index (1.1).
# MAGIC - **Non-blocking concurrency control.**
# MAGIC - **Merge modes** replace payload classes.
# MAGIC - **Partial updates** in log files.
# MAGIC - **1.1:** pluggable table formats. **1.2:** `VECTOR`, `VARIANT` and `BLOB` types, vector search, Lance files.
# MAGIC
# MAGIC Name two that solve a problem you have had. That is better than the full list.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. How do you upgrade a production table from Hudi 0.15 to 1.x?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Library first, table last.**
# MAGIC 1. Read all release notes in between, test on a copy, and take a savepoint.
# MAGIC 2. Switch off automatic upgrade (`hoodie.write.auto.upgrade=false`), stay on table version 6, and switch off the metadata table during the change, as the deployment guide says.
# MAGIC 3. Upgrade writers, table services, and then all readers.
# MAGIC 4. When everything runs on 1.x, upgrade the table version.
# MAGIC 5. Turn on new features one at a time.
# MAGIC
# MAGIC **The risk to name:** automatic upgrade is on by default. One job with the new library upgrades the table, and all old readers fail.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Does Databricks support Hudi?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Not natively. Unity Catalog managed tables are Delta or Iceberg, and Hudi is not in the documented list of external formats (December 2026). Installing the open-source bundle on a cluster is unsupported and can break with the runtime.
# MAGIC
# MAGIC **What I would do instead:**
# MAGIC - **Read only:** sync Delta metadata with Apache XTable, and register an external Delta table.
# MAGIC - **Move:** export a snapshot and load a managed table.
# MAGIC - **Keep both:** process Hudi outside, and deliver data products as Delta or Iceberg.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. What are the limits of XTable for a merge-on-read Hudi table?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** XTable translates metadata of **base files**. Delta readers do not understand Hudi log files, so changes since the last compaction are **missing**. No error is shown.
# MAGIC
# MAGIC **Solutions:** compact before each sync, use copy-on-write for shared tables, or tell the users how fresh the data is.
# MAGIC
# MAGIC **Also:** the sync must be triggered, and the Hudi cleaner can delete files that an older Delta version still needs.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Your company moves from EMR with Hudi to Databricks. What must be translated?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | Hudi | On Databricks with Delta |
# MAGIC |---|---|
# MAGIC | Record key | A documented key and `MERGE`. Primary key constraints are only informational |
# MAGIC | Ordering field | `WHEN MATCHED AND s.ts > t.ts`, or `AUTO CDC` in Lakeflow pipelines with a sequence column |
# MAGIC | Merge-on-read and compaction | Deletion vectors, predictive optimization |
# MAGIC | Index | Liquid clustering on the key |
# MAGIC | Cleaner | `VACUUM` and retention properties |
# MAGIC | Incremental and CDC reads | Change Data Feed. Enable it **before** you need it |
# MAGIC
# MAGIC **Migration:** export a snapshot, compare fingerprints, run both for some time, then switch readers, then writers.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. A colleague ran `spark.read.parquet` on a Hudi path in Databricks and got too many rows. Why?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The folder has **several versions** of the same file group until the cleaner runs, so records are counted several times, and deleted records appear again. On merge-on-read, the logs are missing too, so values are old.
# MAGIC
# MAGIC In the lab: a table with 2 customers returned 8 rows.
# MAGIC
# MAGIC **Correct:** use a Hudi reader, or the Delta metadata from XTable, which lists only the current files.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. When would you recommend Hudi to a Databricks customer?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Rarely, and I would say so. Delta covers most of these cases on Databricks: deletion vectors for cheap updates, row-level concurrency, Change Data Feed, managed maintenance.
# MAGIC
# MAGIC **Cases where Hudi stays reasonable:** the write engine is Flink or open-source Spark outside Databricks, with very frequent upserts to a very large table, and a team that already operates Hudi. Then Databricks reads through XTable or receives finished tables.
# MAGIC
# MAGIC **Why this is a strong answer:** you choose by requirements and operating cost, and not by the feature list.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `../02_comparison/01_hudi_delta_iceberg`
