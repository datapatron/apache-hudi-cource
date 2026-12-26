# Databricks notebook source
# MAGIC %md
# MAGIC # Hudi and Databricks: what works, what does not
# MAGIC **Goal:** give a clear answer when somebody asks "Can we use our Hudi tables in Databricks?"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The short answer
# MAGIC **Concept.** Databricks has no built-in support for Hudi. Unity Catalog managed tables are **Delta** or **Iceberg**. The Unity Catalog documentation lists these formats for external tables: Delta, CSV, JSON, Avro, Parquet, ORC and text. Hudi is not in the list (checked in December 2026).
# MAGIC
# MAGIC So there are four ways to work with Hudi data:
# MAGIC
# MAGIC | Option | Copies data? | Supported by Databricks? | Use it when |
# MAGIC |---|---|---|---|
# MAGIC | **A. Sync metadata with Apache XTable** and read as an external Delta table | No | The result is a normal external Delta table. XTable itself is an open-source project that you run | Hudi is written elsewhere and Databricks only **reads** |
# MAGIC | **B. Export or convert** to a managed Delta or Iceberg table | Yes | Yes | You want to move to Databricks, or need managed-table features |
# MAGIC | **C. Install the Hudi JAR** on a cluster | No | **No.** You are on your own | Short experiments only |
# MAGIC | **D. Process Hudi outside** (EMR, Dataproc, own Spark) and deliver the result as Delta or Iceberg | Yes, only the result | Yes | The Hudi platform stays, and Databricks consumes data products |
# MAGIC
# MAGIC ## 2. Why not just install the JAR?
# MAGIC **Concept.** The Hudi bundle uses **internal** classes of open-source Spark. Databricks Runtime is a modified Spark, so a class or method can differ, and this fails only at runtime.
# MAGIC
# MAGIC - Blog posts show it working on specific older runtimes, with extra settings.
# MAGIC - A user in the Databricks community reported a failure on Databricks Runtime 17 with a Hudi 1.0 bundle: `HoodieSchemaException: Failed to convert struct type to avro schema`.
# MAGIC - You need **Dedicated** access mode and an allowed JAR. Serverless and SQL warehouses cannot use it.
# MAGIC - Unity Catalog cannot register the table, so there is no governance, lineage or table permission.
# MAGIC - Every runtime upgrade can break it.
# MAGIC
# MAGIC That is also why this course starts its own Spark next to Databricks.
# MAGIC
# MAGIC ## 3. The dangerous shortcut: read the Parquet files directly
# MAGIC **Concept.** "Hudi files are Parquet, so `spark.read.parquet(path)` works." It runs without an error and gives **wrong results**:
# MAGIC
# MAGIC - The folder contains **old file slices** next to the new ones, so rows are counted several times, also deleted rows.
# MAGIC - On merge-on-read tables, newer values are in **log files**, which the Parquet reader ignores.
# MAGIC
# MAGIC `CONVERT TO DELTA` on such a folder has the same problem, because it registers all Parquet files that it finds.
# MAGIC
# MAGIC **What the code does.** It creates a table with three customers, updates one, deletes one, and compares both ways to read.

# COMMAND ----------

fresh_db("dbx")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE customers (id INT, city STRING, credit INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO customers VALUES (1, 'Chennai', 100, 1), (2, 'Leeds', 200, 1), (3, 'Lisbon', 300, 1)")
spark.sql("UPDATE customers SET credit = 150, ts = 2 WHERE id = 1")
spark.sql("DELETE FROM customers WHERE id = 3")

wrong = spark.read.parquet(f"{table_dir('customers')}/*.parquet")
right = spark.table("customers")
for name, df in (("Parquet files directly", wrong), ("Hudi reader", right)):
    print(f"{name:24} rows = {df.count()}   sum of credit = {df.agg(F.sum('credit')).first()[0]}")

# COMMAND ----------

# MAGIC %md
# MAGIC The direct read counts customers several times and brings the deleted customer back.
# MAGIC
# MAGIC ## 4. Option B in detail: export a clean copy
# MAGIC **Concept.** An export needs an engine that understands Hudi. Read a **snapshot query** there, drop the `_hoodie_` columns, and write Parquet to cloud storage. Databricks loads these files into a managed table.
# MAGIC
# MAGIC For a one-time move this is enough. For a daily delivery, export only the changes with an **incremental query** and `MERGE` them into Delta. Hard deletes then need CDC (see `04_reads/02_incremental/02_cdc`).
# MAGIC
# MAGIC **What the code does.** It exports the current state to plain Parquet and checks it. On your platform, the target is a path in cloud storage.

# COMMAND ----------

export_path = f"{LAB_DIR}/export_customers"
columns = [c for c in spark.table("customers").columns if not c.startswith("_hoodie_")]
spark.table("customers").select(columns).write.mode("overwrite").parquet(export_path)
spark.read.parquet(export_path).orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC In Databricks you then load the files. This SQL runs in your Databricks session, not in the lab:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE TABLE main.sales.customers AS
# MAGIC SELECT * FROM read_files('s3://my-bucket/export/customers', format => 'parquet');
# MAGIC ```
# MAGIC
# MAGIC ## 5. Which option for which case?
# MAGIC | Situation | Recommendation |
# MAGIC |---|---|
# MAGIC | Another team owns Hudi on EMR, and Databricks users need dashboards | A, with copy-on-write tables or frequent compaction |
# MAGIC | The company moves everything to Databricks | B, table by table. Rebuild the logic: merge modes, keys and compaction become `MERGE`, constraints and liquid clustering |
# MAGIC | Databricks must **write** to the Hudi table | Do not do this. Agree on one writer engine per table |
# MAGIC | Data must stay fresh within minutes | D with a stream to Delta, or A right after each commit |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. No native support, and Unity Catalog does not list Hudi as a format.
# MAGIC 2. Never read the Parquet files of a Hudi table directly.
# MAGIC 3. For reading use XTable, for moving use an export. The JAR on a cluster is only for experiments.
# MAGIC
# MAGIC **Sources:** [Unity Catalog requirements and formats](https://docs.databricks.com/aws/en/data-governance/unity-catalog/requirements), [XTable and Unity Catalog](https://xtable.apache.org/docs/unity-catalog/)
# MAGIC
# MAGIC **Next:** `../02_interoperability/01_xtable_to_delta`
