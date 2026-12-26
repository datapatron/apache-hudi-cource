# Databricks notebook source
# MAGIC %md
# MAGIC # File sizing
# MAGIC **Goal:** explain how Hudi avoids small files while writing, and when it cannot.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bin-packing during writes
# MAGIC **Concept.** With `insert` and `upsert`, Hudi does not simply create new files. It looks for existing **small** files in the partition and sends new records there.
# MAGIC
# MAGIC | Setting | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `hoodie.parquet.max.file.size` | 120 MB | Target size of a base file |
# MAGIC | `hoodie.parquet.small.file.limit` | 100 MB | Files below this size receive new inserts. `0` turns the feature off. |
# MAGIC | `hoodie.copyonwrite.record.size.estimate` | 1024 bytes | Used only when there is no history to calculate the average record size |
# MAGIC
# MAGIC **What the code does.** It sends five small batches to two tables: one with the default, one with the feature off.

# COMMAND ----------

fresh_db("sizing")
def five_batches(name, limit):
    spark.sql(f"""CREATE TABLE {name} (id INT, payload STRING) USING hudi
    TBLPROPERTIES (type = 'cow', primaryKey = 'id', 'hoodie.parquet.small.file.limit' = '{limit}')""")
    for n in range(5):
        batch = spark.range(n * 1000, (n + 1) * 1000).selectExpr("cast(id AS int) AS id", "uuid() AS payload").coalesce(1)
        write_hudi(batch, name, operation="insert", hoodie__parquet__small__file__limit=limit)
    current = spark.table(name).select("_hoodie_file_name").distinct().count()
    print(f"{name:12} current files: {current}   files ever written: {data_files(name).count()}")

five_batches("packed", 104857600)
five_batches("not_packed", 0)

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice the trade-off.** With packing there is one current file, but each batch rewrote it: that is write amplification. Without packing, writes are cheap and the table fills with small files.
# MAGIC
# MAGIC ## 2. Merge-on-read is different
# MAGIC **Concept.** On merge-on-read tables, inserts normally still go to base files, and Hudi picks at most **one** small file group per partition and commit (`hoodie.merge.small.file.group.candidates.limit`, default 1). File groups that already have log files are not used for packing until they are compacted. With an index that can address logs, such as the bucket index, inserts can go to logs too.
# MAGIC
# MAGIC So a merge-on-read table without compaction also gets **more small files**, and not only slow reads.
# MAGIC
# MAGIC ## 3. Which strategy?
# MAGIC | Situation | Strategy |
# MAGIC |---|---|
# MAGIC | Batch every hour, latency is not critical | Keep the default. Files are always good. |
# MAGIC | Streaming every minute | Lower or disable packing, and run **clustering** in the background |
# MAGIC | First load | `bulk_insert` with a sort mode. It has no file sizing of its own. |
# MAGIC | Many table partitions with little data | Fix the partitioning first. No setting can repair it. |
# MAGIC
# MAGIC **What the code does.** It repairs the second table with clustering, which joins the small files into one.

# COMMAND ----------

spark.sql("CALL run_clustering(table => 'not_packed')").collect()
spark.sql("REFRESH TABLE not_packed")
print("Current files after clustering:", spark.table("not_packed").select("_hoodie_file_name").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC Delta usually fixes files **after** the write: optimized writes, auto compaction, `OPTIMIZE`. Hudi can fix them **during** the write. Clustering is Hudi's version of `OPTIMIZE`.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Hudi packs new inserts into small files, by default for files below 100 MB.
# MAGIC 2. The price is write amplification. For low latency, turn it off and cluster later.
# MAGIC 3. `bulk_insert` does not size files.
# MAGIC
# MAGIC **Next:** `../03_schema/01_schema_evolution`
