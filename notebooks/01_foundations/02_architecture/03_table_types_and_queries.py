# Databricks notebook source
# MAGIC %md
# MAGIC # Table types and query types
# MAGIC **Goal:** choose between copy-on-write and merge-on-read, and know which query type returns stale data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Same workload, two table types
# MAGIC **Concept.** The table type is fixed for the table. In Iceberg you can choose the mode per command, and in Delta deletion vectors are a table feature.
# MAGIC
# MAGIC | | Copy-on-write (CoW) | Merge-on-read (MoR) |
# MAGIC |---|---|---|
# MAGIC | An update writes | New base files | Log files |
# MAGIC | Write cost | High: the whole file, even for one row | Low |
# MAGIC | Read cost | Low: plain Parquet | Higher until compaction: base + logs are merged |
# MAGIC | Needs compaction | No | **Yes** |
# MAGIC
# MAGIC **What the code does.** It loads 20,000 rows into both types, then applies four small batches of 50 updates and measures the bytes on disk.

# COMMAND ----------

fresh_db("types")
def load(table, kind):
    path = f"{WAREHOUSE}/types.db/{table}"
    base = spark.range(20000).selectExpr("cast(id AS int) AS id", "uuid() AS payload", "0D AS amount", "0L AS ts")
    opts = {"hoodie.table.name": table, "hoodie.datasource.write.recordkey.field": "id",
            "hoodie.table.ordering.fields": "ts", "hoodie.datasource.write.table.type": kind,
            "hoodie.compact.inline": "false"}
    base.coalesce(1).write.format("hudi").options(**opts).mode("overwrite").save(path)
    for n in range(1, 5):
        batch = spark.range(50).selectExpr(f"cast(id * {n} * 7 AS int) AS id", "uuid() AS payload", f"{n}D AS amount", f"{n}L AS ts")
        batch.write.format("hudi").options(**opts).mode("append").save(path)
    spark.sql(f"CREATE TABLE {table} USING hudi LOCATION '{path}'")

load("cow_t", "COPY_ON_WRITE")
load("mor_t", "MERGE_ON_READ")
for t in ("cow_t", "mor_t"):
    print(t)
    data_files(t).groupBy(F.substring("kind", 1, 4).alias("kind")).agg(
        F.count("*").alias("files"), F.round(F.sum("bytes") / 1024).alias("kilobytes")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice.** The copy-on-write table wrote the full file again for each batch of 50 rows. This is **write amplification**. The merge-on-read table wrote four small logs.
# MAGIC
# MAGIC ## 2. The query types
# MAGIC | Query type | Returns | Works on |
# MAGIC |---|---|---|
# MAGIC | **Snapshot** (default) | The latest committed state. On MoR it merges logs. | both |
# MAGIC | **Read-optimized** | Base files only. Fast, but **can be stale**. | MoR (on CoW it equals snapshot) |
# MAGIC | **Time travel** | The state at a past instant | both |
# MAGIC | **Incremental**, `latest_state` | Rows that changed in a time range, newest version only | both |
# MAGIC | **Incremental**, `cdc` | Every change, with before and after image | both, when CDC is enabled |
# MAGIC
# MAGIC **What the code does.** It runs a snapshot and a read-optimized query on the merge-on-read table and counts updated rows.

# COMMAND ----------

path = table_dir("mor_t")
snapshot = spark.read.format("hudi").load(path)
read_optimized = spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(path)
print("Updated rows, snapshot query       :", snapshot.where("amount > 0").count())
print("Updated rows, read-optimized query :", read_optimized.where("amount > 0").count())

# COMMAND ----------

# MAGIC %md
# MAGIC **The read-optimized query sees none of the four batches**, because they are only in the logs. It gives no warning. With Hive or Glue sync, a merge-on-read table `t` is usually registered as two tables: `t_ro` (read-optimized) and `t_rt` (real-time, which means snapshot). Analysts who pick `_ro` by accident see old data. This is a very common production question.
# MAGIC
# MAGIC ## 3. Compaction closes the gap
# MAGIC **Concept.** Compaction merges logs into new base files. After it, both query types return the same rows. The staleness of a read-optimized query is therefore the time since the last compaction **of that file group**. It is not one consistent moment for the whole table, unless compaction covers all file groups.

# COMMAND ----------

spark.sql("""CALL run_compaction(op => 'schedule', table => 'mor_t',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'mor_t')").collect()
fresh_ro = spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(path)
print("Updated rows, read-optimized after compaction:", fresh_ro.where("amount > 0").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## How to choose
# MAGIC 1. **What share of a file changes per commit?** A large share: CoW. A few rows per file, often: MoR.
# MAGIC 2. **How fresh must the data be?** Minutes: MoR. Hours: CoW is enough.
# MAGIC 3. **Who runs compaction?** If the answer is "nobody", choose CoW.
# MAGIC 4. **Which engines read it?** Some engines have full support only for CoW or for read-optimized queries. Check first.
# MAGIC
# MAGIC **Default advice:** start with CoW. Move to MoR when write cost or latency is a real problem.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC Delta with **deletion vectors** is close to merge-on-read, but not the same. The vector marks old rows as deleted, and the new row versions are written as normal Parquet. Hudi's log contains the new versions and the reader merges **by key and ordering value**. So a Hudi reader does more work, and in return the writer does not need to know the row's position.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. CoW: expensive writes, cheap reads. MoR: cheap writes, reads cost more until compaction.
# MAGIC 2. Read-optimized queries can be stale, silently.
# MAGIC 3. MoR without compaction is a design error.
# MAGIC
# MAGIC **Next:** `04_metadata_table`
