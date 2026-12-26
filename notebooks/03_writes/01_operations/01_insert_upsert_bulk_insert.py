# Databricks notebook source
# MAGIC %md
# MAGIC # Write operations
# MAGIC **Goal:** choose the right write operation, and explain what each one skips.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The operations
# MAGIC **Concept.** Hudi has more than one way to write, and each one skips some work:
# MAGIC
# MAGIC | Operation | Looks up keys? | Fixes file sizes? | Use for |
# MAGIC |---|---|---|---|
# MAGIC | `upsert` | Yes | Yes | CDC, any update |
# MAGIC | `insert` | No | Yes | New rows only. Duplicates are possible. |
# MAGIC | `bulk_insert` | No | No (sorts at best) | First load of a large table |
# MAGIC | `delete` | Yes | - | Hard deletes by key |
# MAGIC | `insert_overwrite` | No | - | Replace whole partitions |
# MAGIC | `insert_overwrite_table` | No | - | Replace the table |
# MAGIC | `delete_partition` | No | - | Drop partitions |
# MAGIC
# MAGIC The last three create a `replacecommit`: they mark file groups as replaced and do not touch the old files.
# MAGIC
# MAGIC **What the code does.** It loads 50,000 rows with each of three operations and compares time and files. The first run of anything in Spark is slower, so a warm-up write comes first.

# COMMAND ----------

fresh_db("ops")
rows = spark.range(50000).selectExpr("cast(id AS int) AS id", "uuid() AS payload", "1L AS ts").repartition(4)

def create(name, kind="cow"):
    spark.sql(f"""CREATE TABLE {name} (id INT, payload STRING, ts BIGINT) USING hudi
    TBLPROPERTIES (type = '{kind}', primaryKey = 'id', orderingFields = 'ts')""")

create("warmup"); write_hudi(rows, "warmup")
for op in ("bulk_insert", "insert", "upsert"):
    create(f"t_{op}")
    start = time.time()
    write_hudi(rows, f"t_{op}", operation=op)
    print(f"{op:12} {time.time() - start:5.1f} s   {data_files(f't_{op}').count()} file(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC **Do not read much into the seconds** of a small lab. Look at the files: `bulk_insert` writes what Spark gives it, one file per task here. `insert` and `upsert` plan the file sizes.
# MAGIC
# MAGIC ## 2. `bulk_insert` sort modes
# MAGIC **Concept.** For a first load, `hoodie.bulkinsert.sort.mode` decides the layout:
# MAGIC
# MAGIC | Mode | Effect |
# MAGIC |---|---|
# MAGIC | `NONE` (default) | Like a normal Parquet write. With many partition values, each task can write into many partitions, which gives many small files. |
# MAGIC | `GLOBAL_SORT` | Best file sizes and key ranges, slowest |
# MAGIC | `PARTITION_SORT` | Sorts inside each Spark partition |
# MAGIC | `PARTITION_PATH_REPARTITION` | Shuffles by table partition first |
# MAGIC
# MAGIC **What the code does.** It loads 8 table partitions from 4 Spark tasks, with `NONE` and with `GLOBAL_SORT`.

# COMMAND ----------

for mode in ("NONE", "GLOBAL_SORT"):
    name = f"load_{mode.lower()}"
    spark.sql(f"""CREATE TABLE {name} (id INT, payload STRING, region STRING) USING hudi
    TBLPROPERTIES (type = 'cow', primaryKey = 'id') PARTITIONED BY (region)""")
    data = rows.selectExpr("id", "payload", "concat('r', id % 8) AS region")
    write_hudi(data, name, operation="bulk_insert", hoodie__bulkinsert__sort__mode=mode)
    print(f"{mode:12} {data_files(name).count()} files for 8 partitions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Replace partitions
# MAGIC **Concept.** `INSERT OVERWRITE` is the right tool for a daily job that recomputes full days: no index lookup, no merge.
# MAGIC
# MAGIC **Danger:** in Spark SQL the default mode is **static**. Without a `PARTITION (...)` clause, `INSERT OVERWRITE` then replaces the **whole table**, not only the partitions in your data. Set `hoodie.datasource.overwrite.mode=dynamic` to replace only the partitions that appear in the new data.
# MAGIC
# MAGIC **What the code does.** It replaces one partition in dynamic mode and shows the `replacecommit`. The old file is still on disk until the cleaner runs, which is why time travel still works.

# COMMAND ----------

spark.sql("SET hoodie.datasource.overwrite.mode=dynamic")
spark.sql("INSERT OVERWRITE load_none SELECT 1 AS id, 'recomputed' AS payload, 'r0' AS region")
spark.sql("SELECT region, count(*) AS row_count FROM load_none WHERE region IN ('r0', 'r1') GROUP BY region").show()
timeline("load_none").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Delta | Hudi |
# MAGIC |---|---|
# MAGIC | `MERGE INTO` | `upsert` |
# MAGIC | `INSERT INTO` | `insert` or `bulk_insert` |
# MAGIC | `replaceWhere`, dynamic partition overwrite | `insert_overwrite` |
# MAGIC | Optimized write, auto compaction | File sizing inside `insert` and `upsert` |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Typical life of a table: one `bulk_insert`, then `upsert` forever.
# MAGIC 2. `insert` and `bulk_insert` do not check keys.
# MAGIC 3. `insert_overwrite` creates a `replacecommit` and skips the index. In SQL, set the dynamic mode first.
# MAGIC
# MAGIC **Next:** `02_merge_update_delete`
