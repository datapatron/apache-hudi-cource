# Databricks notebook source
# MAGIC %md
# MAGIC # Indexes for reading
# MAGIC **Goal:** use column stats, the record index, secondary indexes and expression indexes, and prove with numbers that they skip files.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Test table
# MAGIC **Concept.** To see an index work, a table needs several files. The setting `hoodie.parquet.small.file.limit=0` stops Hudi from packing new rows into existing files, so each insert creates a new file. Use it only in tests.
# MAGIC
# MAGIC Creating an index needs a **lock provider**, because the index can be built while others write. In one process, the in-process lock is enough.
# MAGIC
# MAGIC **What the code does.** It creates 4 files of 1,000 rows. `rider` is random, so each rider is in one file, but the ranges overlap. `ts` covers the whole month in every file, but each file has only 6 hours of the day: 0-5, 6-11, 12-17 and 18-23.
# MAGIC
# MAGIC The table property for the record index is explained in section 4.

# COMMAND ----------

fresh_db("readidx")
spark.sql("SET hoodie.parquet.small.file.limit=0")
spark.sql("SET hoodie.write.lock.provider=org.apache.hudi.client.transaction.lock.InProcessLockProvider")
spark.sql("""CREATE TABLE trips (trip_id BIGINT, rider STRING, fare DOUBLE, ts TIMESTAMP) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'trip_id', 'hoodie.metadata.global.record.level.index.enable' = 'true')""")
for n in range(4):
    (spark.range(n * 1000, (n + 1) * 1000)
        .selectExpr("id AS trip_id", "concat('r', lpad(cast(pmod(id * 7919, 4000) AS string), 4, '0')) AS rider",
                    "pmod(id * 31, 1000) * 1.0D AS fare",
                    f"timestamp'2026-01-01 00:00:00' + make_dt_interval(cast(id % 30 AS int), cast({n} * 6 + id % 6 AS int)) AS ts")
        .coalesce(1).createOrReplaceTempView("batch"))
    spark.sql("INSERT INTO trips SELECT * FROM batch")

by_rider = "SELECT * FROM trips WHERE rider = 'r2010'"
by_hour  = "SELECT * FROM trips WHERE hour(ts) = 13"
print("By rider, no index:", scan_report(spark.sql(by_rider)))

# COMMAND ----------

# MAGIC %md
# MAGIC Column stats could not help: every file has riders from about `r0000` to `r3999`.
# MAGIC
# MAGIC ## 2. Secondary index
# MAGIC **Concept.** A secondary index maps a **non-key column** to record keys. The record index then maps keys to files. So it needs the record index, which this table already has. It is meant for columns with many different values, such as an email or an order number.
# MAGIC
# MAGIC One condition in the docs: the table must use **commit-time ordering**. That is why this table has no ordering field.

# COMMAND ----------

spark.sql("CREATE INDEX idx_rider ON trips (rider)")
spark.sql("SHOW INDEXES FROM trips").show(truncate=False)
print("By rider, secondary index:", scan_report(spark.sql(by_rider)))

# COMMAND ----------

# MAGIC %md
# MAGIC From 4 files to 1. In this small test the saving is tiny. In a table with 50,000 files it is the difference between minutes and seconds.
# MAGIC
# MAGIC ## 3. Expression index
# MAGIC **Concept.** A filter like `hour(ts) = 13` cannot use the min and max of `ts`: every file covers the whole month. An expression index stores min and max **of the function's result**, here the hour.
# MAGIC
# MAGIC This replaces an extra partition column that you would create only for filtering. Iceberg solves the same problem with hidden partitioning.

# COMMAND ----------

print("By hour, no index:", scan_report(spark.sql(by_hour)))
spark.sql("CREATE INDEX idx_hour ON trips USING column_stats(ts) OPTIONS (expr = 'hour')")
print("By hour, expression index:", scan_report(spark.sql(by_hour)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The trap: an index can disappear
# MAGIC **Concept.** You can also create a record index with SQL: `CREATE INDEX record_index ON trips (trip_id)`. But the **writer's configuration** decides which indexes stay. By default (`hoodie.metadata.auto.delete.partitions = true`), a write **deletes** metadata partitions that are not enabled in its own configuration. So one job without the setting can remove an index that took hours to build. The queries still work. They are only slow again.
# MAGIC
# MAGIC **Protection:** put the setting in the table properties, as this notebook does, and give it to every DataFrame writer. For tables with several writers, the docs recommend to set the automatic deletion to `false`.
# MAGIC
# MAGIC **What the code does.** It creates the index with SQL on a table without the property, and then writes one row.

# COMMAND ----------

names = lambda t: [r["index_name"] for r in spark.sql(f"SHOW INDEXES FROM {t}").collect()]
spark.sql("CREATE TABLE no_property (id INT, v STRING) USING hudi TBLPROPERTIES (type = 'cow', primaryKey = 'id')")
spark.sql("INSERT INTO no_property VALUES (1, 'a')")
spark.sql("CREATE INDEX record_index ON no_property (id)")
print("After CREATE INDEX :", names("no_property"))
spark.sql("INSERT INTO no_property VALUES (2, 'b')")
print("After one write    :", names("no_property"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Indexes cost writes
# MAGIC **Concept.** Every commit updates every index. A secondary index on a column that changes often is expensive. Create an index for a query pattern that you have **measured**, and drop what is not used.
# MAGIC
# MAGIC **What the code does.** It times one small write with all indexes, drops two of them and times it again. The numbers of a small lab vary, so look at the direction only. Then it lists what is left. Note the prefix in the names when you drop an index.

# COMMAND ----------

def timed_write(first_id):
    start = time.time()
    spark.sql(f"""INSERT INTO trips SELECT id, concat('n', id), 1.0D, timestamp'2026-02-01 03:00:00'
                  FROM range({first_id}, {first_id + 200})""")
    return round(time.time() - start, 2)

print("Seconds with all indexes:", timed_write(10000))
spark.sql("DROP INDEX expr_index_idx_hour ON trips")
spark.sql("DROP INDEX secondary_index_idx_rider ON trips")
print("Seconds after dropping two:", timed_write(20000))
print("Left:", names("trips"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which index for which query?
# MAGIC | Query | Use |
# MAGIC |---|---|
# MAGIC | Range or equality on a column that follows the file layout | Column stats (already on) |
# MAGIC | `WHERE record_key = ...` | Record index |
# MAGIC | Equality on another column with many values | Secondary index |
# MAGIC | Filter on a function of a column | Expression index |
# MAGIC | Most large scans | None. Fix the layout with clustering. |
# MAGIC
# MAGIC **Limits.** These indexes help engines that know Hudi's metadata table. Support outside Spark differs by engine and version, so check before you promise a speed-up in Trino or Athena.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC Delta has data skipping, Z-order or liquid clustering, and optional bloom filter indexes on Databricks. It has no secondary index that maps values to rows.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Column stats work when the layout is good. Indexes help where layout cannot.
# MAGIC 2. A secondary index needs the record index.
# MAGIC 3. Each index is paid by every write, and a writer without the right setting can delete it.
# MAGIC
# MAGIC **Next:** `../../03_writes/01_operations/01_insert_upsert_bulk_insert`
