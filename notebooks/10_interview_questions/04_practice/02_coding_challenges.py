# Databricks notebook source
# MAGIC %md
# MAGIC # Coding challenges
# MAGIC Short hands-on tasks, as in a live interview. Each task has an **empty cell for your solution**, then a cell with one possible solution.
# MAGIC
# MAGIC **Rule:** try for 10 minutes before you look.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the data
# MAGIC A small table with orders in two partitions, and a batch of changes that is not clean.

# COMMAND ----------

fresh_db("ch")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.conf.set("spark.hoodie.write.set.null.for.missing.columns", "true")     # see the note after solution 1
spark.sql("""CREATE TABLE orders (id INT, status STRING, amount DOUBLE, ts BIGINT, dt STRING) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts') PARTITIONED BY (dt)""")
spark.sql("""INSERT INTO orders VALUES (1, 'created', 10.0, 1, 'd1'), (2, 'created', 20.0, 1, 'd1'),
             (3, 'created', 30.0, 5, 'd2'), (4, 'created', 40.0, 1, 'd2')""")
dirty = spark.createDataFrame([
    ("U", 1, "paid", 10.0, 2, "d1"), ("U", 1, "shipped", 10.0, 3, "d1"),     # two changes for one key
    ("U", 3, "old value", 0.0, 2, "d2"),                                       # late
    ("D", 4, None, None, 9, "d2"),                                             # delete
    ("I", 5, "created", 50.0, 2, "d2")], "op string, id int, status string, amount double, ts long, dt string")
dirty.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 1: one write for everything
# MAGIC Apply `dirty` to `orders` with **one** DataFrame upsert: duplicates, late data, delete and insert. Expected result: order 1 is `shipped`, order 3 is unchanged, order 4 is gone, order 5 is new.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 1
# MAGIC The table already has the rules: the key, and `ts` as the ordering field. Only the delete needs a hint: the boolean column `_hoodie_is_deleted`. No window function is needed.

# COMMAND ----------

batch = dirty.withColumn("_hoodie_is_deleted", F.col("op") == "D").drop("op")
write_hudi(batch.select("id", "status", "amount", "ts", "dt", "_hoodie_is_deleted"), "orders")
spark.sql("SELECT id, status, amount, ts, dt FROM orders ORDER BY id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **A side effect to know:** The column `_hoodie_is_deleted` stays in the table schema after the first such write. Later writes must then contain this column too, or they fail with a missing-column error. For DataFrame writes, the option `hoodie.write.set.null.for.missing.columns=true` fills it with null. SQL `UPDATE` failed in the lab with and without the option. So write to such a table only with DataFrames. That is why the first cell of this notebook sets it for the session.
# MAGIC
# MAGIC ## Challenge 2: find duplicates
# MAGIC Somebody loaded data with `bulk_insert`. Write a query that shows every duplicated key, the number of copies, and **why** it is duplicated: `other partition` or `same partition`.

# COMMAND ----------

spark.sql("""CREATE TABLE messy (id INT, status STRING, ts BIGINT, dt STRING) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts') PARTITIONED BY (dt)""")
write_hudi(spark.sql("SELECT * FROM VALUES (1, 'a', 1L, 'd1'), (2, 'b', 1L, 'd1'), (3, 'c', 1L, 'd1') AS t(id, status, ts, dt)"),
           "messy", operation="bulk_insert")
write_hudi(spark.sql("SELECT * FROM VALUES (2, 'b2', 2L, 'd1'), (3, 'c2', 2L, 'd2') AS t(id, status, ts, dt)"),
           "messy", operation="bulk_insert")
print("Rows:", spark.table("messy").count())

# COMMAND ----------

# MAGIC %md
# MAGIC Write your query in the next cell.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 2
# MAGIC The columns `_hoodie_record_key` and `_hoodie_partition_path` tell the story.

# COMMAND ----------

spark.sql("""
SELECT _hoodie_record_key AS key, count(*) AS copies,
       CASE WHEN count(DISTINCT _hoodie_partition_path) > 1 THEN 'other partition' ELSE 'same partition' END AS reason,
       collect_set(_hoodie_commit_time) AS commits
FROM messy GROUP BY _hoodie_record_key HAVING count(*) > 1 ORDER BY key""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 3: repair the duplicates
# MAGIC Keep only the newest version of each key in `messy`. Think about it: does `DELETE` or an upsert help here?

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 3
# MAGIC `DELETE` by key is not safe: Hudi expects one record per key, and in the lab only one of the copies was changed. So choose the rows yourself with a window function, and **overwrite the partitions**.
# MAGIC
# MAGIC `localCheckpoint` stores the result first. Without it, the write would read from the table that it replaces.

# COMMAND ----------

newest = Window.partitionBy("id").orderBy(F.desc("ts"))
clean = (spark.table("messy").select("id", "status", "ts", "dt").withColumn("n", F.row_number().over(newest))
              .where("n = 1").drop("n").localCheckpoint())
write_hudi(clean, "messy", operation="insert_overwrite")
plain("messy").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **What to add in an interview:** `insert_overwrite` replaces only partitions that appear in the new data. If a partition would become **empty** after the repair, you must delete it separately.
# MAGIC
# MAGIC ## Challenge 4: incremental sum per partition
# MAGIC Write a function `refresh()` that keeps the table `daily (dt, total)` up to date. It must read only changes since the last run, and recalculate only the changed partitions. Test it with a new order.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 4
# MAGIC The incremental query says **which** partitions changed. Then recalculate these partitions completely. This is simple and always right for inserts and updates.
# MAGIC
# MAGIC **Limit:** a hard delete is not in the incremental result, so its partition is not found. Use CDC or soft deletes for that.

# COMMAND ----------

spark.sql("CREATE TABLE daily (dt STRING, total DOUBLE) USING hudi TBLPROPERTIES (type = 'cow', primaryKey = 'dt')")
position = "earliest"

def refresh():
    global position
    end = timeline("orders").where("state = 'COMPLETED'").agg(F.max("completed_time")).first()[0]
    if end == position:
        return print("Nothing new")
    changed = spark.sql(f"SELECT DISTINCT dt FROM hudi_table_changes('ch.orders', 'latest_state', '{position}', '{end}')")
    result = spark.table("orders").join(changed, "dt", "left_semi").groupBy("dt").agg(F.sum("amount").alias("total"))
    print("Changed partitions:", sorted(r["dt"] for r in result.collect()))
    write_hudi(result, "daily")
    position = end

refresh()
write_hudi(spark.sql("SELECT 6 AS id, 'created' AS status, 60.0D AS amount, 1L AS ts, 'd1' AS dt"), "orders")
refresh()
refresh()
plain("daily").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 5: is compaction late?
# MAGIC Write a function `compaction_lag(table)` that returns the number of `deltacommit` actions since the last compaction (or since the start of the table).

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 5
# MAGIC A finished compaction appears as `commit` on the timeline of a merge-on-read table. Count the `deltacommit` instants after it.
# MAGIC
# MAGIC **Attention:** `commit` can also come from a `bulk_insert` into a copy-on-write table, so the function is only for merge-on-read.

# COMMAND ----------

def compaction_lag(table):
    done = timeline(table).where("state = 'COMPLETED'")
    last = done.where("action = 'commit'").agg(F.max("requested_time")).first()[0] or "0"
    return done.where((F.col("action") == "deltacommit") & (F.col("requested_time") > last)).count()

print("Before:", compaction_lag("orders"))
spark.sql("""CALL run_compaction(op => 'schedule', table => 'orders',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'orders')").collect()
print("After: ", compaction_lag("orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 6: undo the last write without losing history
# MAGIC A wrong job set all amounts in partition `d1` to zero. Repair it so that **incremental readers see the correction**.

# COMMAND ----------

spark.sql("REFRESH TABLE orders")
good_time = timeline("orders").where("state = 'COMPLETED'").agg(F.max("requested_time")).first()[0]
write_hudi(spark.sql("SELECT id, status, 0.0D AS amount, ts + 1 AS ts, dt FROM orders WHERE dt = 'd1'"), "orders")
spark.sql("SELECT id, amount, ts, dt FROM orders ORDER BY id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Write your repair in the next cell.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 6
# MAGIC A rollback would remove the commit, and readers that have already read it would keep the zeros. So write the old values again, as a new commit. Their ordering value must be **higher** than the wrong one, or they lose.

# COMMAND ----------

old = spark.read.format("hudi").option("as.of.instant", good_time).load(table_dir("orders")).where("dt = 'd1'")
wrong = spark.table("orders").select("id", F.col("ts").alias("wrong_ts"))
repair = old.join(wrong, "id").select("id", "status", "amount", (F.col("wrong_ts") + 1).alias("ts"), "dt")
write_hudi(repair, "orders")
spark.sql("SELECT id, amount, ts, dt FROM orders ORDER BY id").show()
spark.conf.unset("spark.hoodie.write.set.null.for.missing.columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Finished
# MAGIC If you solved four of six without help, you are well prepared. Repeat the others after two days, and explain each solution aloud while you type.
