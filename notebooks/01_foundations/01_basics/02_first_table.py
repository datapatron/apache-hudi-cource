# Databricks notebook source
# MAGIC %md
# MAGIC # Your first Hudi table
# MAGIC **Goal:** create, write, update, delete and read a Hudi table with SQL and with the DataFrame API, and know the default that surprises everyone.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create a table
# MAGIC **Concept.** Four table properties matter on day one:
# MAGIC
# MAGIC | Property | Meaning | Default |
# MAGIC |---|---|---|
# MAGIC | `type` | `cow` (copy-on-write) or `mor` (merge-on-read) | `cow` |
# MAGIC | `primaryKey` | The record key | none: Hudi generates a key |
# MAGIC | `orderingFields` | Decides which version of a key wins. Older name: `preCombineField`. | none |
# MAGIC | `PARTITIONED BY` | Folder layout, like Hive and classic Delta partitions | not partitioned |
# MAGIC
# MAGIC Put partition columns **last** in the column list. Spark moves them to the end anyway, and then a positional `INSERT` can write values into the wrong columns.

# COMMAND ----------

fresh_db("basics")
spark.sql("""
CREATE TABLE trips (trip_id INT, rider STRING, fare DOUBLE, ts BIGINT, city STRING)
USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'trip_id', orderingFields = 'ts')
PARTITIONED BY (city)
""")
spark.sql("""INSERT INTO trips VALUES
  (1, 'asha', 10.0, 100, 'chennai'), (2, 'ben', 20.0, 100, 'chennai'), (3, 'carla', 30.0, 100, 'lisbon')""")
spark.table("trips").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The five metadata columns
# MAGIC **Concept.** Hudi adds five columns to every row, and they are really stored in the files:
# MAGIC
# MAGIC | Column | Use |
# MAGIC |---|---|
# MAGIC | `_hoodie_commit_time` | Which commit last wrote this row. Incremental queries use it. |
# MAGIC | `_hoodie_commit_seqno` | Unique row number inside the commit |
# MAGIC | `_hoodie_record_key` | The key |
# MAGIC | `_hoodie_partition_path` | The partition |
# MAGIC | `_hoodie_file_name` | The file that holds the row. Good for debugging. |
# MAGIC
# MAGIC `plain(table)` from the lab setup hides them.
# MAGIC
# MAGIC **What the code does.** It uses the columns to answer "which file and which commit does this row come from?".

# COMMAND ----------

spark.sql("""SELECT trip_id, _hoodie_commit_time AS written_by, substring(_hoodie_file_name, 1, 8) AS file_group
FROM trips ORDER BY trip_id""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Update and delete
# MAGIC **Concept.** `UPDATE`, `DELETE` and `MERGE INTO` look like Delta. The difference is under the surface: Hudi uses the key and its index to go to the right files.
# MAGIC
# MAGIC Note that the update also sets a **higher `ts`**. With an ordering field, a change with a lower value can lose against the stored row. The keys notebook shows this.

# COMMAND ----------

spark.sql("UPDATE trips SET fare = 12.5, ts = 200 WHERE trip_id = 1")
spark.sql("DELETE FROM trips WHERE trip_id = 2")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The trap: `INSERT INTO` does not upsert
# MAGIC **Concept.** `INSERT INTO` runs the write operation in `hoodie.spark.sql.insert.into.operation`. Its default is **`insert`**, which skips the index lookup and does **not** check for existing keys. So inserting an existing key gives you two rows with the same "primary key". Hudi does not raise an error.
# MAGIC
# MAGIC Be careful with sources here: the *SQL DML* page of the docs says that a table with ordering fields defaults to upsert, but the *configurations* page says `insert`, and Hudi 1.2.1 does what the configurations page says. The next cell proves it.

# COMMAND ----------

spark.sql("INSERT INTO trips VALUES (3, 'carla', 35.0, 300, 'lisbon')")
print("After a plain INSERT INTO, trip 3 exists twice:")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Duplicates are hard to remove
# MAGIC **Concept.** Hudi assumes that a key exists **once**. When that is not true, `UPDATE` and `DELETE` do not behave as you expect: they can change only **one** of the copies. So a duplicate key is not a small cosmetic problem.
# MAGIC
# MAGIC **What the code does.** It deletes trip 3, and one copy survives.

# COMMAND ----------

spark.sql("DELETE FROM trips WHERE trip_id = 3")
print("After DELETE ... WHERE trip_id = 3:")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **How to repair it.** Rewrite the data with one row per key. `INSERT OVERWRITE` without further settings replaces the **whole table** with the result of the query. Hudi also has a `repair_deduplicate` procedure.
# MAGIC
# MAGIC The first statement recreates the duplicate. The second keeps the row with the highest `ts` for each key.

# COMMAND ----------

spark.sql("INSERT INTO trips VALUES (3, 'carla', 30.0, 100, 'lisbon')")
spark.sql("""
INSERT OVERWRITE trips
SELECT /*+ COALESCE(1) */ trip_id, rider, fare, ts, city
FROM (SELECT *, row_number() OVER (PARTITION BY trip_id ORDER BY ts DESC) AS rn FROM trips) WHERE rn = 1""")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Get upsert behaviour in SQL
# MAGIC **Concept.** You have three choices:
# MAGIC
# MAGIC | Choice | When |
# MAGIC |---|---|
# MAGIC | `MERGE INTO` | The clearest SQL. Use it by default. |
# MAGIC | `SET hoodie.spark.sql.insert.into.operation=upsert` | Your job sends full rows and always wants upserts |
# MAGIC | `SET hoodie.datasource.insert.dup.policy=fail` (or `drop`) | You want inserts, but existing keys must fail (or be ignored) |
# MAGIC
# MAGIC **What the code does.** It switches the session to upsert and sends trip 3 again. There is still one row, with the new fare.

# COMMAND ----------

spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("INSERT INTO trips VALUES (3, 'carla', 36.0, 400, 'lisbon')")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. The DataFrame API
# MAGIC **Concept.** Most production Hudi jobs use the DataFrame writer. Here the default operation is **`upsert`**, the opposite of SQL `INSERT INTO`. For an existing table, Hudi reads key, ordering field and partitioning from the table's own config, so you need only the table name.
# MAGIC
# MAGIC **What the code does.** One upsert with one existing key and one new key. The write goes to a **path**, and Spark does not know that this path belongs to the table `trips`. So `REFRESH TABLE` tells it to forget the cached file list. Without it, this session would still show the old rows.
# MAGIC
# MAGIC Later notebooks use the helper `write_hudi(df, table)`, which does exactly these two steps.

# COMMAND ----------

new_data = spark.createDataFrame([(1, "asha", 14.0, 500, "chennai"), (4, "dev", 40.0, 500, "lisbon")],
                                 "trip_id int, rider string, fare double, ts long, city string")
(new_data.write.format("hudi")
    .option("hoodie.table.name", "trips")
    .mode("append")                      # append = add a commit. It does not mean "append only".
    .save(table_dir("trips")))
spark.sql("REFRESH TABLE trips")
plain("trips").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Careful with `mode("overwrite")`.** It drops the table's data and history and starts again. For upserts, always use `mode("append")`.
# MAGIC
# MAGIC ## 8. The history
# MAGIC **Concept.** Every write is an **instant** on the timeline. `show_commits` is the closest thing to Delta's `DESCRIBE HISTORY`.

# COMMAND ----------

spark.sql("CALL show_commits(table => 'trips', limit => 10)").select(
    "commit_time", "action", "total_files_added", "total_files_updated",
    "total_records_written", "total_update_records_written").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Task | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Upsert | `MERGE INTO` | `MERGE INTO`, or a DataFrame write in `append` mode |
# MAGIC | History | `DESCRIBE HISTORY t` | `CALL show_commits(table => 't')` |
# MAGIC | Add rows blindly | `INSERT INTO` | `INSERT INTO` (operation `insert`), or `bulk_insert` for large loads |
# MAGIC | Constraint on the key | None enforced | None enforced for `insert` and `bulk_insert`. Upserts keep keys unique. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. SQL `INSERT INTO` defaults to `insert` and can create duplicate keys, which later updates and deletes do not handle correctly. The DataFrame writer defaults to `upsert`.
# MAGIC 2. `mode("append")` is correct for upserts. `mode("overwrite")` recreates the table.
# MAGIC 3. Metadata columns are stored in the files and are useful for debugging.
# MAGIC
# MAGIC **Next:** `../02_architecture/01_timeline`
