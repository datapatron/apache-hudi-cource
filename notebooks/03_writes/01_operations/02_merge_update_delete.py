# Databricks notebook source
# MAGIC %md
# MAGIC # MERGE, partial updates and deletes
# MAGIC **Goal:** write a CDC `MERGE`, update only some columns cheaply, and delete data for real.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A CDC merge
# MAGIC **Concept.** The syntax is like Delta. One rule is stricter: if the table has a primary key, the `ON` condition must use **the key**. Hudi matches through its index and does not run an arbitrary join.
# MAGIC
# MAGIC Follow two more rules in the clauses. Section 2 shows what happens without them:
# MAGIC 1. Make the `WHEN MATCHED` conditions **exclude each other** (`op = 'D'` and `op <> 'D'`).
# MAGIC 2. If an `UPDATE` clause has a condition, set **all** columns, including the key.
# MAGIC
# MAGIC **What the code does.** It applies one batch with an update (`U`), a delete (`D`) and an insert (`I`).

# COMMAND ----------

fresh_db("dml")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE customers (id INT, name STRING, email STRING, city STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("""INSERT INTO customers VALUES (1, 'Asha', 'asha@example.com', 'Chennai', 1),
  (2, 'Ben', 'ben@example.com', 'Leeds', 1), (3, 'Carla', 'carla@example.com', 'Lisbon', 1)""")

spark.createDataFrame([("U", 1, "Asha", "asha@new.example.com", "Chennai", 2), ("D", 2, None, None, None, 2),
                       ("I", 4, "Dev", "dev@example.com", "Pune", 2)],
                      "op string, id int, name string, email string, city string, ts long").createOrReplaceTempView("changes")
spark.sql("""
MERGE INTO customers t USING changes s ON t.id = s.id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED AND s.op <> 'D' THEN UPDATE SET id = s.id, name = s.name, email = s.email, city = s.city, ts = s.ts
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT (id, name, email, city, ts) VALUES (s.id, s.name, s.email, s.city, s.ts)
""")
plain("customers").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Two ways to damage a table with `MERGE`
# MAGIC **Concept.** In Delta, the **first** matching clause wins, and columns that you do not mention keep their value. In this lab, with Hudi 1.2.1 and Spark 4.0, both rules were broken **without an error**:
# MAGIC
# MAGIC | Statement | Result in the lab |
# MAGIC |---|---|
# MAGIC | `WHEN MATCHED AND op = 'D' THEN DELETE WHEN MATCHED THEN UPDATE ...` | The row is **not deleted**. It becomes a row of nulls. |
# MAGIC | Merge-on-read, `WHEN MATCHED AND <condition> THEN UPDATE SET <some columns>` | All columns that you did not set become **null**, also the key |
# MAGIC
# MAGIC This comes from testing, not from the docs. It may be fixed in a later version, so run this cell again after an upgrade. The general lesson: test your exact `MERGE` on a copy, and compare row counts and null counts.
# MAGIC
# MAGIC **What the code does.** It runs both statements on small copies.

# COMMAND ----------

def small_copy(name):
    spark.sql(f"""CREATE TABLE {name} (id INT, name STRING, city STRING, ts BIGINT) USING hudi
    TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
    spark.sql(f"INSERT INTO {name} VALUES (1, 'Asha', 'Chennai', 1), (2, 'Ben', 'Leeds', 1), (3, 'Carla', 'Lisbon', 1)")

small_copy("overlapping")
spark.sql("""MERGE INTO overlapping t USING changes s ON t.id = s.id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET id = s.id, name = s.name, city = s.city, ts = s.ts""")
print("Overlapping conditions. Customer 2 should be gone:")
plain("overlapping").show()

small_copy("some_columns")
spark.sql("""MERGE INTO some_columns t USING changes s ON t.id = s.id
WHEN MATCHED AND s.op = 'U' THEN UPDATE SET city = s.city, ts = s.ts""")
print("Condition and only some columns. Customer 1 should keep id and name:")
plain("some_columns").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Partial updates that work
# MAGIC **Concept.** If `MERGE` sets only some columns on a **merge-on-read** table, the log file stores only those columns plus the key. The rest comes from the base file at read time. For tables with hundreds of columns this saves a lot of writing. Delta always writes the full new row.
# MAGIC
# MAGIC **The safe form:** no condition in the clause. Filter the source rows inside `USING (SELECT ... WHERE ...)`.
# MAGIC
# MAGIC **What the code does.** It updates only the city of customer 3 and prints the log record. `name` and `email` are not in it.

# COMMAND ----------

spark.sql("""
MERGE INTO customers t USING (SELECT 3 AS id, 'Porto' AS city, 5L AS ts) s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET city = s.city, ts = s.ts""")
newest_log = data_files("customers").where("kind LIKE 'log%'").orderBy(F.desc("instant")).first()["name"]
record = spark.sql(f"""CALL show_logfile_records(table => 'customers',
                       log_file_path_pattern => '{table_dir("customers")}/{newest_log}')""").first()[0]
print({k: v for k, v in json.loads(record).items() if not k.startswith("_hoodie")})
plain("customers").where("id = 3").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Not supported** in some cases, for example with a global index, with virtual keys, or with schema-on-read evolution. Then full rows are written.
# MAGIC
# MAGIC ## 4. Hard deletes and soft deletes
# MAGIC **Concept.**
# MAGIC - **Hard delete:** the record is gone from the current state. Ways: SQL `DELETE`, operation `delete`, or a boolean column `_hoodie_is_deleted = true` in an upsert batch. The last one lets a single stream carry upserts and deletes.
# MAGIC - **Soft delete:** keep the key and set the other columns to null, or set a flag. The row still protects against late events.
# MAGIC
# MAGIC **Side effect:** The column `_hoodie_is_deleted` stays in the table schema after the first such write. Later writes must then contain this column too, or they fail with a missing-column error. For DataFrame writes, the option `hoodie.write.set.null.for.missing.columns=true` fills it with null. SQL `UPDATE` failed in the lab with and without the option. So write to such a table only with DataFrames.
# MAGIC
# MAGIC **Caution from this lab (Hudi 1.2.1):** a table that first got a partial update from `MERGE` and then an upsert batch with `_hoodie_is_deleted` could not be compacted any more. Use one of the two features on a table, not both. That is why this cell uses a new table.
# MAGIC
# MAGIC **What the code does.** One DataFrame batch updates customer 1 and deletes customer 3.

# COMMAND ----------

spark.sql("""CREATE TABLE stream_target (id INT, name STRING, email STRING, city STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("""INSERT INTO stream_target VALUES (1, 'Asha', 'asha@example.com', 'Chennai', 1),
  (3, 'Carla', 'carla@example.com', 'Lisbon', 1)""")
mixed = spark.createDataFrame([(1, "Asha", "asha@new.example.com", "Madurai", 9, False), (3, None, None, None, 9, True)],
                              "id int, name string, email string, city string, ts long, _hoodie_is_deleted boolean")
write_hudi(mixed, "stream_target")
spark.sql("SELECT id, name, city FROM stream_target ORDER BY id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. When is the data really gone?
# MAGIC **Concept.** After a delete, the old values still exist in older file slices and logs. For an erasure request you need these steps:
# MAGIC
# MAGIC 1. Delete the records.
# MAGIC 2. On merge-on-read: **compact**, so that the new base file does not contain them.
# MAGIC 3. **Clean**, so that old file slices are removed.
# MAGIC 4. Check **savepoints**: they protect old files from the cleaner.
# MAGIC 5. Check copies: bucket versioning, exports, downstream tables.
# MAGIC
# MAGIC **What the code does.** It searches for customer 2's email in all Parquet files, before and after compaction and cleaning.

# COMMAND ----------

def files_with(text):
    hits = 0
    for f in glob.glob(f"{table_dir('customers')}/*.parquet"):
        hits += spark.read.parquet(f).where(F.col("email") == text).count()
    return hits

print("Physical copies before:", files_with("ben@example.com"))
spark.sql("""CALL run_compaction(op => 'schedule', table => 'customers',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'customers')").collect()
print("After compaction      :", files_with("ben@example.com"))
spark.sql("""CALL run_clean(table => 'customers', clean_policy => 'KEEP_LATEST_FILE_VERSIONS',
             file_versions_retained => 1)""").collect()
print("After cleaning        :", files_with("ben@example.com"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Step | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Logical delete | `DELETE` (deletion vector) | `DELETE` (delete block in a log) |
# MAGIC | Remove from current files | `REORG TABLE ... APPLY (PURGE)` | Compaction |
# MAGIC | Remove old versions | `VACUUM` after retention | Cleaner |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. `MERGE` on a keyed table must join on the key. Use exclusive conditions, and set all columns in a conditional update.
# MAGIC 2. Partial updates write only the changed columns, on merge-on-read tables.
# MAGIC 3. Delete, compact, clean, check savepoints: only then is data gone.
# MAGIC
# MAGIC **Next:** `../02_file_sizing/01_small_files`
