# Databricks notebook source
# MAGIC %md
# MAGIC # Change data capture (CDC)
# MAGIC **Goal:** read inserts, updates and deletes with before and after images, and choose how much to store.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Turn CDC on
# MAGIC **Concept.** With `hoodie.table.cdc.enabled = true`, a write also stores what is needed to rebuild every change. The **supplemental logging mode** decides how much:
# MAGIC
# MAGIC | `hoodie.table.cdc.supplemental.logging.mode` | Stored | Write cost | Read cost |
# MAGIC |---|---|---|---|
# MAGIC | `OP_KEY_ONLY` | Operation and key | Lowest | Highest: before and after are looked up in file slices |
# MAGIC | `DATA_BEFORE` | Also the old row | Middle | Middle |
# MAGIC | `DATA_BEFORE_AFTER` (default) | Old and new row | Highest | Lowest |
# MAGIC
# MAGIC **What the code does.** It creates a table with CDC and makes an insert, an update and a delete.

# COMMAND ----------

fresh_db("cdc")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE accounts (id INT, owner STRING, balance DOUBLE, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts', 'hoodie.table.cdc.enabled' = 'true')""")
spark.sql("INSERT INTO accounts VALUES (1, 'Asha', 100.0, 1), (2, 'Ben', 50.0, 1)")
spark.sql("UPDATE accounts SET balance = 80.0, ts = 2 WHERE id = 1")
spark.sql("DELETE FROM accounts WHERE id = 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the changes
# MAGIC **Concept.** The result has four columns:
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC |---|---|
# MAGIC | `op` | `i` insert, `u` update, `d` delete |
# MAGIC | `ts_ms` | The commit |
# MAGIC | `before`, `after` | The row as a JSON string |
# MAGIC
# MAGIC **What the code does.** It reads all changes. The delete of account 2 is visible, with its last values.

# COMMAND ----------

feed = spark.sql("SELECT * FROM hudi_table_changes('cdc.accounts', 'cdc', 'earliest')")
feed.printSchema()
feed.orderBy("ts_ms").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Turn JSON into columns and use it
# MAGIC **Concept.** `before` and `after` are strings, so parse them with the table schema. Then you can calculate things that the latest state cannot give, such as the difference between old and new.
# MAGIC
# MAGIC **What the code does.** It calculates the change of the balance per event. An aggregate table can add these differences instead of reading everything again.

# COMMAND ----------

row_type = "id int, owner string, balance double, ts long"
moves = (feed.withColumn("b", F.from_json("before", row_type)).withColumn("a", F.from_json("after", row_type))
             .select("op", F.coalesce("a.id", "b.id").alias("id"),
                     (F.coalesce("a.balance", F.lit(0.0)) - F.coalesce("b.balance", F.lit(0.0))).alias("change")))
moves.orderBy("id").show()
print("Sum of all changes:", moves.agg(F.sum("change")).first()[0])
print("Balance in the table:", spark.table("accounts").agg(F.sum("balance")).first()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC Both numbers are the same.
# MAGIC
# MAGIC ## 4. What CDC costs
# MAGIC **Concept.** Copy-on-write tables write extra files that end in `.cdc`. On merge-on-read tables, the normal log files often already contain what is needed.
# MAGIC
# MAGIC **What the code does.** It lists the CDC files next to the data files. The first commit has none: a new base file contains only inserts, so the changes can be read from the file itself.

# COMMAND ----------

for f in sorted(glob.glob(f"{table_dir('accounts')}/**/.*cdc", recursive=True)):
    print(os.path.getsize(f), "bytes", os.path.basename(f))
data_files("accounts").select("file_group", "instant", "kind", "bytes").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Not enabled, or not there any more
# MAGIC **Concept.** Two typical failures:
# MAGIC 1. The table was created without CDC. Unlike `latest_state`, the feature must be on.
# MAGIC 2. The cleaner removed the files for the range. The query fails, and no fallback can rebuild the deletes.
# MAGIC
# MAGIC **What the code does.** It asks a normal table for its changes.

# COMMAND ----------

spark.sql("""CREATE TABLE no_cdc (id INT, ts BIGINT) USING hudi
TBLPROPERTIES (primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO no_cdc VALUES (1, 1)")
expect_error(lambda: spark.sql("SELECT * FROM hudi_table_changes('cdc.no_cdc', 'cdc', 'earliest')").collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incremental or CDC?
# MAGIC | Need | Use |
# MAGIC |---|---|
# MAGIC | Copy the newest values into the next table, no hard deletes | `latest_state` |
# MAGIC | Copy hard deletes too | CDC, or soft deletes with `latest_state` |
# MAGIC | Every step in between, for an audit or a type 2 dimension | CDC |
# MAGIC | Differences for an aggregate | CDC |
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta CDF | Hudi CDC |
# MAGIC |---|---|---|
# MAGIC | Shape | Typed columns plus `_change_type`; two rows per update | JSON `before` and `after`; one row per update |
# MAGIC | Setting | `delta.enableChangeDataFeed` | `hoodie.table.cdc.enabled` |
# MAGIC | Extra files | `_change_data`, only when needed | `.cdc` files, only when needed |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. CDC gives inserts, updates and deletes with old and new values. `latest_state` does not.
# MAGIC 2. It must be enabled, and the storage mode moves cost between write and read.
# MAGIC 3. The cleaner also ends the CDC history.
# MAGIC
# MAGIC **Next:** `../../05_table_services/01_compaction/01_compaction`
