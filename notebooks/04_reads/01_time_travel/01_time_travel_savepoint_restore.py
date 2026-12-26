# Databricks notebook source
# MAGIC %md
# MAGIC # Time travel, savepoints and undo
# MAGIC **Goal:** read an old version, protect it, and undo a bad write. Know which of these change the table.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Time travel
# MAGIC **Concept.** A time travel query reads, for every file group, the newest file slice that was completed **at or before** the given instant.
# MAGIC
# MAGIC - The value is an instant such as `20261226101530123`, or a timestamp such as `2026-12-26 10:15:30`.
# MAGIC - There are **no version numbers**. Delta has `VERSION AS OF 3`, Hudi has only `TIMESTAMP AS OF`.
# MAGIC - It works only while the old files exist. The cleaner removes them, and the default keeps the versions needed for the last 10 commits.
# MAGIC
# MAGIC **What the code does.** It creates three versions of a price list, and a list `instants` with the instant of each write. Then it reads the first version.

# COMMAND ----------

fresh_db("undo")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE prices (id INT, price DOUBLE, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO prices VALUES (1, 10.0, 1), (2, 20.0, 1)")
spark.sql("UPDATE prices SET price = 11.0, ts = 2 WHERE id = 1")
spark.sql("DELETE FROM prices WHERE id = 2")

instants = [r["requested_time"] for r in timeline("prices").collect()]
print("Instants:", instants)
print("Now:")
plain("prices").show()
print("After the first write:")
spark.sql(f"SELECT id, price FROM prices TIMESTAMP AS OF '{instants[0]}' ORDER BY id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **The same with the DataFrame reader.** The option is `as.of.instant`. Use it when you read by path.

# COMMAND ----------

(spark.read.format("hudi").option("as.of.instant", instants[1]).load(table_dir("prices"))
      .select("id", "price").orderBy("id").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Savepoint: protect a version
# MAGIC **Concept.** A **savepoint** marks one completed commit. The cleaner then keeps all files of that version until you delete the savepoint. It is an entry on the timeline, not a copy of the data.
# MAGIC
# MAGIC - Closest in Delta: a `SHALLOW CLONE`, or a longer `deletedFileRetentionDuration`. Closest in Iceberg: a tag.
# MAGIC - **Cost:** old files stay on storage. Forgotten savepoints are a common reason for a table that keeps growing.
# MAGIC - **Privacy:** a savepoint also protects data that you must erase.
# MAGIC
# MAGIC **What the code does.** It creates a savepoint on the second write and lists it.

# COMMAND ----------

spark.sql(f"CALL create_savepoint(table => 'prices', commit_time => '{instants[1]}')").show()
spark.sql("CALL show_savepoints(table => 'prices')").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Restore to the savepoint
# MAGIC **Concept.** `rollback_to_savepoint` takes the table back to the savepoint. This is a **restore**:
# MAGIC
# MAGIC - All later commits are **removed from the timeline**, and their files are deleted.
# MAGIC - You cannot undo a restore. In Delta, `RESTORE` is a new commit on top of the history, so you can go forward again. This is an important difference.
# MAGIC - Stop all writers first. Incremental readers that already read the removed commits must be corrected by you.
# MAGIC
# MAGIC **What the code does.** It restores the savepoint. Product 2 is back, because the delete came later.

# COMMAND ----------

spark.sql(f"CALL rollback_to_savepoint(table => 'prices', instant_time => '{instants[1]}')").show()
spark.sql("REFRESH TABLE prices")
plain("prices").show()
timeline("prices").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The delete commit has disappeared, and there is a new `restore` action.
# MAGIC
# MAGIC ## 4. Undo only the last commit
# MAGIC **Concept.** `rollback_to_instant` removes one completed commit. Hudi allows this only for the **latest** one, because later commits may be built on it.
# MAGIC
# MAGIC **What the code does.** It makes a wrong update and takes it back.

# COMMAND ----------

spark.sql("UPDATE prices SET price = 0.0, ts = 9")
bad = timeline("prices").where("action = 'commit'").orderBy(F.desc("requested_time")).first()["requested_time"]
print("After the wrong update:")
plain("prices").show()
spark.sql(f"CALL rollback_to_instant(table => 'prices', instant_time => '{bad}')").show()
spark.sql("REFRESH TABLE prices")
print("After the rollback:")
plain("prices").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. A safer way to repair
# MAGIC **Concept.** A restore deletes history. Often it is better to **write the old values again** as a normal commit: history stays, and incremental readers see the correction.
# MAGIC
# MAGIC For event-time ordering, the old rows have a lower ordering value and would lose. So give them a new, higher value.
# MAGIC
# MAGIC **What the code does.** It makes the wrong update again and repairs it with values from time travel.

# COMMAND ----------

good = timeline("prices").where("action = 'commit'").orderBy(F.desc("requested_time")).first()["requested_time"]
spark.sql("UPDATE prices SET price = 0.0, ts = 20")
spark.sql(f"""INSERT INTO prices
SELECT id, price, 21L AS ts FROM prices TIMESTAMP AS OF '{good}'""")
plain("prices").show()
timeline("prices").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which tool for which problem?
# MAGIC | Situation | Use |
# MAGIC |---|---|
# MAGIC | Look at old values | Time travel |
# MAGIC | Protect a month-end version | Savepoint |
# MAGIC | Before a risky migration or upgrade | Savepoint |
# MAGIC | Repair, with incremental readers downstream | Write the old values again |
# MAGIC | The whole table is wrong after a point in time | Stop writers, restore to a savepoint |
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Address a version | Number or timestamp | Instant or timestamp |
# MAGIC | Undo | `RESTORE`, a new commit. History stays | `restore`, removes later commits |
# MAGIC | Protect a version | Retention setting, or a clone | Savepoint |
# MAGIC | History limit | `VACUUM` retention, 7 days by default | Cleaner, 10 commits by default |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Time travel is possible only until the cleaner removes the slices.
# MAGIC 2. A savepoint blocks the cleaner. Delete it when you do not need it any more.
# MAGIC 3. A restore is destructive. Rewriting the old values is safer when others read the table incrementally.
# MAGIC
# MAGIC **Next:** `../02_incremental/01_incremental_queries`
