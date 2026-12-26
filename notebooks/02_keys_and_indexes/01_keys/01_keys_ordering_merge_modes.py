# Databricks notebook source
# MAGIC %md
# MAGIC # Record keys, ordering fields and merge modes
# MAGIC **Goal:** decide which column is the key, and predict which version of a record wins when data arrives late.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What is unique?
# MAGIC **Concept.** A record is identified by the **HoodieKey** = *record key + partition path*.
# MAGIC
# MAGIC | Key generator | When | Example |
# MAGIC |---|---|---|
# MAGIC | Simple | One key column, one partition column | `trip_id`, `city` |
# MAGIC | Complex | Several key columns | `order_id, line_no` |
# MAGIC | Non-partitioned | No partition | `trip_id` |
# MAGIC | Timestamp-based | Partition value is formatted from a timestamp | `ts` → `2026/12/26` |
# MAGIC
# MAGIC By default the key is unique **per partition**, not per table. Global indexes change that (next notebook).
# MAGIC
# MAGIC **A key can be generated.** If you set no `primaryKey`, Hudi creates one for each row. Good for logs. But a retried batch then creates new keys, so it cannot be deduplicated.
# MAGIC
# MAGIC **What the code does.** It creates a table without a key and shows the generated one.

# COMMAND ----------

fresh_db("keys")
spark.sql("CREATE TABLE logs (msg STRING) USING hudi")
spark.sql("INSERT INTO logs VALUES ('login'), ('login')")
spark.sql("SELECT _hoodie_record_key, msg FROM logs").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Late data: event-time ordering
# MAGIC **Concept.** Changes can arrive in the wrong order. The **merge mode** decides which version wins:
# MAGIC
# MAGIC | Merge mode | Winner | Chosen when |
# MAGIC |---|---|---|
# MAGIC | `EVENT_TIME_ORDERING` | The highest value of the ordering field | You set `orderingFields` |
# MAGIC | `COMMIT_TIME_ORDERING` | The last write | You set no ordering field |
# MAGIC | `CUSTOM` | Your own merger class | You ask for it |
# MAGIC
# MAGIC The mode is stored in `hoodie.properties`. Do not change it later: compaction could then give a different result than earlier reads.
# MAGIC
# MAGIC **What the code does.** An update with `ts = 5` arrives first, then a late one with `ts = 2`.

# COMMAND ----------

spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE by_event (id INT, status STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO by_event VALUES (1, 'created', 1)")
spark.sql("INSERT INTO by_event VALUES (1, 'delivered', 5)")
spark.sql("INSERT INTO by_event VALUES (1, 'shipped (late)', 2)")
plain("by_event").show()

# COMMAND ----------

# MAGIC %md
# MAGIC The late event **lost**, and the order does not jump back from *delivered* to *shipped*. In Delta you must write this rule yourself in every `MERGE`: `WHEN MATCHED AND s.ts > t.ts`.
# MAGIC
# MAGIC ## 3. The same data with commit-time ordering
# MAGIC **What the code does.** Same three writes, without an ordering field. Now the last write wins, and the result is wrong for this business case.

# COMMAND ----------

spark.sql("""CREATE TABLE by_commit (id INT, status STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id')""")
spark.sql("INSERT INTO by_commit VALUES (1, 'created', 1)")
spark.sql("INSERT INTO by_commit VALUES (1, 'delivered', 5)")
spark.sql("INSERT INTO by_commit VALUES (1, 'shipped (late)', 2)")
plain("by_commit").show()
for t in ("by_event", "by_commit"):
    props = open(f"{table_dir(t)}/.hoodie/hoodie.properties").read()
    print(t, "->", re.search(r"hoodie.record.merge.mode=(\w+)", props)[1])

# COMMAND ----------

# MAGIC %md
# MAGIC **When is commit-time ordering right?** When the source already guarantees the order, for example one reader of a database log.
# MAGIC
# MAGIC ## 4. Duplicates inside one batch
# MAGIC **Concept.** An upsert first removes duplicates **inside the incoming batch** by key, with the same rule (this step is called *precombine*, and it gave the old setting `preCombineField` its name). So a CDC batch with five changes to one row is safe if the ordering field is good.
# MAGIC
# MAGIC **Choose the ordering field well.** Use a value that always increases per key, like a database log position. A timestamp in seconds can tie. Several fields are allowed: `orderingFields = 'ts,seq'`.

# COMMAND ----------

batch = spark.createDataFrame([(1, "returned", 9), (1, "refunded", 10), (2, "created", 1)], "id int, status string, ts long")
write_hudi(batch, "by_event")
plain("by_event").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Where event-time ordering does not protect you
# MAGIC **Concept.** Two limits to know:
# MAGIC
# MAGIC 1. **After a hard delete, the memory is gone.** Once a deleted key is no longer stored, a very late event for that key looks like a new insert. The record comes back. If that matters, use a **soft delete**: keep the row with a `deleted` flag and its `ts`.
# MAGIC 2. A plain SQL `DELETE` has no event time of its own.
# MAGIC
# MAGIC **What the code does.** It deletes order 2 on a copy-on-write table and then sends an old event for it.

# COMMAND ----------

spark.sql("""CREATE TABLE cow_orders (id INT, status STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO cow_orders VALUES (1, 'created', 1), (2, 'created', 7)")
spark.sql("DELETE FROM cow_orders WHERE id = 2")
spark.sql("INSERT INTO cow_orders VALUES (2, 'old event', 3)")
plain("cow_orders").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Order 2 is back, although the event is older than the deleted row.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | Question | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Is a key required? | No | Yes, given or generated |
# MAGIC | Who resolves late data? | Your `MERGE` condition | The table's merge mode, in writes, reads and compaction |
# MAGIC | Duplicate source rows in one batch | `MERGE` fails if several rows match | Reduced to one by the ordering field |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The default uniqueness is **per partition**.
# MAGIC 2. `orderingFields` turns on event-time ordering. Then the highest value wins, whatever the arrival order.
# MAGIC 3. A hard delete forgets the ordering value.
# MAGIC
# MAGIC **Next:** `../02_indexes/01_write_indexes`
