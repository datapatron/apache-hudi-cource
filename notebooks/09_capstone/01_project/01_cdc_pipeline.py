# Databricks notebook source
# MAGIC %md
# MAGIC # Capstone: a CDC pipeline with Hudi
# MAGIC **Goal:** combine the course in one pipeline: ingest database changes, validate them, keep the current state, build an aggregate, and maintain the tables.
# MAGIC
# MAGIC ```
# MAGIC change files ──> raw_changes      append only, one partition per batch
# MAGIC                       │  incremental query since the last checkpoint
# MAGIC                       ▼
# MAGIC                  validate ──bad rows──> quarantine
# MAGIC                       │ good rows
# MAGIC                       ▼
# MAGIC                  customers        merge-on-read, current state, soft deletes
# MAGIC                       │  incremental query, only changed keys
# MAGIC                       ▼
# MAGIC                  customers_by_city   small copy-on-write aggregate
# MAGIC ```
# MAGIC
# MAGIC **Design decisions to defend**
# MAGIC | Decision | Reason |
# MAGIC |---|---|
# MAGIC | `raw_changes` is append-only and has generated keys | Every change is kept, and it can be replayed |
# MAGIC | `customers` is merge-on-read | Many small updates |
# MAGIC | Ordering field = position in the database log | Late and repeated changes cannot damage the state |
# MAGIC | **Soft delete** | A late update cannot bring a deleted customer back, and incremental readers see the delete |
# MAGIC | The checkpoint is stored in the **commit metadata** | Data and checkpoint are saved in the same atomic step |
# MAGIC | A pre-commit validator | Bad data never becomes visible |
# MAGIC | Own compaction step | The ingestion time stays constant |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the tables

# COMMAND ----------

fresh_db("capstone")
spark.sql("""CREATE TABLE raw_changes (op STRING, id BIGINT, name STRING, email STRING, city STRING, pos BIGINT, batch INT)
USING hudi PARTITIONED BY (batch)""")

spark.sql("""CREATE TABLE customers (id BIGINT, name STRING, email STRING, city STRING, is_deleted BOOLEAN, pos BIGINT)
USING hudi TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'pos')""")

spark.sql("""CREATE TABLE customers_by_city (city STRING, customers BIGINT)
USING hudi TBLPROPERTIES (type = 'cow', primaryKey = 'city')""")

spark.sql("""CREATE TABLE quarantine (op STRING, id BIGINT, name STRING, email STRING, city STRING, pos BIGINT, reason STRING)
USING hudi""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Land the change data
# MAGIC **Concept.** Real change data is messy. These batches contain four typical problems:
# MAGIC - Batch 1 has **two changes for one key**.
# MAGIC - Batch 2 has a **late** change: older than the current state.
# MAGIC - Batch 3 has an **invalid** email.
# MAGIC - Batch 4 has an old update for a customer that is **already deleted**.

# COMMAND ----------

columns = "op string, id long, name string, email string, city string, pos long, batch int"
batches = {
    1: [("I", 1, "Asha", "asha@example.com", "Chennai", 100, 1), ("I", 2, "Ben", "ben@example.com", "Leeds", 101, 1),
        ("U", 1, "Asha K", "asha@example.com", "Chennai", 110, 1), ("I", 3, "Chen", "chen@example.com", "Leeds", 105, 1)],
    2: [("U", 2, "Ben", "ben@example.com", "Chennai", 200, 2), ("U", 1, "OLD NAME", "asha@example.com", "Pune", 90, 2),
        ("D", 3, None, None, None, 210, 2), ("I", 4, "Dee", "dee@example.com", "Leeds", 205, 2)],
    3: [("U", 4, "Dee", "not-an-email", "Leeds", 300, 3), ("I", 5, "Eli", "eli@example.com", "Pune", 301, 3)],
    4: [("U", 3, "Chen", "chen@example.com", "Leeds", 150, 4), ("U", 5, "Eli", "eli@example.com", "Leeds", 400, 4)],
}
def land(n):
    write_hudi(spark.createDataFrame(batches[n], columns), "raw_changes", operation="insert")
land(1)
plain("raw_changes").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The checkpoint in the commit metadata
# MAGIC **Concept.** Every option that starts with `_` (setting `hoodie.datasource.write.commitmeta.key.prefix`) is saved in the commit metadata. So the target table itself knows how far it has read the source. There is **no moment** in which the data is saved but the checkpoint is not.
# MAGIC
# MAGIC If the job stops before the commit, both are missing, and the next run reads the same range again. This is the same idea as `txnAppId` and `txnVersion` in Delta.
# MAGIC
# MAGIC **What the code does.** `last_checkpoint` goes through the commits, newest first, until it finds one with our key. `COMPACT_LATER` turns off compaction inside the writer.

# COMMAND ----------

CHECKPOINT = "_source_position"
COMPACT_LATER = {"hoodie__compact__inline": "false"}

def last_checkpoint(table):
    writes = timeline(table).where("state = 'COMPLETED' AND action IN ('commit', 'deltacommit')")
    for commit in writes.orderBy(F.desc("completed_time")).collect():
        found = spark.sql(f"""CALL show_commit_extra_metadata(table => '{table}',
            instant_time => '{commit["requested_time"]}', metadata_key => '{CHECKPOINT}')""").collect()
        if found:
            return found[0]["metadata_value"]
    return "earliest"

def source_position(table):
    return timeline(table).where("state = 'COMPLETED'").agg(F.max("completed_time")).first()[0]

print("Checkpoint of an empty table:", last_checkpoint("customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate, then merge
# MAGIC **Concept.** Two safety nets:
# MAGIC
# MAGIC 1. **Row rules** in the job: bad rows go to `quarantine` with a reason, and good rows continue.
# MAGIC 2. A **pre-commit validator** in Hudi: a query runs on the *new* state before the commit. If the result is not as expected, the write fails and nobody sees the data. This protects against mistakes in the job itself.
# MAGIC
# MAGIC **The delete rule:** a source delete becomes `is_deleted = true`, with its own `pos`. A later compaction keeps this row, so a late change with a lower `pos` still loses.
# MAGIC
# MAGIC **What the code does.** `apply_changes` is the main step of the pipeline.

# COMMAND ----------

VALIDATOR = {
    "hoodie__precommit__validators": "org.apache.hudi.client.validator.SqlQuerySingleResultPreCommitValidator",
    "hoodie__precommit__validators__single__value__sql__queries":
        "select count(*) from <TABLE_NAME> where is_deleted = false and email not like '%@%'#0"}

def apply_changes(check_rows=True):
    start, end = last_checkpoint("customers"), source_position("raw_changes")
    if start == end:
        return print("Nothing new")
    changes = spark.sql(f"SELECT * FROM hudi_table_changes('capstone.raw_changes', 'latest_state', '{start}', '{end}')")
    bad = F.coalesce(F.col("op") != "D", F.lit(True)) & ~F.coalesce(F.col("email").contains("@"), F.lit(False))
    if check_rows:
        rejected = changes.where(bad).select("op", "id", "name", "email", "city", "pos", F.lit("invalid email").alias("reason"))
        if not rejected.isEmpty():
            write_hudi(rejected, "quarantine", operation="insert")
        changes = changes.where(~bad)
    state = changes.select("id", "name", "email", "city", (F.col("op") == "D").alias("is_deleted"), "pos")
    write_hudi(state, "customers", **COMPACT_LATER, **VALIDATOR, **{CHECKPOINT: end})
    print(f"Applied {state.count()} changes. New checkpoint: {end}")

apply_changes()
plain("customers").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Customer 1 has the name `Asha K`: the newest of the two changes in the batch.
# MAGIC
# MAGIC ## 5. Late data and a delete
# MAGIC **What the code does.** It lands and applies batch 2, and runs the step again to show that a repeated run does nothing.

# COMMAND ----------

land(2)
apply_changes()
apply_changes()
plain("customers").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Check the four rules: customer 1 kept `Asha K` (the late change lost), customer 2 moved to Chennai, customer 3 is marked as deleted, and customer 4 is new.
# MAGIC
# MAGIC ## 6. Bad data
# MAGIC **What the code does.** It lands batch 3. First it runs the step **without** the row rules, as if somebody made a mistake in the job. The validator stops the commit. Then it runs the step correctly.

# COMMAND ----------

land(3)
expect_error(lambda: apply_changes(check_rows=False))
spark.sql("REFRESH TABLE customers")
print("Customers after the failed write:", spark.table("customers").count(), " Checkpoint:", last_checkpoint("customers"))

apply_changes()
plain("customers").show()
plain("quarantine").show()

# COMMAND ----------

# MAGIC %md
# MAGIC The failed write left no trace for readers, and the checkpoint did not move. That is why the second run could read the same changes again.
# MAGIC
# MAGIC ## 7. An aggregate that recalculates only what changed
# MAGIC **Concept.** `customers_by_city` must react when a customer **moves**: the new city gets one more, and the old city gets one less. The incremental query gives only the new state, so the old city must come from somewhere else. Options:
# MAGIC
# MAGIC - CDC with before images, and add or subtract differences.
# MAGIC - Read the old state with **time travel** at the last checkpoint. This is used here.
# MAGIC
# MAGIC Then recalculate only the affected cities. The result does not depend on how often the step runs.

# COMMAND ----------

def refresh_cities():
    start, end = last_checkpoint("customers_by_city"), source_position("customers")
    if start == end:
        return print("Nothing new")
    changed = spark.sql(f"SELECT id, city FROM hudi_table_changes('capstone.customers', 'latest_state', '{start}', '{end}')")
    cities = changed.select("city")
    if start != "earliest":
        before = spark.read.format("hudi").option("as.of.instant", start).load(table_dir("customers"))
        cities = cities.union(before.join(changed.select("id"), "id", "left_semi").select("city"))
    cities = cities.where("city IS NOT NULL").distinct()
    alive = spark.table("customers").where("NOT is_deleted")
    result = (cities.join(alive, "city", "left").groupBy("city").agg(F.count("id").alias("customers")))
    print("Recalculated cities:", sorted(r["city"] for r in result.collect()))
    write_hudi(result, "customers_by_city", **{CHECKPOINT: end})

refresh_cities()
plain("customers_by_city").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. A late change for a deleted customer
# MAGIC **What the code does.** Batch 4 contains an old update for customer 3 and a move of customer 5 from Pune to Leeds.

# COMMAND ----------

land(4)
apply_changes()
refresh_cities()
plain("customers").where("id IN (3, 5)").show()
plain("customers_by_city").show()

expected = spark.table("customers").where("NOT is_deleted").groupBy("city").count()
actual = spark.table("customers_by_city").where("customers > 0").select("city", "customers")
assert expected.exceptAll(actual).count() == 0 and actual.exceptAll(expected).count() == 0
print("The aggregate matches a full recalculation")

# COMMAND ----------

# MAGIC %md
# MAGIC Customer 3 stayed deleted. With a hard delete on a compacted table, the late event would have brought the row back.
# MAGIC
# MAGIC **Pune stays with 0 customers.** That is correct for a dashboard. If you do not want the row, delete it in the same step.
# MAGIC
# MAGIC ## 9. Maintenance
# MAGIC **Concept.** One separate job for all table services, for example every hour:
# MAGIC 1. Compact `customers`, because the writer does not do it.
# MAGIC 2. Let the cleaner remove old slices. It runs with each write. The retention must cover the longest outage of `refresh_cities`, because it uses **incremental reads and time travel**.
# MAGIC 3. Erase customers after the legal period: a **hard delete** of rows with `is_deleted = true` that are older than the period, then compaction and cleaning. `raw_changes` contains personal data too, so drop its old partitions.
# MAGIC
# MAGIC **What the code does.** It runs the maintenance and checks that the state is the same as before.

# COMMAND ----------

before = plain("customers").collect()
spark.sql("""CALL run_compaction(op => 'schedule', table => 'customers',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'customers')").collect()
spark.sql("REFRESH TABLE customers")
assert plain("customers").collect() == before
timeline("customers").show(truncate=False)
print("Checkpoint after compaction:", last_checkpoint("customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC The compaction commit has no checkpoint of its own. `last_checkpoint` looks for the newest commit **with** the key, so it still works. This is a typical mistake in own solutions: reading only the last commit.
# MAGIC
# MAGIC ## Your turn
# MAGIC 1. **Replay.** Create `customers_v2` and fill it from `earliest`. Is the result the same?
# MAGIC 2. **Use a bucket index** for `customers`. What must you decide in advance?
# MAGIC 3. **Use CDC** instead of time travel in `refresh_cities`. Which settings change, and what gets simpler?
# MAGIC 4. **Explain the pipeline aloud in five minutes**: the problem, the tables, the failure cases, the maintenance. Then answer: *"What happens if the job stops between the write to quarantine and the write to customers?"*
# MAGIC
# MAGIC <details><summary>Answer to the last question</summary>
# MAGIC
# MAGIC The changes are read again in the next run, because the checkpoint did not move. `customers` is correct, because the write is an upsert. But `quarantine` has generated keys, so the rejected rows are there **twice**. Fix: give `quarantine` the key `id, pos` and use an upsert.
# MAGIC </details>
# MAGIC
# MAGIC **Next:** `../../10_interview_questions/01_by_topic/01_architecture`
