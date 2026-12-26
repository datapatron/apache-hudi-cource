# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental queries
# MAGIC **Goal:** read only what changed since the last run, and know the three gaps: hard deletes, cleaned history and long-running commits.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The idea
# MAGIC **Concept.** This was the original purpose of Hudi: a pipeline step that reads **only the changed records** of the step before, instead of a full partition.
# MAGIC
# MAGIC Every record stores `_hoodie_commit_time`. An incremental query uses the timeline to find the commits in the range, reads only the files of these commits, and returns only the records written in them.
# MAGIC
# MAGIC It returns the **latest state**: a record that changed three times in the range appears **once**, with its last values.
# MAGIC
# MAGIC **What the code does.** It creates orders in three commits: insert, update, and update again plus a new row.

# COMMAND ----------

fresh_db("inc")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE orders (id INT, status STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO orders VALUES (1, 'created', 1), (2, 'created', 1), (3, 'created', 1)")
spark.sql("INSERT INTO orders VALUES (1, 'paid', 2)")
spark.sql("INSERT INTO orders VALUES (1, 'shipped', 3), (4, 'created', 3)")
timeline("orders").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read changes with SQL
# MAGIC **Concept.** `hudi_table_changes(table, query_type, start [, end])`. The query type is `latest_state` or `cdc`. The start can be `'earliest'`.
# MAGIC
# MAGIC **The boundaries are completion times** (from table version 8, Hudi 1.0). The start is exclusive and the end is inclusive. So you can save the last completion time you read, and pass it as the next start.
# MAGIC
# MAGIC **What the code does.** It reads everything after the first commit. Order 1 changed twice but appears once.

# COMMAND ----------

done = [r["completed_time"] for r in timeline("orders").collect()]
changes = spark.sql(f"SELECT * FROM hudi_table_changes('inc.orders', 'latest_state', '{done[0]}')")
plain(changes).show()

print("Only the second commit:")
plain(spark.sql(f"SELECT * FROM hudi_table_changes('inc.orders', 'latest_state', '{done[0]}', '{done[1]}')")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Why completion time?** Writer A starts at 10:00 and finishes at 10:20. Writer B starts at 10:05 and finishes at 10:06. A reader at 10:10 sees B. If it saved the *start* time of B (10:05), it would later skip A (10:00) for ever. With completion times, A (10:20) comes after B (10:06), so nothing is lost. Before Hudi 1.0, this was a real gap that had to be handled with care.
# MAGIC
# MAGIC ## 3. The same with DataFrames
# MAGIC **Concept.** This is the form for a scheduled job. The option names say `instanttime`, but on table version 8 and later the values are completion times.

# COMMAND ----------

increment = (spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental")
             .option("hoodie.datasource.read.begin.instanttime", done[1]).load(table_dir("orders")))
increment.select("_hoodie_commit_time", "id", "status").orderBy("id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. A pipeline step with a checkpoint
# MAGIC **Concept.** The complete pattern has four parts:
# MAGIC
# MAGIC 1. Read the saved checkpoint.
# MAGIC 2. Decide the end point **before** reading, so that data arriving during the job goes to the next run.
# MAGIC 3. Upsert the changes into the target. An upsert is **idempotent**: if the job runs twice, the result is the same.
# MAGIC 4. Save the checkpoint **after** the write.
# MAGIC
# MAGIC If the job fails between 3 and 4, the next run reads the same range again. This is safe only because the write is an upsert.
# MAGIC
# MAGIC **What the code does.** It runs the step twice: first for all data, then only for a new change.

# COMMAND ----------

spark.sql("""CREATE TABLE silver_orders (id INT, status STRING, is_open BOOLEAN, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
checkpoint = {"orders": "earliest"}     # in production: a small table or a file

def run_step():
    start = checkpoint["orders"]
    end = timeline("orders").where("state = 'COMPLETED'").agg(F.max("completed_time")).first()[0]
    if end == start:
        return print("Nothing new")
    batch = spark.sql(f"SELECT * FROM hudi_table_changes('inc.orders', 'latest_state', '{start}', '{end}')")
    result = batch.select("id", "status", (F.col("status") != "shipped").alias("is_open"), "ts")
    print(f"{result.count()} changed rows, start = {start}")
    write_hudi(result, "silver_orders")
    checkpoint["orders"] = end

run_step()
spark.sql("INSERT INTO orders VALUES (2, 'shipped', 7)")
run_step()
run_step()
plain("silver_orders").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Structured Streaming with `readStream.format("hudi")` does this bookkeeping for you. See `03_writes/05_streaming`.
# MAGIC
# MAGIC ## 5. Gap one: hard deletes are not visible
# MAGIC **Concept.** `latest_state` returns records that exist. A hard-deleted record does not exist, so the downstream table never learns about it.
# MAGIC
# MAGIC **Solutions:** soft delete with a flag, or the CDC query in the next notebook.
# MAGIC
# MAGIC **What the code does.** It deletes order 3 and runs the step again.

# COMMAND ----------

spark.sql("DELETE FROM orders WHERE id = 3")
run_step()
print("Source:")
plain("orders").show()
print("Target still has order 3:")
plain("silver_orders").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Gap two: the history may be cleaned
# MAGIC **Concept.** If a consumer is slower than the cleaner, the files of its start commit may be gone. Decide in advance what happens:
# MAGIC
# MAGIC - Keep enough history: `hoodie.clean.commits.retained` must cover the **longest expected outage** of a consumer.
# MAGIC - Or allow a full scan as a fallback: `hoodie.datasource.read.incr.fallback.fulltablescan.enable=true`. The read is slower. It compares `_hoodie_commit_time` in the current data.
# MAGIC
# MAGIC This is the same trap as a Delta change data feed after `VACUUM`.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta Change Data Feed | Hudi incremental query |
# MAGIC |---|---|---|
# MAGIC | Must be enabled | Yes, before the changes happen | No, `latest_state` always works |
# MAGIC | Result | Every change, with before and after | Latest state per key. All changes only with CDC |
# MAGIC | Deletes | Yes | Only with CDC |
# MAGIC | Position | Version number | Completion time |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. An incremental query returns each changed record once, with its latest values.
# MAGIC 2. Save the completion time, and write with an upsert.
# MAGIC 3. Hard deletes are not in `latest_state`, and history ends where the cleaner has been.
# MAGIC
# MAGIC **Next:** `02_cdc`
