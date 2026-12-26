# Databricks notebook source
# MAGIC %md
# MAGIC # Concurrency 2: non-blocking control
# MAGIC **Goal:** explain how two writers can update the same record at the same time without a failure, and the limits.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The idea
# MAGIC **Concept.** On a merge-on-read table, an update only **adds** a log file. Two writers can add two log files to the same file group. No one overwrites the other. The conflict is solved later, by key and ordering field, in the reader and in compaction. This is **NBCC**: `NON_BLOCKING_CONCURRENCY_CONTROL`.
# MAGIC
# MAGIC It became possible in 1.0 through three changes: each instant has a completion time, log files carry the instant of their own writer, and clocks are synchronised.
# MAGIC
# MAGIC | Requirement | Why |
# MAGIC |---|---|
# MAGIC | Merge-on-read | Only logs can be appended |
# MAGIC | Bucket index (simple or partition-level) | All writers must choose the same file group for a **new** key, without asking each other |
# MAGIC | Lock provider | Still needed for a moment, to write the commit |
# MAGIC
# MAGIC ## 2. The same race as before
# MAGIC **What the code does.** Two writers update the same two records at the same time. With optimistic control, one of them would fail.

# COMMAND ----------

import threading
fresh_db("nbcc")
bucket = {"hoodie.index.type": "BUCKET", "hoodie.bucket.index.num.buckets": "2"}
spark.sql("""CREATE TABLE stock (id INT, qty INT, writer STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts',
               'hoodie.index.type' = 'BUCKET', 'hoodie.bucket.index.num.buckets' = '2')""")
write_hudi(spark.sql("SELECT id, 10 AS qty, 'load' AS writer, 1L AS ts FROM VALUES (1), (2) AS v(id)"), "stock",
           hoodie__index__type="BUCKET", hoodie__bucket__index__num__buckets=2)

NBCC = {**bucket, "hoodie.table.name": "stock",
        "hoodie.write.concurrency.mode": "NON_BLOCKING_CONCURRENCY_CONTROL",
        "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
        "hoodie.clean.failed.writes.policy": "LAZY"}
path, result = table_dir("stock"), {}

def work(name, qty, ts):
    try:
        (spark.sql(f"SELECT id, {qty} AS qty, '{name}' AS writer, {ts}L AS ts FROM VALUES (1), (2) AS v(id)")
            .write.format("hudi").options(**NBCC).mode("append").save(path))
        result[name] = "committed"
    except Exception as e:
        result[name] = "FAILED: " + str(e)[:200]

threads = [threading.Thread(target=work, args=a) for a in (("A", 20, 5), ("B", 30, 6))]
[t.start() for t in threads]; [t.join() for t in threads]
print(result)
spark.sql("REFRESH TABLE stock")
plain("stock").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Both committed, and **B wins because its `ts` is higher**, not because of the order of the commits. So NBCC makes sense only with a good ordering field.
# MAGIC
# MAGIC **What the code does.** It shows the overlapping instants and the two log files per file group.

# COMMAND ----------

timeline("stock").show(truncate=False)
data_files("stock").select("file_group", "instant", "kind").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The limits
# MAGIC | Limit | Consequence |
# MAGIC |---|---|
# MAGIC | Merge-on-read only | Not for copy-on-write tables |
# MAGIC | Bucket index only | You must choose the number of buckets |
# MAGIC | Clustering is not covered | The docs say to use OCC between ingestion and clustering |
# MAGIC | Compaction is needed | More logs per file group, slower reads |
# MAGIC | "Last write wins" by ordering field | No help if both writers must **add** to a value, such as `qty = qty - 1` |
# MAGIC
# MAGIC The last point is important in interviews. NBCC avoids *failures*. It does not give you serializable read-modify-write transactions. Two writers that each read 10 and write 9 end at 9, not at 8.
# MAGIC
# MAGIC **Status.** The Flink SQL part of the docs labels NBCC as experimental. Test it with your engine and version before you promise it.
# MAGIC
# MAGIC ## OCC or NBCC?
# MAGIC | Situation | Choice |
# MAGIC |---|---|
# MAGIC | Writers on different partitions | OCC |
# MAGIC | Two streams into the same records, different sources | NBCC |
# MAGIC | Stream plus occasional backfill of the same data | NBCC, or pause the stream |
# MAGIC | Read-modify-write logic | OCC with retry |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. NBCC: both writers append logs, and the merge decides by ordering field.
# MAGIC 2. Needs merge-on-read **and** a bucket index. Clustering is excluded.
# MAGIC 3. It removes conflicts, not logical races.
# MAGIC
# MAGIC **Next:** `../05_streaming/01_structured_streaming`
