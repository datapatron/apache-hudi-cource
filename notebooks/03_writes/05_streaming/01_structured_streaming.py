# Databricks notebook source
# MAGIC %md
# MAGIC # Structured Streaming with Hudi
# MAGIC **Goal:** use Hudi as a streaming source and sink, and run upserts with `foreachBatch` semantics.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Source and sink
# MAGIC **Concept.** Hudi works on both sides of a stream:
# MAGIC
# MAGIC - **Source:** each new commit is a micro-batch. It is an incremental query with a checkpoint.
# MAGIC - **Sink:** each micro-batch is an **upsert** by default. In Delta, the sink can only append (or replace), and upserts need `foreachBatch` with `MERGE`.
# MAGIC
# MAGIC **What the code does.** It creates a source table with orders.

# COMMAND ----------

fresh_db("stream")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE orders_raw (id INT, status STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO orders_raw VALUES (1, 'created', 1), (2, 'created', 1), (3, 'created', 1)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run the stream
# MAGIC **Concept.** The trigger `availableNow` processes everything that is there and stops. That is a cheap pattern: run a "stream" every hour as a job.
# MAGIC
# MAGIC The sink path becomes a Hudi table. For a merge-on-read sink, compaction runs **asynchronously inside the streaming job** by default (`hoodie.datasource.compaction.async.enable = true`).
# MAGIC
# MAGIC **What the code does.** It starts the stream, waits and reads the result.

# COMMAND ----------

sink = f"{WAREHOUSE}/stream.db/orders_clean"
checkpoint = f"{LAB_DIR}/checkpoints/orders_clean_{int(time.time())}"
meta = ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"]

def run_stream():
    query = (spark.readStream.format("hudi").load(table_dir("orders_raw")).drop(*meta)
        .withColumn("status", F.upper("status"))
        .writeStream.format("hudi")
        .option("hoodie.table.name", "orders_clean")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.table.ordering.fields", "ts")
        .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
        .option("checkpointLocation", checkpoint)
        .outputMode("append").trigger(availableNow=True).start(sink))
    query.awaitTermination(180)
    if query.exception():
        raise query.exception()

run_stream()
plain(spark.read.format("hudi").load(sink)).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Only changes are processed
# MAGIC **What the code does.** It changes order 2, adds order 4 and runs the stream again. The checkpoint remembers the last commit, so only two rows are read. In the sink, order 2 is **updated**, without any `MERGE`.

# COMMAND ----------

spark.sql("INSERT INTO orders_raw VALUES (2, 'shipped', 2), (4, 'created', 2)")
run_stream()
result = spark.read.format("hudi").load(sink)
plain(result).show()
result.groupBy("_hoodie_commit_time").count().orderBy("_hoodie_commit_time").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The last table proves it: the second commit wrote only 2 rows.
# MAGIC
# MAGIC ## 4. What about failures?
# MAGIC **Concept.**
# MAGIC - **Exactly once into the sink:** Hudi stores the batch id of the stream in the commit metadata, and skips a batch that was already committed. Upserts with a key are also idempotent by nature.
# MAGIC - **A failed micro-batch:** look at `hoodie.datasource.write.streaming.ignore.failed.batch`. If it is `true`, a failed batch is skipped, which can mean **lost data**. Keep it `false` for important data.
# MAGIC - **Source retention:** if the stream is stopped longer than the cleaner keeps old files, the source cannot serve the old changes in detail. Plan retention for your longest outage.
# MAGIC - **Deletes:** the default stream delivers the *latest state* of changed rows. Hard deletes are **not** visible in it. You need the CDC query for that.
# MAGIC
# MAGIC ## 5. Other ways to stream into Hudi
# MAGIC | Tool | When |
# MAGIC |---|---|
# MAGIC | **Hudi Streamer** | A ready-made Spark job: Kafka, files or database logs to Hudi, with checkpoints, schema registry and table services. No code. |
# MAGIC | **Flink** | Lowest latency. Keeps its index in Flink state or uses the bucket index. |
# MAGIC | **Kafka Connect sink** | You already run Kafka Connect |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The Hudi sink upserts by default.
# MAGIC 2. The Hudi source reads commits incrementally with a checkpoint.
# MAGIC 3. Hard deletes need CDC, and long outages need enough retention.
# MAGIC
# MAGIC **Next:** `../../04_reads/01_time_travel/01_time_travel_savepoint_restore`
