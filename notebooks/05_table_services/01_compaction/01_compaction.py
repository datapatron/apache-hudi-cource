# Databricks notebook source
# MAGIC %md
# MAGIC # Compaction
# MAGIC **Goal:** explain why merge-on-read tables need compaction, run it, and choose when it runs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Table services in one picture
# MAGIC **Concept.** Hudi calls its maintenance jobs **table services**. They are part of the timeline like normal writes.
# MAGIC
# MAGIC | Service | Problem it solves | Timeline action | In Delta |
# MAGIC |---|---|---|---|
# MAGIC | **Compaction** | Many log files make reads slow | `compaction`, then `commit` | `OPTIMIZE` with deletion vectors, `REORG ... PURGE` |
# MAGIC | **Clustering** | Small files, bad data layout | `clustering`, then `replacecommit` | `OPTIMIZE`, `ZORDER`, liquid clustering |
# MAGIC | **Cleaning** | Old file slices use storage | `clean` | `VACUUM` |
# MAGIC | **Archival** | The timeline grows | moves instants to `history` | Log retention |
# MAGIC
# MAGIC **Do not mix up compaction and clustering.** In Delta, "compaction" usually means joining small files. In Hudi, **compaction merges log files into base files, inside one file group**. It never joins file groups. Joining small files is clustering.
# MAGIC
# MAGIC **What the code does.** It creates a merge-on-read table and updates it four times. Automatic compaction is switched off, so that you can do each step by hand.

# COMMAND ----------

fresh_db("compact")
spark.sql("SET hoodie.compact.inline=false")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE meters (id INT, reading INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.range(100_000).selectExpr("CAST(id AS INT) id", "0 AS reading", "1L AS ts").createOrReplaceTempView("start")
spark.sql("INSERT INTO meters SELECT * FROM start")
for i in range(2, 6):
    spark.sql(f"INSERT INTO meters SELECT id, {i} AS reading, {i}L AS ts FROM start WHERE id % 4 = 0")
data_files("meters").select("file_group", "instant", "kind", "bytes").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC One base file and four log files. A snapshot query must merge all of them. A read-optimized query reads only the base file and shows old data.
# MAGIC
# MAGIC **What the code does.** It compares the two query types.

# COMMAND ----------

def average(query_type):
    return (spark.read.format("hudi").option("hoodie.datasource.query.type", query_type)
                 .load(table_dir("meters")).agg(F.avg("reading")).first()[0])
print("Snapshot:", average("snapshot"), "  Read optimized:", average("read_optimized"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Two phases: schedule and run
# MAGIC **Concept.** Compaction has two steps:
# MAGIC
# MAGIC 1. **Schedule:** write a plan to the timeline. It lists which log files to merge in which file group.
# MAGIC 2. **Run:** read base and log files, write new base files, complete the instant.
# MAGIC
# MAGIC **Writers do not wait.** After a plan exists, new updates go to a new file slice with new log files. The run merges only the files in the plan. This is why compaction can run in another job, at the same time as the ingestion.
# MAGIC
# MAGIC **What the code does.** It schedules a plan, writes another update **before** the plan runs, and then runs the plan. The option lowers the threshold of 5 delta commits to 1, so that a plan is always created.

# COMMAND ----------

spark.sql("""CALL run_compaction(op => 'schedule', table => 'meters',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").show(truncate=False)
spark.sql("INSERT INTO meters SELECT id, 99 AS reading, 99L AS ts FROM start WHERE id = 0")   # arrives in between
timeline("meters").show(truncate=False)

spark.sql("CALL run_compaction(op => 'run', table => 'meters')").collect()
spark.sql("REFRESH TABLE meters")
timeline("meters").show(truncate=False)
data_files("meters").select("file_group", "instant", "kind", "bytes").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Read the result:
# MAGIC - The compaction started before the last write and finished after it. On the timeline it ends as a `commit`.
# MAGIC - The new base file has the instant of the **compaction plan**. The late update stays in its own log file and is not lost.
# MAGIC - The old base and log files still exist. The **cleaner** removes them later, not the compaction.
# MAGIC
# MAGIC **What the code does.** It checks that the late update is visible, and compares the query types again.

# COMMAND ----------

spark.sql("SELECT id, reading FROM meters WHERE id IN (0, 4) ORDER BY id").show()
print("Snapshot:", average("snapshot"), "  Read optimized:", average("read_optimized"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. When does compaction run?
# MAGIC **Concept.** Three ways:
# MAGIC
# MAGIC | Mode | How | Good for | Risk |
# MAGIC |---|---|---|---|
# MAGIC | **Inline** | **Default for batch writes** with Spark: after every 5th delta commit, the writer also compacts | Simple batch jobs | Every 5th write is much slower |
# MAGIC | **Async in the same job** | Default for Structured Streaming and Hudi Streamer | One streaming job per table | Shares memory with the ingestion |
# MAGIC | **Separate job** | `HoodieCompactor`, or a scheduled `run_compaction` | Large tables, own cluster | You must schedule and monitor it. Needs a lock setup |
# MAGIC
# MAGIC **The trigger** is `hoodie.compact.inline.max.delta.commits` (default 5), or a time (`...max.delta.seconds`), or a combination.
# MAGIC
# MAGIC **The trap.** The configuration page shows `hoodie.compact.inline = false`. But when a Spark **batch** writer (DataFrame or SQL) writes to a merge-on-read table, it turns inline compaction **on**, if you did not set the option. So "one write in five is slow" is usually not random. If you want a separate compaction job, set the option to `false` yourself, and then do not forget the job.
# MAGIC
# MAGIC **What the code does.** It removes the setting from the first cell, and makes six writes with the defaults.

# COMMAND ----------

spark.sql("RESET hoodie.compact.inline")
spark.sql("""CREATE TABLE auto_meters (id INT, reading INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
for i in range(6):
    spark.sql(f"INSERT INTO auto_meters VALUES (1, {i}, {i})")
timeline("auto_meters").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The `commit` after the fifth `deltacommit` is the automatic compaction. Nobody asked for it.
# MAGIC
# MAGIC ## 4. What is in a plan?
# MAGIC **Concept.** If there is too much to do, the **strategy** chooses the file groups. The default `LogFileSizeBasedCompactionStrategy` takes the groups with the largest logs first, up to a limit of I/O (`hoodie.compaction.target.io`, 500 GB). Other strategies prefer new partitions, because old ones are rarely read.
# MAGIC
# MAGIC **What the code does.** It shows the state of compactions.

# COMMAND ----------

spark.sql("CALL show_compaction(table => 'meters')").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Tune it: write, read or freshness?
# MAGIC | Symptom | Change |
# MAGIC |---|---|
# MAGIC | Snapshot queries are slow, many logs per slice | Compact more often, or give compaction more resources |
# MAGIC | Read-optimized queries are too old | Compact more often. Their freshness **is** the compaction interval |
# MAGIC | Ingestion slows down every few commits | Move compaction out of the writer |
# MAGIC | Compaction rewrites huge files for a few updates | Fewer compactions, smaller files, or partitions that match the updates |
# MAGIC | A plan never finishes | Check failed runs. Pending plans also **block the cleaner and the archival** |
# MAGIC
# MAGIC **Log compaction** is a middle step: it merges small log blocks into a larger log block without rewriting the base file. The metadata table profits most from it.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Compaction merges logs into base files in the same file group. Clustering changes the file layout.
# MAGIC 2. Schedule and run are separate, and writers continue in between.
# MAGIC 3. Spark batch writers compact inline after every 5 delta commits, unless you set `hoodie.compact.inline=false`.
# MAGIC
# MAGIC **Next:** `../02_clustering/01_clustering`
