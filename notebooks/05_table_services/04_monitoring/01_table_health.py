# Databricks notebook source
# MAGIC %md
# MAGIC # Table health
# MAGIC **Goal:** find out from numbers why a table is slow or too big, and choose the right service.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A table with problems
# MAGIC **Concept.** You inherit a table and somebody says "it is slow". Do not guess. Look at the timeline, the files and the settings, in this order.
# MAGIC
# MAGIC **What the code does.** It builds a merge-on-read table with three partitions, small files, many logs and no compaction. Somebody has switched off inline compaction and never scheduled a job for it. This happens often.
# MAGIC
# MAGIC The option is given with each DataFrame write here. A SQL `SET hoodie...` applies to SQL statements only, not to DataFrame writes. That is another common surprise. For both, use the session setting with the prefix `spark.hoodie.` (from version 1.2).

# COMMAND ----------

fresh_db("health")
spark.sql("""CREATE TABLE events (id BIGINT, qty INT, ts BIGINT, day STRING) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts') PARTITIONED BY (day)""")
def rows(n, ts, where="true"):
    return spark.range(n).where(where).selectExpr("id", f"{ts} AS qty", f"{ts}L AS ts", "concat('d', id % 3) AS day")
write_hudi(rows(30_000, 1), "events", operation="bulk_insert", hoodie__bulkinsert__shuffle__parallelism=12,
           hoodie__bulkinsert__sort__mode="NONE")
for i in range(2, 7):
    write_hudi(rows(30_000, i, "id % 3 = 2 AND id % 30 < 15"), "events", hoodie__compact__inline="false")
print("Ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The timeline: what happened, and what is stuck?
# MAGIC **Concept.** Look for these signs:
# MAGIC - `REQUESTED` or `INFLIGHT` entries that are old: a failed write, or a table service that never ran.
# MAGIC - No `commit` between many `deltacommit` entries: no compaction.
# MAGIC - No `clean`: storage grows.
# MAGIC - Many `rollback` entries: writers crash or conflict.

# COMMAND ----------

timeline("events").groupBy("action", "state").count().show()
spark.sql("CALL show_commits(table => 'events', limit => 3)").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The files: where are the logs and the small files?
# MAGIC **Concept.** Two numbers per partition explain most read problems:
# MAGIC - **Logs per file group**: more logs mean more merging. Answer: compaction.
# MAGIC - **Average base file size**: far below 100 MB means too many files. Answer: clustering or better file sizing.
# MAGIC
# MAGIC **What the code does.** It builds a small report from the files of the **latest** slice of each file group.

# COMMAND ----------

def file_report(table):
    files = data_files(table)
    newest = files.groupBy("partition", "file_group").agg(F.max(F.when(F.col("kind") == "base", F.col("instant"))).alias("slice"))
    f = files.join(newest, ["partition", "file_group"]).where("slice IS NULL OR instant >= slice")
    is_log = F.col("kind").startswith("log")
    return (f.groupBy("partition").agg(
                F.countDistinct("file_group").alias("file_groups"),
                F.round(F.avg(F.when(~is_log, F.col("bytes"))) / 1024).alias("avg_base_kb"),
                F.count(F.when(is_log, 1)).alias("logs"),
                F.round(F.coalesce(F.sum(F.when(is_log, F.col("bytes"))), F.lit(0)) / 1024).alias("log_kb"))
             .withColumn("logs_per_group", F.round(F.col("logs") / F.col("file_groups"), 1)).orderBy("partition"))
file_report("events").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Only partition `d2` receives updates, and all its file groups have five logs. All partitions have small files.
# MAGIC
# MAGIC `file_report` reads a local folder, which is fine for the lab. On cloud storage, use Hudi's own procedures, as in the next cell.
# MAGIC
# MAGIC ## 4. Built-in procedures
# MAGIC | Procedure | Shows |
# MAGIC |---|---|
# MAGIC | `show_commits`, `show_commit_files` | Records and bytes per commit |
# MAGIC | `show_fsview_all` | File slices: base size, number of logs, log size |
# MAGIC | `stats_file_sizes` | Percentiles of file sizes per commit |
# MAGIC | `stats_wa` | Write amplification: records written / records changed |
# MAGIC | `show_compaction`, `show_clustering`, `show_cleans` | State of the services |
# MAGIC | `show_table_properties` | The stored configuration |
# MAGIC
# MAGIC **What the code does.** It asks Hudi for the file slices of one partition level (`'*/'`).

# COMMAND ----------

(spark.sql("CALL show_fsview_all(table => 'events', path_regex => '*/')")
      .orderBy("partition").show(20, truncate=40))

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It shows the file sizes per commit.

# COMMAND ----------

spark.sql("CALL stats_file_sizes(table => 'events')").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Write amplification on copy-on-write
# MAGIC **Concept.** On copy-on-write, one changed record rewrites its whole file. **Write amplification** = records written / records changed. A high value means: use merge-on-read, use partitions that match the updates, or make batches larger.
# MAGIC
# MAGIC **What the code does.** It changes 5 of 20,000 rows and asks for the statistics.

# COMMAND ----------

spark.sql("""CREATE TABLE cow_events (id BIGINT, qty INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
write_hudi(spark.range(20_000).selectExpr("id", "1 AS qty", "1L AS ts"), "cow_events")
write_hudi(spark.range(5).selectExpr("id", "2 AS qty", "2L AS ts"), "cow_events")
spark.sql("CALL stats_wa(table => 'cow_events')").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The second commit wrote 20,000 records to change 5: a factor of 4,000.
# MAGIC
# MAGIC ## 6. Repair and check again
# MAGIC **Concept.** Compact first, then cluster, then clean. This order makes each step easy to check.
# MAGIC
# MAGIC **What the code does.** It runs the three services and prints the report again.

# COMMAND ----------

spark.sql("""CALL run_compaction(op => 'schedule', table => 'events',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'events')").collect()
spark.sql("CALL run_clustering(table => 'events', order => 'id')").collect()
spark.sql("""CALL run_clean(table => 'events', clean_policy => 'KEEP_LATEST_FILE_VERSIONS',
             file_versions_retained => 1)""").collect()
spark.sql("REFRESH TABLE events")
file_report("events").show()
print("Rows:", spark.table("events").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## A checklist for alerts
# MAGIC | Metric | Warn when | Action |
# MAGIC |---|---|---|
# MAGIC | Logs per file group | Above 10 | Compaction more often |
# MAGIC | Oldest pending compaction or clustering | Older than one hour | Look for failed runs |
# MAGIC | Average base file size | Below 50 MB on a large table | Clustering, file sizing |
# MAGIC | Commits per hour × retention | Shorter than the longest query | Longer cleaner retention |
# MAGIC | Rollbacks per day | More than a few | Conflicts or crashes of writers |
# MAGIC | Commit duration | Suddenly longer | Index lookup, small batch into many files, inline services |
# MAGIC
# MAGIC The limits are starting points. Adjust them to your tables. Hudi can also send metrics to Prometheus, Datadog, JMX and others with `hoodie.metrics.on=true`.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Look at the timeline first, then at files, then at settings.
# MAGIC 2. Many logs: compaction. Small files or bad layout: clustering. Too much storage: cleaning and savepoints.
# MAGIC 3. Write amplification tells you when copy-on-write is the wrong type.
# MAGIC
# MAGIC **Next:** `../../06_versions/01_table_versions/01_versions_and_upgrades`
