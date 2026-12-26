# Databricks notebook source
# MAGIC %md
# MAGIC # Scenario questions: troubleshooting
# MAGIC **How to answer**
# MAGIC 1. Name the two or three most likely causes.
# MAGIC 2. Say how you **check** each, with a concrete command.
# MAGIC 3. Give the quick fix, and then the permanent fix.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Every fifth write of the job is four times slower. Why?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Most likely:** inline compaction. A Spark batch writer on a merge-on-read table compacts after 5 delta commits by default.
# MAGIC
# MAGIC **Check:** `timeline`: is there a `commit` after every fifth `deltacommit`?
# MAGIC
# MAGIC **Quick fix:** a higher number of delta commits. **Permanent fix:** `hoodie.compact.inline=false` and a separate compaction job with an alert.
# MAGIC
# MAGIC **Other causes with a pattern:** inline clustering (default every 4 commits when enabled), or compaction of the metadata table.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. A dashboard shows old values for some customers, and the job log shows successful updates.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Causes**
# MAGIC 1. The dashboard uses the **read-optimized** view (in Hive or Glue often the table with `_ro`) and compaction is late. Compare with the `_rt` table or a snapshot query.
# MAGIC 2. The update **lost** against the stored row, because its ordering value was lower. Check `ts` of both.
# MAGIC 3. The record exists **twice** in different partitions. Group by key, and look at `_hoodie_partition_path`.
# MAGIC 4. The reader has an old file listing: `REFRESH TABLE`.
# MAGIC 5. If it reads through XTable: the last sync is old.
# MAGIC
# MAGIC **Fix:** according to the cause. For 1, tell the users which table is fresh, and compact more often.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Duplicates appeared in a table with a record key.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Check first where the copies are:**
# MAGIC ```sql
# MAGIC SELECT id, count(*), collect_set(_hoodie_partition_path), collect_set(_hoodie_file_name), collect_set(_hoodie_commit_time)
# MAGIC FROM t GROUP BY id HAVING count(*) > 1
# MAGIC ```
# MAGIC | Finding | Cause | Permanent fix |
# MAGIC |---|---|---|
# MAGIC | Different partitions | Non-global index, partition value changed | Stable partition column, or a global index |
# MAGIC | Same partition, different commits | `insert` or `bulk_insert` was used, or SQL `INSERT INTO` | Use `upsert` |
# MAGIC | Same partition, same commit | `bulk_insert` with duplicates in the source | Deduplicate before |
# MAGIC | Two writers, same moment | Both inserted the same new key with `insert` | `upsert` with optimistic control |
# MAGIC
# MAGIC **Repair:** take a savepoint. Read the best version per key, and rewrite the affected partitions with `insert_overwrite`. Do **not** use a simple `DELETE` or `UPDATE` by key to repair: in the lab, it changed only one of the copies.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Jobs fail with `HoodieWriteConflictException` several times per day.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Understand:** two writers changed the same file group. **Check** which jobs, and which partitions they touch (`show_commits`, times on the timeline).
# MAGIC
# MAGIC **Options, simplest first**
# MAGIC 1. Do they need to overlap? Change the schedule, or split by partition.
# MAGIC 2. Is one of them **clustering**? Cluster only quiet partitions.
# MAGIC 3. Shorter transactions: smaller batches.
# MAGIC 4. Retries: `hoodie.write.num.retries.on.conflict.failures`.
# MAGIC 5. If both must write to the same records all the time: merge-on-read, bucket index and non-blocking concurrency.
# MAGIC
# MAGIC **Do not** switch off the check. The conflict is real, and data would be lost.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Snapshot queries became slower every week. The amount of data is stable.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Causes and checks**
# MAGIC 1. **Logs grow:** compaction does not run or fails. Look for old `requested` or `inflight` compactions, and logs per file group in `show_fsview_all`.
# MAGIC 2. **Small files grow:** `stats_file_sizes`. New partitions or `bulk_insert` with too much parallelism.
# MAGIC 3. **Layout gets worse:** new data is not clustered, so files are not skipped. Compare files read with last month.
# MAGIC 4. **The timeline is long:** archival is blocked, for example by an old pending action.
# MAGIC
# MAGIC **Quick fix:** run the missing service once. **Permanent fix:** an alert on the four numbers.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. A query fails with "file not found" after 40 minutes.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Cause:** the cleaner removed a file slice that the query still reads. With frequent commits, "keep 10 commits" can be a few minutes.
# MAGIC
# MAGIC **Check:** find a `clean` on the timeline that ran during the query, and compare with the commit rate.
# MAGIC
# MAGIC **Fix:** `KEEP_LATEST_BY_HOURS`, with more hours than the longest query. Also ask why the query needs 40 minutes.
# MAGIC
# MAGIC **The same happens** to Delta readers of an XTable copy, because the Hudi cleaner does not know them.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. After an upgrade of one job, all other readers fail with an unknown table version.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Cause:** automatic table upgrade. The first write with the new library changed the table version.
# MAGIC
# MAGIC **Now:** stop the upgraded job. Either upgrade the readers quickly, or **downgrade** the table: `CALL downgrade_table(table => 't', to_version => 'EIGHT')` with the new library, and test on a copy first.
# MAGIC
# MAGIC **Later:** `hoodie.write.auto.upgrade=false` as a standard, fixed library versions in all jobs, and the order: library first, table last.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `../04_practice/01_trap_questions`
