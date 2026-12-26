# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: architecture
# MAGIC Each question has its answer in the **next cell**. Say your answer aloud first, then compare.
# MAGIC
# MAGIC A strong answer has three parts: the **mechanism**, the **trade-off**, and one **example**.
# MAGIC
# MAGIC Related notebooks: `01_foundations`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What is Apache Hudi? Explain it to someone who knows Delta Lake.
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Hudi is an open table format like Delta: Parquet files plus a transaction log, with ACID commits, time travel and upserts. The difference is the starting point. Hudi was built at Uber for **frequent upserts and incremental pipelines**. So three things are part of the core:
# MAGIC
# MAGIC 1. A **record key**: every record has an identity.
# MAGIC 2. **Indexes** that find the file of a key, so an upsert does not need to join against the table.
# MAGIC 3. **Table services** (compaction, clustering, cleaning) that belong to the writer platform.
# MAGIC
# MAGIC **Trade-off:** more decisions and more operations work than Delta. If data is only appended, you pay for this without a benefit.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. What is the timeline, and how is it different from the Delta log?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The **timeline** is the list of all actions on the table, in `.hoodie/timeline`. Each action (an *instant*) has a time, a type such as `commit`, `deltacommit`, `clean` or `compaction`, and a state: **requested, inflight, completed**.
# MAGIC
# MAGIC **Differences from the Delta log:**
# MAGIC - Delta writes only completed commits. Hudi also shows planned and running work, so a table service can be planned by one process and run by another.
# MAGIC - Delta uses numbers 0, 1, 2. Hudi uses timestamps.
# MAGIC - Delta replays `add` and `remove` actions to get the file list. Hudi gets it from file names and the **metadata table**.
# MAGIC
# MAGIC **Follow-up: what does a reader do with an inflight commit?** It ignores it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Explain file group and file slice.
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - A **file group** is a fixed home for a set of records in one partition. It has a `fileId` that never changes with updates. A key stays in its file group until clustering, or until the record moves to another partition.
# MAGIC - A **file slice** is one version of a file group: one base file (Parquet) plus the log files written after it.
# MAGIC
# MAGIC **Why it matters:** because a key is always in the same file group, an update only needs to find that group. And compaction can work inside one group without looking at others.
# MAGIC
# MAGIC **Compare:** in Delta, an update moves the row to any new file. There is no stable home.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Copy-on-write or merge-on-read: how do you decide?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | | Copy-on-write | Merge-on-read |
# MAGIC |---|---|---|
# MAGIC | An update | Rewrites the base file | Appends to a log file |
# MAGIC | Write cost | High | Low |
# MAGIC | Read cost | Low, pure Parquet | Merge at read time, until compaction |
# MAGIC | Operations | Simple | Compaction must work well |
# MAGIC
# MAGIC **Decide with the write pattern.** Few updates or a daily batch: copy-on-write. Updates every few minutes that touch many files: merge-on-read.
# MAGIC
# MAGIC **Example:** 1 million updates, spread over 5,000 files of 120 MB. Copy-on-write rewrites about 600 GB. Merge-on-read writes roughly the size of the changes.
# MAGIC
# MAGIC **Compare:** Delta makes the same choice with deletion vectors, but per table property, and the reader has less to merge: positions only, not values.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Name the query types and what each returns on a merge-on-read table.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Snapshot:** the newest state. Base files merged with logs.
# MAGIC - **Read optimized:** base files only. Fast, and as old as the last compaction of each file group.
# MAGIC - **Incremental, latest state:** records changed in a time range, each once.
# MAGIC - **Incremental, CDC:** every change with before and after.
# MAGIC - **Time travel:** the snapshot at an earlier instant.
# MAGIC
# MAGIC **The trap:** a read-optimized query is **not** one consistent older version. Each file group was compacted at its own time, so different groups can show different points in time.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Requested time and completion time: why does Hudi need both?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The **requested time** orders the start of actions and gives the files their names. The **completion time**, new in the 1.0 timeline, says when the result became visible.
# MAGIC
# MAGIC **The problem it solves:** writer A starts at 10:00 and ends at 10:20. Writer B runs from 10:05 to 10:06. An incremental reader at 10:10 saves "10:05" as its position. With start times only, it never sees A. With completion times, A (10:20) is after B (10:06), so nothing is lost.
# MAGIC
# MAGIC It also makes non-blocking concurrency possible: log files are ordered by completion time.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. What is in the metadata table?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It is an internal merge-on-read Hudi table in `.hoodie/metadata`, stored as HFiles for fast key lookup. Its partitions are:
# MAGIC
# MAGIC - `files`: file listing per partition, so no slow listing on object storage
# MAGIC - `column_stats` and `partition_stats`: min, max, null counts for skipping
# MAGIC - `record_index`: key to file group
# MAGIC - `secondary_index_*`, `expr_index_*`, `bloom_filters`: optional
# MAGIC
# MAGIC It is updated in the **same commit** as the data.
# MAGIC
# MAGIC **Trade-off:** each index makes writes slower. Turn on what your queries use.
# MAGIC
# MAGIC **Compare:** Delta stores file statistics in the log itself. It has no record-level index.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. What happens when a writer crashes in the middle of a commit?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. The instant stays `inflight`, and some files are already on storage. Readers ignore them, because there is no completed instant.
# MAGIC 2. **One writer (EAGER policy):** the next write finds the failed instant and rolls it back: it deletes the files and writes a `rollback` action.
# MAGIC 3. **Several writers (LAZY policy):** the other writer may still be alive. So each writer sends a **heartbeat**. The cleaner rolls back only those whose heartbeat has stopped.
# MAGIC
# MAGIC **Marker files** list the files that a write creates, so the rollback knows what to delete without listing the table.
# MAGIC
# MAGIC **Compare:** in Delta, orphan files stay until `VACUUM`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. Does Hudi write in place?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** No. Files on object storage are immutable. "Update in place" is only the *logical* view: the file **group** stays, and Hudi adds a new **slice** (copy-on-write) or a new log file (merge-on-read). Old slices stay until the cleaner removes them, which is why time travel works.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `02_keys_and_indexes`
