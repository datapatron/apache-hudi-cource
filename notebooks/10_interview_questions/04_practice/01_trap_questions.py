# Databricks notebook source
# MAGIC %md
# MAGIC # Trap questions
# MAGIC These questions contain a **false or incomplete premise**. The skill is to correct it in one friendly sentence and then answer the useful version.
# MAGIC
# MAGIC **Pattern:** "That is almost right. In fact ... So the useful question is ..."
# MAGIC
# MAGIC Read the question, find the error, then open the next cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Merge-on-read has faster writes, so why not use it for every table?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** the write is only *cheaper now*. Compaction does the rewriting later, and readers pay until then.
# MAGIC
# MAGIC **The useful version:** for tables with few updates, copy-on-write is simpler and cheaper in total. Merge-on-read is worth it when many updates arrive often.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Compaction joins the small files, so how often do you run it?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** in Hudi, compaction merges **logs into base files** of the same file group. The number of file groups stays the same. **Clustering** joins small files.
# MAGIC
# MAGIC **The useful version:** compaction by number of delta commits or time, and clustering for finished partitions.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. The primary key is unique in the table, so we cannot have duplicates, right?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** by default uniqueness is per **partition**, and only `upsert` checks it.
# MAGIC
# MAGIC **The useful version:** no duplicates if you always use `upsert` and the partition value never changes, or if you use a global index.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. We use the optimistic mode, so two jobs can safely update the same rows at the same time?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** optimistic control does not combine the changes. It **detects** the conflict, and one job fails.
# MAGIC
# MAGIC **The useful version:** safe, yes: no wrong data. But one job must repeat its work. If both must succeed, use non-blocking concurrency with a bucket index on merge-on-read.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. How long does archival keep our data?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** archival moves **timeline entries**, not data.
# MAGIC
# MAGIC **The useful version:** the **cleaner** decides how long old versions stay. The newest version stays until you delete it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. To see all deletes, we read the table incrementally. Which start time do you use?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** the normal incremental query (latest state) does **not** return hard deletes.
# MAGIC
# MAGIC **The useful version:** use the CDC query, which must be enabled before the change, or model deletes as soft deletes. The start is the completion time of the last commit you read.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. The read-optimized query gives us the consistent state of one hour ago?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** it reads the base files, and each file group was compacted at its own time. So it is a **mix** of ages.
# MAGIC
# MAGIC **The useful version:** for a consistent older state, use time travel to one instant.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. We have a bloom index, so lookups by UUID are fast?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** random keys are the worst case for it: no key range excludes a file, so every filter must be checked.
# MAGIC
# MAGIC **The useful version:** record index or bucket index for random keys, or time-ordered ids.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. Hudi files are Parquet, so any engine can read the table?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** any engine can read the **files**, but only a Hudi reader knows **which** files are current, and what the logs contain.
# MAGIC
# MAGIC **The useful version:** engines with a Hudi reader can read it, and others need translated metadata (XTable) or an export.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. We restored the table yesterday. Can we go forward again to the version before the restore?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** this is Delta thinking. A Hudi restore **deletes** the later commits and their files.
# MAGIC
# MAGIC **The useful version:** before a restore, copy the current state if you may need it. Or repair with a new commit that writes the old values.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q11. With partial updates, `MERGE` always changes only the columns in `SET`, as in Delta?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** that is the goal, but it depends on the conditions, the table type and the version. In this course's lab (1.2.1, Spark 4.0, merge-on-read), a `WHEN MATCHED AND <condition>` clause with only some columns set the others to **null**.
# MAGIC
# MAGIC **The useful version:** use no condition in the clause, or set all columns, and test your statement on a copy after each upgrade.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q12. Hudi is only for streaming, right?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** streaming is a strength, not a limit. Daily batch jobs with `insert_overwrite` or `upsert` work well.
# MAGIC
# MAGIC **The useful version:** the question is not *streaming or batch*, but *how many existing records change per run*.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q13. We set `hoodie.*` options with `SET` in the session, so our DataFrame jobs use them too?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** `SET hoodie.x` is read by SQL statements. A DataFrame write takes its options from `.option(...)`. In the lab, a DataFrame write ignored `SET hoodie.compact.inline=false` and compacted anyway.
# MAGIC
# MAGIC **The useful version:** pass the options with the write, or store them as table properties where this is possible. From 1.2, a session setting with the prefix `spark.hoodie.` works for both. In the same lab test, `spark.conf.set("spark.hoodie.compact.inline", "false")` stopped the compaction.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `02_coding_challenges`
