# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: reads and table services
# MAGIC Say your answer aloud, then compare with the next cell.
# MAGIC
# MAGIC Related notebooks: `04_reads` and `05_table_services`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Compaction and clustering: what is the difference?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Compaction** merges log files into a new base file **inside one file group**. It exists only for merge-on-read. The keys stay in their group. It makes snapshot reads faster.
# MAGIC - **Clustering** rewrites data into **new file groups**: joins small files and sorts. It works for both table types. It makes filters faster.
# MAGIC
# MAGIC **The trap for Delta people:** in Delta, "compaction" means joining small files (`OPTIMIZE`). In Hudi this is clustering.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. What does the cleaner do, and what depends on its settings?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It deletes old file slices. By default it runs after each commit and keeps what the last **10 commits** need.
# MAGIC
# MAGIC It limits: time travel, incremental and CDC reads, restore, and long queries.
# MAGIC
# MAGIC **Example:** with one commit per minute, 10 commits are 10 minutes. A 30-minute query can fail with "file not found". Use `KEEP_LATEST_BY_HOURS` for frequent commits.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. What is archival? Does it free storage?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Archival moves old instants from the active timeline to `.hoodie/timeline/history`, so that loading the timeline stays fast. It deletes **no data files**, so it frees almost nothing. Data files are deleted by the cleaner.
# MAGIC
# MAGIC **Rule:** the minimum number of commits kept on the active timeline must be larger than the number kept by the cleaner.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. How would you schedule compaction for a table with commits every 2 minutes?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. **Not inline.** Spark batch writers compact inline after 5 delta commits by default, so here one write in five would be slow. Set `hoodie.compact.inline=false`.
# MAGIC 2. Run it **async in the streaming job**, or better in a **separate job** when the table is large, with its own resources and a lock provider.
# MAGIC 3. Trigger by commits **or** time, for example every 30 commits or one hour.
# MAGIC 4. If not everything can be finished, choose a strategy: largest logs first, or newest partitions first.
# MAGIC 5. **Alert** on the age of the oldest pending compaction and on logs per file group.
# MAGIC
# MAGIC **Trade-off to say:** more compaction means better reads and fresher read-optimized queries, and more write cost.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Incremental query or CDC query?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Incremental, latest state:** always available. Each changed record once, newest values, **no hard deletes**. Good for copying state to the next table.
# MAGIC - **CDC:** must be enabled first. Every change with operation, before and after. Good for deletes, audit, type 2 dimensions, and adding differences to aggregates.
# MAGIC
# MAGIC **Cost:** CDC writes extra files. The supplemental logging mode chooses between cheap writes and cheap reads.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. A consumer was down for three days. What happens to its incremental read?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** If the cleaner has already removed slices of its start commit, the normal incremental read is not possible. Then:
# MAGIC - For **latest state**: allow the fallback to a full scan (`hoodie.datasource.read.incr.fallback.fulltablescan.enable`), or load the target again.
# MAGIC - For **CDC**: the changes are gone. Reload the target and start again from now.
# MAGIC
# MAGIC **Prevent it:** set the retention to the longest planned outage, and alert when a consumer falls behind.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. What is a savepoint, and what does a restore do?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A **savepoint** protects the files of one commit from the cleaner. A **restore** takes the table back to it and **removes all later commits**.
# MAGIC
# MAGIC **Compare with Delta:** `RESTORE` in Delta adds a new commit, so you can go forward again. In Hudi you cannot.
# MAGIC
# MAGIC **Before a restore:** stop all writers, and tell the owners of incremental consumers. They have already read commits that will no longer exist.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. Storage grows every day, but the number of rows is constant. What do you check?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** In this order:
# MAGIC 1. Does the cleaner run? Look for `clean` on the timeline.
# MAGIC 2. **Savepoints:** is there an old one?
# MAGIC 3. **Pending** compaction or clustering: they block cleaning of their slices.
# MAGIC 4. **Failed writes** that are still inflight, with the `LAZY` policy.
# MAGIC 5. Retention: is the policy right for the commit rate?
# MAGIC 6. Merge-on-read without compaction: logs grow, and only a new slice makes the old one removable.
# MAGIC 7. Bucket versioning in cloud storage: deleted files may still cost money there.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. You need fast filters on `customer_id` and on `event_time`. What do you do?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. Partition by day only if a day is large (several GB) and most queries filter on time.
# MAGIC 2. **Cluster** the older partitions with Z-order or Hilbert on both columns. For columns with different types, use the `sample` method for the curve. In the lab, the default `direct` method let one column win completely.
# MAGIC 3. Keep `column_stats` on, so files can be skipped.
# MAGIC 4. For point lookups by `customer_id`, consider a secondary index.
# MAGIC 5. **Measure** the number of files read before and after.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `05_versions_and_databricks`
