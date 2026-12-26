# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: writes and concurrency
# MAGIC Say your answer aloud, then compare with the next cell.
# MAGIC
# MAGIC Related notebooks: `03_writes`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Compare `insert`, `upsert`, `bulk_insert` and `insert_overwrite`.
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | Operation | Index lookup | Duplicates possible | Small-file handling | Use it for |
# MAGIC |---|---|---|---|---|
# MAGIC | `upsert` | Yes | No | Yes | Changes, CDC |
# MAGIC | `insert` | No | Yes | Yes | Append of new data |
# MAGIC | `bulk_insert` | No | Yes | No, sorts instead | First load |
# MAGIC | `insert_overwrite` | No | Within the new data | No | Recalculate whole partitions |
# MAGIC
# MAGIC **Trap:** SQL `INSERT INTO` uses `insert` by default in current versions. A second run of the same batch creates duplicates.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Walk me through an upsert.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. **Precombine:** remove duplicates in the batch with the ordering field.
# MAGIC 2. **Tag:** the index marks each record as an update (with its file group) or as new.
# MAGIC 3. **Plan:** updates go to their file group. Inserts go first to small files, then to new file groups.
# MAGIC 4. **Write:** copy-on-write rewrites the base files. Merge-on-read appends log blocks.
# MAGIC 5. **Commit:** update the metadata table, check for conflicts if there are several writers, and complete the instant.
# MAGIC 6. **After the commit:** cleaning, archival, and inline table services.
# MAGIC
# MAGIC **Where does time go?** Usually step 2 (index) or step 4 (many files touched by few records).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. How does Hudi avoid small files, and what does it cost?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** In step 3 of an upsert, new inserts are **packed into existing small files** (below `hoodie.parquet.small.file.limit`, 100 MB) until these reach the target size (120 MB).
# MAGIC
# MAGIC **Cost:** on copy-on-write, adding 1,000 rows to a 90 MB file rewrites 90 MB. So ingestion gets slower.
# MAGIC
# MAGIC **Alternative:** set the limit to 0 for fast writes, and let **clustering** join files later. You move the cost out of the ingestion path.
# MAGIC
# MAGIC Delta does it the other way round: `OPTIMIZE` or auto compaction after the write.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. What is the difference between a hard and a soft delete?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Hard:** the record disappears from the current state. It is not visible in an incremental *latest state* query, and its ordering value is forgotten, so a late event can bring it back.
# MAGIC
# MAGIC **Soft:** the key stays, and values are null or a flag is set. Consumers see the change, and late events lose.
# MAGIC
# MAGIC **For an erasure request (GDPR):** hard delete, then compaction, then cleaning, and check savepoints and copies. The delete alone does not remove the bytes.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Explain optimistic concurrency control in Hudi. On what level is a conflict?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Several writers work without a lock. At commit time, each takes a **lock** for a moment and compares its files with the commits completed since it started. If the **same file group** was changed by both, the later one fails.
# MAGIC
# MAGIC - **Level: file group, not record.** Two writers on different rows can conflict if the rows are in one file group.
# MAGIC - **Needs:** `OPTIMISTIC_CONCURRENCY_CONTROL`, a lock provider (storage-based, ZooKeeper, DynamoDB, Hive Metastore), and `LAZY` cleaning of failed writes.
# MAGIC - **Weak point:** long jobs lose their work at the end. Retries help only when conflicts are rare.
# MAGIC
# MAGIC **Compare:** Delta on Databricks can resolve some conflicts on **row** level with deletion vectors.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. What is non-blocking concurrency control, and when can you not use it?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Two or more writers write to the **same file group** at the same time. Each appends its own log file. The conflict is solved later, by the merge mode, at read time and in compaction.
# MAGIC
# MAGIC **Requirements:** merge-on-read, and a **bucket index** (simple or partition-level), so that both writers send the same key to the same file group without coordination.
# MAGIC
# MAGIC **Not possible:** copy-on-write, other indexes, and ingestion against clustering. For those, use optimistic control or a schedule.
# MAGIC
# MAGIC **Trade-off:** no writer loses work, but readers and compaction have more to merge, and the ordering field must be good, because it alone decides who wins.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Ingestion and compaction run at the same time. Is that a conflict?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** No. When compaction is **scheduled**, the plan fixes the file slices to compact. From that moment new updates go into a **new** file slice. The compactor works on the old one. This is multi-version control between writer and table service, and it needs no retry.
# MAGIC
# MAGIC But if they are **separate processes**, you need a lock provider, because both schedule and commit on the same timeline.
# MAGIC
# MAGIC **Clustering is different:** it changes file groups. By default, an update to a group in a pending clustering plan **fails**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. How do you make a streaming pipeline into Hudi exactly-once?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Combine three things:
# MAGIC 1. A **replayable source** with a position (Kafka offsets).
# MAGIC 2. An **idempotent write**: upsert with a key and an ordering field. A repeated batch gives the same state.
# MAGIC 3. The position saved **atomically with the data**. Hudi Streamer writes the checkpoint into the commit metadata. With Structured Streaming, Spark keeps its own checkpoint, and the sink recognises a batch id it has already written.
# MAGIC
# MAGIC **Weak point:** with `insert` instead of `upsert`, a repeated batch can create duplicates. Say this before the interviewer does.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. What did you learn about `MERGE INTO` in Hudi that differs from Delta?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. The `ON` condition must use the **record key**. Hudi uses its index and not a general join.
# MAGIC 2. The ordering field still applies: an older source row can lose although the clause matched.
# MAGIC 3. Duplicate source rows are reduced by the ordering field. Delta raises an error.
# MAGIC 4. **Test the clauses.** In this course, with Hudi 1.2.1 on Spark 4.0, overlapping `WHEN MATCHED` conditions left a row of nulls, and a conditional update of only some columns on merge-on-read set the other columns to null. Exclusive conditions with all columns worked.
# MAGIC
# MAGIC Point 4 shows an interviewer that you test, and do not only read docs. Say which version you tested.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `04_reads_and_table_services`
