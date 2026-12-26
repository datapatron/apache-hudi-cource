# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: keys and indexes
# MAGIC Say your answer aloud, then compare with the next cell.
# MAGIC
# MAGIC Related notebooks: `02_keys_and_indexes`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Why does Hudi need a record key?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The key gives a record its identity. Upsert, delete, deduplication, the record index and merging of log files all use it. The full identity is **record key + partition path**.
# MAGIC
# MAGIC If you do not give one, Hudi generates a key per row. That is fine for logs, but a retried batch cannot be deduplicated.
# MAGIC
# MAGIC **How to choose:** the business key that never changes and is never null. If only a combination is unique, use several fields.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Is the record key unique in the whole table?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** By default only **inside a partition**, because the default index looks only in the partition of the incoming record. If an order moves from partition `2026-12-01` to `2026-12-02`, a non-global index does not find the old copy, and the order exists twice.
# MAGIC
# MAGIC **Solutions:**
# MAGIC 1. Partition by a column that never changes, such as the creation date. Best.
# MAGIC 2. A **global** index (global record index, or global simple or bloom), with `...update.partition.path=true`. Hudi then deletes the old copy and inserts the new one.
# MAGIC
# MAGIC **Trade-off:** a global lookup is more expensive. The global record index keeps it reasonable.
# MAGIC
# MAGIC **Also:** `insert` and `bulk_insert` do not check the index at all, so they can create duplicates even inside a partition.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. What does the ordering field do, and what happens without it?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It decides which version of a record wins: the highest value. Hudi uses it three times: to remove duplicates in the batch, to merge with the stored record, and to merge logs at read time and in compaction.
# MAGIC
# MAGIC Without it, the table uses **commit-time ordering**: the last write wins, also when it carries older data.
# MAGIC
# MAGIC **Example:** `delivered (ts 5)` arrives before `shipped (ts 2)`. With the ordering field, the order stays delivered.
# MAGIC
# MAGIC **Good choice:** a log sequence number from the source. **Bad choice:** the processing time, because late data then always wins.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Compare the bloom, simple, record level and bucket index.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | Index | Lookup | Best case | Worst case |
# MAGIC |---|---|---|---|
# MAGIC | Simple | Join with the keys of the files | Medium table, updates everywhere | Huge partitions |
# MAGIC | Bloom | Key range and bloom filter in file footers | Keys grow with time | Random UUIDs |
# MAGIC | Record level | Key-value lookup in the metadata table | Large table, small batches | Tiny tables: extra storage and work |
# MAGIC | Bucket | None, `hash(key) % n` | Very large, constant streams, Flink | Wrong `n`, skewed keys |
# MAGIC
# MAGIC **Rule:** start with the default (simple). Measure the tagging stage. If it dominates, use the record index, or a bucket index when volumes are stable.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Why is a bloom index bad for UUID keys?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The bloom index first uses the **key range** (min and max) of each file. With random UUIDs, every file has almost the full range, so no file is excluded. Then it checks the bloom filter of **every** file. Each filter has a small false-positive rate, and every false positive means reading the keys of that file.
# MAGIC
# MAGIC **Solutions:** a record index or a bucket index. Or time-ordered keys, for example UUID version 7.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. You choose 256 buckets, and the table grows ten times. What now?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** With a **simple** bucket index, the number is fixed: `hash % 256` would give other results with another number, so all data must be rewritten.
# MAGIC
# MAGIC **Options:**
# MAGIC - **Partition-level bucket index** (from 1.1): different numbers for different partitions, by rule.
# MAGIC - **Consistent hashing:** buckets split and merge through clustering. It has more restrictions, for example no non-blocking concurrency.
# MAGIC - Rewrite the table once with a new number.
# MAGIC
# MAGIC **How to choose at the start:** expected partition size in 12 months ÷ 1 or 2 GB of base data per bucket. Do not choose too many: each bucket is at least one file per partition.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Does a secondary index help a query with `WHERE city = 'Chennai'`?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Maybe not. A secondary index maps a **value to record keys**, and keys to files. It helps if the value is **selective**: an email, an order number. If `Chennai` is in every file, all files must be read anyway.
# MAGIC
# MAGIC For values with few different entries, use partitioning, or clustering with **column statistics**.
# MAGIC
# MAGIC **Requirement to mention:** the secondary index needs the record index.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. What is the cost of the record level index?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Storage:** plan with some tens of bytes per record. At 50 bytes, 10 billion records need about 500 GB. Measure it on a part of your data.
# MAGIC - **Write time:** each insert and delete updates the index in the metadata table, which also needs compaction.
# MAGIC - **First build:** the whole table must be read once.
# MAGIC
# MAGIC **Benefit:** the lookup no longer depends on the table size, only on the number of changed keys. Queries with `WHERE key = ...` also use it for file skipping.
# MAGIC
# MAGIC **Global or partitioned:** the partitioned version (from 1.1) is cheaper when every request knows the partition.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `03_writes_and_concurrency`
