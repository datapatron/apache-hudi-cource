# Databricks notebook source
# MAGIC %md
# MAGIC # Scenario questions: design
# MAGIC **How to answer in about five minutes**
# MAGIC 1. Ask two or three questions that change the design.
# MAGIC 2. State your assumptions with numbers.
# MAGIC 3. Give the design, from ingestion to maintenance.
# MAGIC 4. Name the main risk and your answer to it.
# MAGIC
# MAGIC Other solutions can be right too. What counts is the reasoning.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. A payments database sends 50 million changes per day. Design the current-state table. Analysts accept 15 minutes of delay.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Assumptions:** 2 billion rows, about 1 TB. Changes go mostly to recent payments, but corrections can touch any row.
# MAGIC
# MAGIC **Table**
# MAGIC - Merge-on-read. Key `payment_id`, ordering field = database log position.
# MAGIC - Partition by **month of creation**, which never changes. About 40 GB per month after 24 months.
# MAGIC - Record level index. If all requests know the month, the partitioned version is enough.
# MAGIC
# MAGIC **Ingestion**
# MAGIC - Structured Streaming from Kafka with a trigger of 5 to 10 minutes and `upsert`.
# MAGIC - Soft deletes, because the source can send late events.
# MAGIC
# MAGIC **Table services**
# MAGIC - Separate compaction job every 30 minutes, newest partitions first, with a storage-based lock.
# MAGIC - Cleaner by hours: 48 hours, to survive a weekend problem of a consumer.
# MAGIC - Clustering of closed months by `merchant_id`.
# MAGIC
# MAGIC **Main risk:** compaction falls behind and snapshot queries become slow. I alert on the age of the oldest pending compaction and on logs per file group.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Ten teams write to one large customer table, each with its own columns. How do you design it?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **First question:** must it be one table? Ten tables with the same key, joined in a view, are simpler. Take one table only if reads need it.
# MAGIC
# MAGIC **If one table:**
# MAGIC - Merge-on-read with **bucket index** and **non-blocking concurrency**, so that writers do not fail each other.
# MAGIC - Each team writes **partial updates** with only its own columns.
# MAGIC - **The hard part is ordering:** one ordering field for all teams is wrong, because an old change of team A must not block a new change of team B. Check if your version supports what you need here, for example several ordering fields, one per column group. Test it with late data.
# MAGIC - A schema owner. New columns only by review.
# MAGIC
# MAGIC **Main risk:** wrong merge results that nobody notices. I would run a daily comparison with the source systems, and I would offer the simple alternative again.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Events arrive, 5 TB per day, append only, never updated. The team wants Hudi because "everything is Hudi here".
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Be honest:** Hudi's strengths (keys, index, merging) bring nothing here. Plain Delta or Iceberg would be simpler.
# MAGIC
# MAGIC **If the standard must stay Hudi:**
# MAGIC - Copy-on-write, no record key (generated), operation `insert` or `bulk_insert`.
# MAGIC - Only the `files` and `column_stats` parts of the metadata table.
# MAGIC - Partition by day. Small-file limit 0, and clustering per finished hour or day, sorted by the main filter.
# MAGIC - Fewer commits: every 5 minutes, not every 10 seconds.
# MAGIC
# MAGIC **Duplicates:** the producer can send events twice. Without a key, Hudi cannot remove them. So either accept it and deduplicate in the next layer, or pay for a key and an upsert.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Hudi tables are written on EMR by another department. Your team uses Databricks and needs them in dashboards with less than one hour of delay.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Questions:** copy-on-write or merge-on-read? How many tables? Who runs the additional job?
# MAGIC
# MAGIC **Design**
# MAGIC 1. The writer team runs **XTable** (Hudi to Delta) after each commit, or after each compaction for merge-on-read tables.
# MAGIC 2. In Unity Catalog: an external location, and external Delta tables with `SELECT` only. Views hide the `_hoodie_` columns.
# MAGIC 3. Freshness check: compare the newest `_hoodie_commit_time` with the clock, and show it in the dashboard.
# MAGIC 4. Agree on a contract: retention of the cleaner, schema changes, contact person.
# MAGIC
# MAGIC **If the dashboards are heavy:** load a managed Delta or Iceberg table from it every 30 minutes, with clustering for the dashboard filters.
# MAGIC
# MAGIC **Main risk:** merge-on-read without compaction gives old numbers and no error. So the freshness check is not optional.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Design the deletion of a customer's data within 30 days, for 40 Hudi tables.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. **Find it:** a catalog of tables and columns with personal data, and the key of the customer in each.
# MAGIC 2. **Delete:** a weekly job with one delete batch per table, not one delete per request. A global or secondary index makes finding cheap.
# MAGIC 3. **Make it physical:** merge-on-read tables need compaction of the touched file groups. Then the cleaner must remove the old slices. Both must finish inside the 30 days, so the retention must be days, not months.
# MAGIC 4. **Exceptions:** savepoints, clones and exports, XTable readers, bucket versioning, raw Kafka topics, and the landing zone.
# MAGIC 5. **Prove it:** after cleaning, search the physical files for the customer keys of the batch, and save the result.
# MAGIC
# MAGIC **Main risk:** a forgotten savepoint. I alert on savepoints older than two weeks.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `02_troubleshooting_scenarios`
