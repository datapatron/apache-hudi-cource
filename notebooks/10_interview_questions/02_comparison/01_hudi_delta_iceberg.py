# Databricks notebook source
# MAGIC %md
# MAGIC # Hudi, Delta and Iceberg compared
# MAGIC Comparison questions are common, because they show if you understand the **reasons** and not only the names. Facts were checked in December 2026.
# MAGIC
# MAGIC ## The same problem, three designs
# MAGIC | Topic | Hudi 1.2 | Delta Lake | Iceberg |
# MAGIC |---|---|---|---|
# MAGIC | Core idea | Records with keys, and services around them | Ordered transaction log | Tree of snapshots, manifests and files |
# MAGIC | Current version from | Timeline and metadata table | `_delta_log` and checkpoints | Pointer in a catalog |
# MAGIC | Record identity | **Key is part of the table** | No key. Row tracking gives row ids | No key. Row lineage from v3 |
# MAGIC | Update without rewriting files | Log files with new values or changed columns | Deletion vectors (positions) | Deletion vectors from v3, delete files before |
# MAGIC | Finding a record | Indexes: bucket, bloom, record level, secondary | File statistics, clustering | File statistics, sorting |
# MAGIC | Late data | Merge mode with an ordering field | Your `MERGE` condition | Your `MERGE` condition |
# MAGIC | Partitioning | Folders, or expression index | Folders, or liquid clustering | Hidden partitioning, can evolve |
# MAGIC | Several writers | File group level, or non-blocking | Table level checks, row level on Databricks | Snapshot checks with retry |
# MAGIC | Reading changes | Incremental and CDC queries | Change Data Feed | Incremental appends, changelog view |
# MAGIC | Maintenance | Built into the writer, or separate jobs | Commands, or automatic on Databricks | Procedures, or a managed catalog |
# MAGIC | Branches and tags | No. Savepoints only | No. Clones | Yes |
# MAGIC | On Databricks | No native support | Native | Native, managed or foreign |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Give the one-minute comparison.
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** "All three put ACID tables on Parquet files. They started from different problems. **Hudi** started with fast upserts and incremental processing, so it has record keys, indexes and table services. **Delta** started with reliable Spark pipelines, so it has a simple log and is deeply integrated in Databricks. **Iceberg** started with very large analytic tables and many engines, so it has a strict specification, hidden partitioning and a catalog in the centre.
# MAGIC
# MAGIC Today the features come closer together. I decide by platform, by write pattern, and by which engines must write."

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Which one handles a heavy upsert workload best?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It depends on **how the changes are spread**.
# MAGIC
# MAGIC - **Hudi** is made for this: an index finds the file groups, and merge-on-read appends changes. With a bucket index there is no lookup at all.
# MAGIC - **Delta** with deletion vectors avoids most rewriting, but must still **find** the rows with a join. Clustering on the key makes that faster.
# MAGIC - **Iceberg v3** has deletion vectors as well, with the same need to find the rows. Flink can also write equality deletes without a lookup, and readers pay for it.
# MAGIC
# MAGIC **Honest addition:** published benchmarks usually come from vendors. I would test with our data, and include the cost of compaction.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Compare how the three do an update without rewriting files.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | | What is written | What a reader does |
# MAGIC |---|---|---|
# MAGIC | Hudi MoR | A log with **new values**, by key | Merges by key and ordering field |
# MAGIC | Delta | A bitmap of deleted **positions**, and new rows in a new file | Skips positions |
# MAGIC | Iceberg v3 | A bitmap of deleted **positions**, and new rows in a new file | Skips positions |
# MAGIC
# MAGIC **Result:** reading positions is cheaper than merging by key. Writing by key is cheaper, because the old position is not needed. So Hudi moves more work to the reader and to compaction.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Which lock-in risks do you see?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Data files** are Parquet in all three, so the data itself is portable.
# MAGIC - **Metadata** can be translated: UniForm writes Iceberg metadata for Delta, and XTable translates between all three. This gives **readers** on other engines, not a second writer.
# MAGIC - **The real lock-in** is around the format: catalog, permissions, maintenance automation, and pipeline code. For Hudi, it is the use of keys, merge modes and indexes in all pipelines.
# MAGIC
# MAGIC **Practical rule:** one writer engine and format per table, and open interfaces for readers.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Why did many vendors choose Iceberg, and what does this mean for a Hudi team?
# MAGIC *Level: advanced. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Iceberg has a neutral specification and a standard **REST catalog** interface, so vendors can support it without depending on one engine. Hudi concentrated on the write platform.
# MAGIC
# MAGIC **For a Hudi team:** there is no need to rush away. Check three things: do our readers support Hudi or a translated format, does our platform support it for the next years, and do we really use its strengths (indexes, non-blocking writers)? If the answers are mostly no, plan a move, one table at a time.

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** `../03_scenarios/01_design_scenarios`
