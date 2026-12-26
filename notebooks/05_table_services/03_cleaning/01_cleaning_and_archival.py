# Databricks notebook source
# MAGIC %md
# MAGIC # Cleaning and archival
# MAGIC **Goal:** control how much history you keep, know what depends on it, and explain what archival does *not* do.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What the cleaner removes
# MAGIC **Concept.** Every update creates new file slices. The **cleaner** deletes old slices that no query needs any more. It never deletes the newest slice of a file group.
# MAGIC
# MAGIC | Policy | Keeps | Setting (default) |
# MAGIC |---|---|---|
# MAGIC | `KEEP_LATEST_COMMITS` (default) | All slices needed to read the last N commits | `hoodie.clean.commits.retained` (10) |
# MAGIC | `KEEP_LATEST_BY_HOURS` | All slices needed for the last N hours | `hoodie.clean.hours.retained` (24) |
# MAGIC | `KEEP_LATEST_FILE_VERSIONS` | The last N slices per file group | `hoodie.clean.fileversions.retained` (3) |
# MAGIC
# MAGIC **The cleaner is on by default** and runs after each commit (`hoodie.clean.automatic=true`). In Delta, you must schedule `VACUUM` (or use predictive optimization).
# MAGIC
# MAGIC **What the code does.** It turns automatic cleaning off, makes six versions of a table, and counts the files.

# COMMAND ----------

fresh_db("clean")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("SET hoodie.clean.automatic=false")
spark.sql("""CREATE TABLE stock (id INT, qty INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
for i in range(6):
    spark.sql(f"INSERT INTO stock VALUES (1, {i * 10}, {i})")
instants = [r["requested_time"] for r in timeline("stock").collect()]
print("Base files on disk:", data_files("stock").count())
spark.sql(f"SELECT id, qty FROM stock TIMESTAMP AS OF '{instants[0]}'").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Clean and see what is lost
# MAGIC **Concept.** Cleaning ends three things for the removed versions: **time travel**, **incremental and CDC reads**, and **restore**. It also breaks a **long-running query** that still reads an old slice. So the retention must be longer than your longest query and your longest consumer outage.
# MAGIC
# MAGIC **What the code does.** It keeps only what the last two commits need. Then it tries to read the first version.

# COMMAND ----------

spark.sql("CALL run_clean(table => 'stock', retain_commits => 2, trigger_max_commits => 1)").show(truncate=False)
spark.sql("REFRESH TABLE stock")
print("Base files on disk:", data_files("stock").count())
plain("stock").show()
expect_error(lambda: spark.sql(f"SELECT id, qty FROM stock TIMESTAMP AS OF '{instants[0]}'").collect())

# COMMAND ----------

# MAGIC %md
# MAGIC **Why are there more than two files?** With "keep 2 commits", Hudi also keeps the slice that was current **before** those commits. A query that started just then may still need it.
# MAGIC
# MAGIC ## 3. Things that hold the cleaner back
# MAGIC | Reason | Why | Check |
# MAGIC |---|---|---|
# MAGIC | Savepoint | Its files are protected | `show_savepoints` |
# MAGIC | Pending compaction | The plan still needs old slices | `show_compaction` |
# MAGIC | Pending clustering | Same | `show_clustering` |
# MAGIC | A failed write is still inflight (OCC, policy `LAZY`) | Must be rolled back first | Timeline with state `INFLIGHT` |
# MAGIC
# MAGIC If storage grows although the cleaner is on, check these four first.
# MAGIC
# MAGIC **What the code does.** It protects a version with a savepoint, writes more versions, and cleans as strictly as possible.

# COMMAND ----------

protected = timeline("stock").where("action = 'commit'").orderBy(F.desc("requested_time")).first()["requested_time"]
spark.sql(f"CALL create_savepoint(table => 'stock', commit_time => '{protected}')").collect()
for i in range(6, 10):
    spark.sql(f"INSERT INTO stock VALUES (1, {i * 10}, {i})")
clean_hard = """CALL run_clean(table => 'stock', clean_policy => 'KEEP_LATEST_FILE_VERSIONS', file_versions_retained => 1)"""
spark.sql(clean_hard).collect()
print("With the savepoint   :", data_files("stock").count(), "files")
spark.sql(f"CALL delete_savepoint(table => 'stock', instant_time => '{protected}')").collect()
spark.sql("INSERT INTO stock VALUES (1, 100, 10)")
spark.sql(clean_hard).collect()
print("Without the savepoint:", data_files("stock").count(), "file(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Failed writes
# MAGIC **Concept.** A crashed write leaves files that belong to no completed commit. Readers ignore them. `hoodie.clean.failed.writes.policy` decides who removes them:
# MAGIC
# MAGIC - `EAGER` (default, one writer): the next write rolls back the failed one immediately.
# MAGIC - `LAZY` (needed for several writers): another writer may still be **alive**, so only the cleaner removes it, after its **heartbeat** has stopped.
# MAGIC
# MAGIC A Delta table needs `VACUUM` for such files, because nothing on the log knows about them. Hudi knows them from the inflight instant.
# MAGIC
# MAGIC ## 5. Archival: a shorter timeline, not less data
# MAGIC **Concept.** The active timeline lists all recent instants. Every reader and writer loads it, so it must stay short. **Archival** moves old instants from `.hoodie/timeline` to `.hoodie/timeline/history`.
# MAGIC
# MAGIC - `hoodie.keep.max.commits` (30): archive when there are more.
# MAGIC - `hoodie.keep.min.commits` (20): so many remain.
# MAGIC - **Rule:** `keep.min.commits` must be larger than `clean.commits.retained`. Only cleaned commits may leave the active timeline.
# MAGIC
# MAGIC **Archival deletes no data files.** That is only the cleaner's job. This is a favourite interview trap.
# MAGIC
# MAGIC **From Hudi 1.0** the history is a compact tree of Parquet files (an LSM timeline). It can hold very many instants, so `_hoodie_commit_time` of old records can still be translated to a completion time.
# MAGIC
# MAGIC **What the code does.** It sets very small limits and writes 10 times. Then it lists the active timeline and the history folder.

# COMMAND ----------

spark.sql("SET hoodie.clean.automatic=true")
for key, value in {"hoodie.clean.commits.retained": 2, "hoodie.keep.min.commits": 3, "hoodie.keep.max.commits": 4}.items():
    spark.sql(f"SET {key}={value}")
spark.sql("""CREATE TABLE busy (id INT, qty INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
for i in range(10):
    spark.sql(f"INSERT INTO busy VALUES (1, {i}, {i})")
timeline("busy").groupBy("action").count().show()
print("History folder:", sorted(os.path.basename(f) for f in glob.glob(f"{table_dir('busy')}/.hoodie/timeline/history/*")))

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It resets the settings, so that other notebooks are not affected.

# COMMAND ----------

for key in ("hoodie.clean.commits.retained", "hoodie.keep.min.commits", "hoodie.keep.max.commits", "hoodie.clean.automatic"):
    spark.sql(f"RESET {key}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. How to choose the retention
# MAGIC Example: one commit every 10 minutes, the longest query takes 2 hours, and consumers may be down for one night (12 hours).
# MAGIC
# MAGIC 1. Needed history: 12 hours = 72 commits.
# MAGIC 2. Set `KEEP_LATEST_BY_HOURS` with 24 hours. This is easier to understand than a number of commits, and it stays right when the commit rate changes.
# MAGIC 3. With a commit count of 10 (the default), history would be only **100 minutes**: shorter than the longest query. This is a common production problem with frequent commits.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The cleaner is automatic and keeps 10 commits by default. With a fast commit rate that is a short time.
# MAGIC 2. Retention limits time travel, incremental reads, CDC and restore.
# MAGIC 3. Archival shortens the timeline. It never deletes data files.
# MAGIC
# MAGIC **Next:** `../04_monitoring/01_table_health`
