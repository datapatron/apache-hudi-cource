# Databricks notebook source
# MAGIC %md
# MAGIC # The timeline
# MAGIC **Goal:** read Hudi's transaction log by hand and explain how a commit becomes visible. This is the first architecture question in every Hudi interview.
# MAGIC
# MAGIC ```
# MAGIC <table>/
# MAGIC   .hoodie/
# MAGIC     hoodie.properties          table config: type, key, version
# MAGIC     timeline/                  ACTIVE timeline: one small file per state of each action
# MAGIC       history/                 ARCHIVED timeline: an LSM tree of Parquet files
# MAGIC     metadata/                  the metadata table (file listing, column stats, indexes)
# MAGIC   <partition>/                 base files and log files
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Make some history
# MAGIC **What the code does.** It creates a merge-on-read table and commits three times.

# COMMAND ----------

fresh_db("tl")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE trips (trip_id INT, rider STRING, fare DOUBLE, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'trip_id', orderingFields = 'ts')""")
spark.sql("INSERT INTO trips VALUES (1, 'asha', 10.0, 1), (2, 'ben', 20.0, 1), (3, 'carla', 30.0, 1)")
spark.sql("UPDATE trips SET fare = 11.0, ts = 2 WHERE trip_id = 1")
spark.sql("DELETE FROM trips WHERE trip_id = 2")
timeline("trips").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Three states per action
# MAGIC **Concept.** Every action moves through three states. Each state is one file, and its name carries the information:
# MAGIC
# MAGIC | State | File name | Meaning |
# MAGIC |---|---|---|
# MAGIC | `REQUESTED` | `<requested>.<action>.requested` | The plan is written |
# MAGIC | `INFLIGHT` | `<requested>.<action>.inflight` | Work is running |
# MAGIC | `COMPLETED` | `<requested>_<completed>.<action>` | Done. **This file makes the write visible.** |
# MAGIC
# MAGIC Creating the completed file is atomic on the storage, so readers see all or nothing. If a job dies, the first two files remain and a later writer rolls the write back.
# MAGIC
# MAGIC **What the code does.** It lists the raw files.

# COMMAND ----------

folder = f"{table_dir('trips')}/.hoodie/timeline"
for path in sorted(glob.glob(f"{folder}/*")):
    if os.path.isfile(path):
        print(f"{os.path.getsize(path):>6} bytes  {os.path.basename(path)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Two timestamps, and why
# MAGIC **Concept.** An instant has a **requested time** (it is also the transaction id) and a **completed time**. The format is `yyyyMMddHHmmssSSS`.
# MAGIC
# MAGIC Before Hudi 1.0 there was only one time. With several writers that is ambiguous: a write that started first can finish last. In 1.x, the order of commits is the order of **completion**. This made two features possible: correct incremental reads with many writers, and non-blocking concurrency.
# MAGIC
# MAGIC Hudi makes sure that the times always increase across processes. The docs call this *TrueTime semantics*: a writer takes a lock and waits for longer than the largest expected clock difference.
# MAGIC
# MAGIC **What the code does.** It shows how long each action took.

# COMMAND ----------

stamp = lambda c: F.to_timestamp(F.substring(c, 1, 14), "yyyyMMddHHmmss")
(timeline("trips").withColumn("approx_seconds",
    F.unix_timestamp(stamp("completed_time")) - F.unix_timestamp(stamp("requested_time")))).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. What is inside a completed commit?
# MAGIC **Concept.** The completed file is Avro. For every partition it lists the files that were written, with row counts. It is similar to a Delta commit JSON, with one important difference: Hudi does **not** need to replay the log to know the current files. File names already contain the file group and the commit. The timeline decides which of them are valid.
# MAGIC
# MAGIC **What the code does.** It reads the first commit with a small Avro library.

# COMMAND ----------

sys.path.append(_pip_target("fastavro", f"{LAB_DIR}/fastavro"))
import fastavro

first = sorted(glob.glob(f"{folder}/*_*.deltacommit"))[0]
with open(first, "rb") as f:
    commit = next(fastavro.reader(f))
print("Fields:", list(commit.keys()), "\n")
stat = commit["partitionToWriteStats"][""][0]
for name in ("fileId", "path", "prevCommit", "numWrites", "numUpdateWrites", "numInserts", "totalWriteBytes"):
    print(f"{name:16} {stat.get(name)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The action types
# MAGIC | Action on the timeline | Written by |
# MAGIC |---|---|
# MAGIC | `commit` | A write to a copy-on-write table, **or a finished compaction** |
# MAGIC | `deltacommit` | A write to a merge-on-read table |
# MAGIC | `replacecommit` | `INSERT OVERWRITE`, partition drop, or a finished clustering |
# MAGIC | `compaction`, `clustering`, `logcompaction` | A planned service that is not finished yet |
# MAGIC | `clean` | Removal of old file versions |
# MAGIC | `rollback` | Undo of a failed write |
# MAGIC | `savepoint`, `restore` | Protection of a version, and going back to it |
# MAGIC | `indexing` | Building an index in the background |
# MAGIC
# MAGIC **A classic question:** "You see a `commit` on a merge-on-read table. What happened?" A **compaction** finished. Normal writes there are `deltacommit`.
# MAGIC
# MAGIC **What the code does.** It schedules a compaction, looks at the timeline, runs it, and looks again.

# COMMAND ----------

print(spark.sql("""CALL run_compaction(op => 'schedule', table => 'trips',
                   options => 'hoodie.compact.inline.max.delta.commits=1')""").collect())
print("Scheduled:")
timeline("trips").show(truncate=False)
spark.sql("CALL run_compaction(op => 'run', table => 'trips')").collect()
print("Finished:")
timeline("trips").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Active and archived timeline
# MAGIC **Concept.** Listing thousands of small files is slow, so Hudi moves old instants from the active timeline to the **history** folder. History is an LSM tree: Parquet files with a manifest, merged level by level.
# MAGIC
# MAGIC | Setting | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `hoodie.keep.max.commits` | 30 | Archive when the active timeline has more commits than this |
# MAGIC | `hoodie.keep.min.commits` | 20 | Keep this many after archiving |
# MAGIC
# MAGIC Archiving moves **metadata only**. Old data files are removed by the *cleaner*, which is a different service. People mix these up in interviews.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | Question | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Where is the log? | `_delta_log/*.json` + checkpoints | `.hoodie/timeline` + LSM history |
# MAGIC | What does a commit contain? | `add` and `remove` actions | Write statistics per file, and the plan of each action |
# MAGIC | Are in-progress writes visible in the log? | No | Yes: `requested` and `inflight` |
# MAGIC | Do services appear as plans first? | No | Yes: compaction and clustering are planned, then executed, and another process may execute them |
# MAGIC | How is a commit atomic? | Put-if-absent of the next version number, or the catalog | Atomic creation of the completed file, with a lock when there are several writers |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Say it in one breath: *a timeline of instants, each requested, inflight, completed, and only completed instants are visible.*
# MAGIC 2. In 1.x commits are ordered by **completion time**.
# MAGIC 3. Archiving shortens the timeline. Cleaning removes data files.
# MAGIC
# MAGIC **Next:** `02_file_groups_and_slices`
