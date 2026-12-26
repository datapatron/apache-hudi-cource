# Databricks notebook source
# MAGIC %md
# MAGIC # Concurrency 1: optimistic control and locks
# MAGIC **Goal:** explain who can run at the same time, produce a real write conflict, and handle it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Three kinds of processes
# MAGIC **Concept.** Hudi separates writers, table services and readers:
# MAGIC
# MAGIC | Pair | Mechanism | Do they block each other? |
# MAGIC |---|---|---|
# MAGIC | Reader and anything | MVCC (snapshot isolation) | Never |
# MAGIC | Writer and table service, same process | MVCC | No lock server needed |
# MAGIC | Writer and writer | **OCC** by default choice, or **NBCC** | OCC: one can fail. NBCC: both succeed. |
# MAGIC
# MAGIC The default mode is **`SINGLE_WRITER`**. This is important: with the default, Hudi assumes that nobody else writes. Two writers without further settings are **not safe**. Delta is different: there, optimistic concurrency is always on.
# MAGIC
# MAGIC ## 2. What you must set for several writers
# MAGIC | Setting | Value |
# MAGIC |---|---|
# MAGIC | `hoodie.write.concurrency.mode` | `OPTIMISTIC_CONCURRENCY_CONTROL` |
# MAGIC | `hoodie.write.lock.provider` | A lock provider, see below |
# MAGIC | `hoodie.clean.failed.writes.policy` | `LAZY`: a writer must not roll back the running write of another one |
# MAGIC
# MAGIC **Every** writer needs these settings, also a separate compaction or clustering job.
# MAGIC
# MAGIC | Lock provider | Needs |
# MAGIC |---|---|
# MAGIC | `StorageBasedLockProvider` (1.0.2+) | Only the cloud storage: S3, GCS, and Azure since 1.2. **The simplest choice today.** |
# MAGIC | `ZookeeperBasedLockProvider` | ZooKeeper |
# MAGIC | `DynamoDBBasedLockProvider` | DynamoDB |
# MAGIC | `HiveMetastoreBasedLockProvider` | Hive Metastore and ZooKeeper |
# MAGIC | `InProcessLockProvider` | Works inside **one JVM** only. Fine for this lab, wrong for two clusters. |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Two writers, different file groups: both succeed
# MAGIC **Concept.** In OCC, both writers work without a lock. Just before the commit, each takes the lock for a moment and checks: *did someone complete a write to the same **file groups** since I started?* Two writers in different partitions always touch different file groups, so there is no conflict.
# MAGIC
# MAGIC **What the code does.** It defines `race`, which runs several writes at the same time, and starts one writer per partition.

# COMMAND ----------

import threading
fresh_db("occ")
OCC = {"hoodie.write.concurrency.mode": "OPTIMISTIC_CONCURRENCY_CONTROL",
       "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
       "hoodie.clean.failed.writes.policy": "LAZY"}

def new_stock(table):
    spark.sql(f"""CREATE TABLE {table} (id INT, qty INT, ts BIGINT, shop STRING) USING hudi
    TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts') PARTITIONED BY (shop)""")
    spark.sql(f"INSERT INTO {table} VALUES (1, 10, 1, 'north'), (2, 10, 1, 'north'), (3, 10, 1, 'south')")

def race(table, writers, options=OCC):
    """Run one upsert per writer, all at the same time, and report what happened."""
    path, result = table_dir(table), {}
    def work(name, query):
        try:
            (spark.sql(query).write.format("hudi").options(**options).option("hoodie.table.name", table)
                 .mode("append").save(path))
            result[name] = "committed"
        except Exception as e:
            result[name] = "FAILED: " + re.sub(r"\s+", " ", str(e))[:230]
    threads = [threading.Thread(target=work, args=item) for item in writers.items()]
    [t.start() for t in threads]; [t.join() for t in threads]
    for name in sorted(result):
        print(f"{name}: {result[name]}")
    spark.sql(f"REFRESH TABLE {table}")
    plain(table).show()

new_stock("stock1")
race("stock1", {"writer north": "SELECT 1 AS id, 50 AS qty, 8L AS ts, 'north' AS shop",
                "writer south": "SELECT 3 AS id, 60 AS qty, 8L AS ts, 'south' AS shop"})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create a conflict
# MAGIC **Concept.** If the file groups overlap, the writer that finishes second fails with `HoodieWriteConflictException`. The check is on **file groups**, not on rows. So two writers on different rows of the same file group conflict too.
# MAGIC
# MAGIC **What the code does.** Writer A updates product 1 and writer B updates product 2. Both products are in the same file group, so one writer must fail.

# COMMAND ----------

new_stock("stock2")
race("stock2", {"writer A": "SELECT 1 AS id, 20 AS qty, 5L AS ts, 'north' AS shop",
                "writer B": "SELECT 2 AS id, 30 AS qty, 6L AS ts, 'north' AS shop"})

# COMMAND ----------

# MAGIC %md
# MAGIC One writer committed and the other failed. The table is correct. The failed writer lost its work and must run again.
# MAGIC
# MAGIC ## 5. Retry
# MAGIC **Concept.** By default a conflict is an error (`hoodie.write.num.retries.on.conflict.failures = 0`). You can let Hudi repeat the write, or retry in your job.
# MAGIC
# MAGIC **What the code does.** The same conflict as before, with up to 4 retries. Now both changes are in the table.

# COMMAND ----------

new_stock("stock3")
race("stock3", {"writer A": "SELECT 1 AS id, 20 AS qty, 5L AS ts, 'north' AS shop",
                "writer B": "SELECT 2 AS id, 30 AS qty, 6L AS ts, 'north' AS shop"},
     {**OCC, "hoodie.write.num.retries.on.conflict.failures": "4"})

# COMMAND ----------

# MAGIC %md
# MAGIC **When retries do not help.** A long backfill against a stream that commits every minute: the backfill loses every time, and repeats hours of work. Better: separate them by partition, pause one, or use non-blocking concurrency. *Early conflict detection* (experimental) at least stops the loser sooner.
# MAGIC
# MAGIC ## 6. Guarantees with several writers
# MAGIC | Operation | Duplicates possible with OCC? |
# MAGIC |---|---|
# MAGIC | `upsert` | The docs promise: never |
# MAGIC | `insert`, `bulk_insert` | **Yes, even with deduplication on.** Two writers can insert the same new key into two new file groups, and there is no overlap to detect. |
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Default | OCC always on | Single writer |
# MAGIC | Conflict unit | Files, and rows with row-level concurrency on Databricks | File groups |
# MAGIC | Lock service | Not on Databricks | Needed for several writers. It can be the object storage itself. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The default is single writer. Two writers without OCC settings can damage a table.
# MAGIC 2. A lock is held only for the short commit phase, not for the whole write.
# MAGIC 3. Conflicts are at file-group level. Partition your writers.
# MAGIC
# MAGIC **Next:** `02_non_blocking`
