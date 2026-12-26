# Databricks notebook source
# MAGIC %md
# MAGIC # Indexes for writing: where is this key?
# MAGIC **Goal:** explain the index types, choose one, and know what happens when a record changes its partition.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What an index does in an upsert
# MAGIC **Concept.** The write path of an upsert:
# MAGIC
# MAGIC 1. Remove duplicates in the batch.
# MAGIC 2. **Index lookup** (tagging): for each key, is it already in the table, and in which file group?
# MAGIC 3. Route: updates go to their file group, inserts fill small files or open new ones.
# MAGIC 4. Write files, update the index, commit.
# MAGIC
# MAGIC Step 2 is often the slowest. That is why the index type is the most important tuning choice for writes.
# MAGIC
# MAGIC | Index | How it finds the key | Good for | Weak point |
# MAGIC |---|---|---|---|
# MAGIC | `SIMPLE` (default in Spark) | Joins the batch with the keys read from the files of the touched partitions | Medium tables, updates spread everywhere | Reads the key column of every candidate file |
# MAGIC | `BLOOM` | Key range + bloom filter in the file footer, then checks the matching files | Keys that grow over time, such as time-based ids | Random keys (UUID): ranges and filters exclude little |
# MAGIC | `RECORD_LEVEL_INDEX` / `GLOBAL_RECORD_LEVEL_INDEX` | Direct lookup in the metadata table | Large tables, few changed keys, point lookups | Extra storage and maintenance |
# MAGIC | `BUCKET` | `hash(key) % buckets`: no lookup at all | Very large, steady volume | You must choose the number of buckets |
# MAGIC | `GLOBAL_SIMPLE`, `GLOBAL_BLOOM` | Like above, but over **all** partitions | Unique keys across partitions on small tables | Cost grows with the table size |
# MAGIC
# MAGIC ## 2. Non-global index: the same key in two partitions
# MAGIC **Concept.** `SIMPLE`, `BLOOM` and `RECORD_LEVEL_INDEX` look only inside the partition of the incoming record. If a record **changes its partition value**, Hudi does not find the old copy.
# MAGIC
# MAGIC **What the code does.** Order 1 moves from January 1 to January 2.

# COMMAND ----------

fresh_db("idx")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")

def orders_table(name, extra=""):
    spark.sql(f"""CREATE TABLE {name} (id INT, status STRING, ts BIGINT, dt STRING) USING hudi
    TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts' {extra}) PARTITIONED BY (dt)""")
    spark.sql(f"INSERT INTO {name} VALUES (1, 'created', 1, '2026-01-01'), (2, 'created', 1, '2026-01-02')")
    spark.sql(f"INSERT INTO {name} VALUES (1, 'moved', 2, '2026-01-02')")
    plain(name).show()

orders_table("simple_idx")

# COMMAND ----------

# MAGIC %md
# MAGIC **Order 1 exists twice.** This is correct behaviour for a non-global index, and a very common production bug. Solutions, best first:
# MAGIC
# MAGIC 1. Partition by a column that **never changes**, such as the creation date and not the update date.
# MAGIC 2. Use a global index.
# MAGIC
# MAGIC ## 3. Global index
# MAGIC **Concept.** A global index looks in all partitions. When it finds the old copy, there are two possible actions, and **the default depends on the index**:
# MAGIC
# MAGIC | Index | Setting | Default | Effect of the default |
# MAGIC |---|---|---|---|
# MAGIC | `GLOBAL_SIMPLE` | `hoodie.simple.index.update.partition.path` | `true` | Deletes the old copy and inserts into the new partition |
# MAGIC | `GLOBAL_BLOOM` | `hoodie.bloom.index.update.partition.path` | `true` | Same |
# MAGIC | `GLOBAL_RECORD_LEVEL_INDEX` | `hoodie.record.index.update.partition.path` | **`false`** | Updates the row **in the old partition** and ignores the new partition value |
# MAGIC
# MAGIC **What the code does.** Same data, with `GLOBAL_SIMPLE` first and the global record index second. Look at `dt` of order 1.

# COMMAND ----------

print("GLOBAL_SIMPLE:")
orders_table("global_simple", ", 'hoodie.index.type' = 'GLOBAL_SIMPLE'")
print("GLOBAL_RECORD_LEVEL_INDEX with defaults:")
orders_table("global_record", """, 'hoodie.metadata.global.record.level.index.enable' = 'true',
                                    'hoodie.index.type' = 'GLOBAL_RECORD_LEVEL_INDEX'""")

# COMMAND ----------

# MAGIC %md
# MAGIC With the record index, order 1 has the new status and the **old** partition `2026-01-01`. No error, no warning. To move the row, set the property to `true`:

# COMMAND ----------

orders_table("global_record_move", """, 'hoodie.metadata.global.record.level.index.enable' = 'true',
                                         'hoodie.index.type' = 'GLOBAL_RECORD_LEVEL_INDEX',
                                         'hoodie.record.index.update.partition.path' = 'true'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Look into the record index
# MAGIC **Concept.** The record index is a partition of the metadata table. It maps each key to partition, file group and instant. The table is split into shards by the hash of the key, so a lookup reads only one shard. That makes it the best index for *"few changes in a huge table"*.
# MAGIC
# MAGIC **What the code does.** It shows the entries for this table.

# COMMAND ----------

spark.sql("""SELECT key, recordIndexMetadata.partitionName AS partition, recordIndexMetadata.instantTime AS instant_ms
FROM hudi_metadata('idx.global_record_move') WHERE type = 5 ORDER BY key""").show(truncate=False)
spark.sql("SHOW INDEXES FROM global_record_move").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. How to choose
# MAGIC Ask in this order:
# MAGIC
# MAGIC 1. **Must the key be unique across partitions?** If yes: global record index for large tables, `GLOBAL_SIMPLE` for small ones.
# MAGIC 2. **Huge table and steady write volume?** `BUCKET` (next notebook).
# MAGIC 3. **Large table, small share of keys per batch, or point lookups?** Record index.
# MAGIC 4. **Keys that increase with time, and updates mostly on recent data?** `BLOOM`.
# MAGIC 5. **Otherwise** stay with `SIMPLE`.
# MAGIC
# MAGIC **Names changed in 1.1.** `RECORD_INDEX` is deprecated. It is now `GLOBAL_RECORD_LEVEL_INDEX`, and the partitioned version `RECORD_LEVEL_INDEX` is new. Many blog posts use the old name.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC Delta has no index from key to file. A `MERGE` joins the source with the candidate files, and file skipping or liquid clustering reduces the candidates. This is simpler and has no index to maintain. It is slower when a few random keys change in a very large table.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The index answers "which file group has this key?".
# MAGIC 2. Non-global index + changing partition value = duplicate records.
# MAGIC 3. The global record index does **not** move the row to the new partition by default.
# MAGIC
# MAGIC **Next:** `02_bucket_index`
