# Databricks notebook source
# MAGIC %md
# MAGIC # The metadata table
# MAGIC **Goal:** explain how Hudi avoids slow file listings and skips files, and query that metadata yourself.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What it is
# MAGIC **Concept.** Listing thousands of partitions on S3 is slow and expensive. Hudi keeps an internal **metadata table** in `.hoodie/metadata`. It is itself a merge-on-read Hudi table, with HFile as base format because HFile is fast for key lookups.
# MAGIC
# MAGIC Every kind of metadata is one **partition** of it:
# MAGIC
# MAGIC | Partition | Content | Used for | Default in Spark |
# MAGIC |---|---|---|---|
# MAGIC | `files` | File names and sizes per partition | No storage listing | on |
# MAGIC | `column_stats` | Min, max, null count per file and column | Data skipping | on |
# MAGIC | `partition_stats` | The same, per partition | Partition pruning | on (partitioned tables) |
# MAGIC | `record_index` | Key → file group | Fast upserts and point lookups | off |
# MAGIC | `bloom_filters` | Bloom filter per file | Key lookups | off |
# MAGIC | `expr_index_*` | Stats on an expression, such as a date from a timestamp | Data skipping | created with SQL |
# MAGIC | `secondary_index_*` | Non-key column → keys | Point lookups on other columns | created with SQL |
# MAGIC
# MAGIC **What the code does.** It creates a table with 4 files of different value ranges and lists the metadata partitions.

# COMMAND ----------

fresh_db("mdt")
spark.sql("SET hoodie.parquet.small.file.limit=0")     # do not pack new rows into existing files, so we get 4 files
spark.sql("""CREATE TABLE trips (trip_id BIGINT, fare DOUBLE, rider STRING) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'trip_id')""")
for n in range(4):
    (spark.range(n * 1000, (n + 1) * 1000).selectExpr("id AS trip_id", "id * 1.0D AS fare", "concat('r', id % 50) AS rider")
        .coalesce(1).createOrReplaceTempView("batch"))
    spark.sql("INSERT INTO trips SELECT * FROM batch")

for p in sorted(glob.glob(f"{table_dir('trips')}/.hoodie/metadata/*/")):
    print(os.path.basename(p.rstrip('/')))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Query it with SQL
# MAGIC **Concept.** The function `hudi_metadata('<db>.<table>')` returns the raw records. The `type` column tells you which kind: 1 = list of partitions, 2 = files, 3 = column stats, 5 = record index.
# MAGIC
# MAGIC **What the code does.** It shows the min and max of `fare` per file. The value sits in `member4`, because the record has one field per data type and the double is number 4. This is the information that data skipping uses.

# COMMAND ----------

spark.sql("""
SELECT substring(ColumnStatsMetadata.fileName, 1, 8)                        AS file_group,
       ColumnStatsMetadata.columnName                                       AS column,
       ColumnStatsMetadata.minValue.member4.value                           AS min_value,
       ColumnStatsMetadata.maxValue.member4.value                           AS max_value,
       ColumnStatsMetadata.valueCount                                       AS row_count
FROM hudi_metadata('mdt.trips')
WHERE type = 3 AND ColumnStatsMetadata.columnName = 'fare'
ORDER BY min_value""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data skipping in action
# MAGIC **Concept.** With a filter on `fare`, Hudi reads the column stats first and opens only files whose range matches. On Spark this is on by default for the first 32 columns.
# MAGIC
# MAGIC **What the code does.** It runs the same query with data skipping on and off and prints how many files were read.

# COMMAND ----------

query = "SELECT * FROM trips WHERE fare = 2010"
print("Skipping on :", scan_report(spark.sql(query)))
spark.sql("SET hoodie.enable.data.skipping=false")
print("Skipping off:", scan_report(spark.sql(query)))
spark.sql("SET hoodie.enable.data.skipping=true")

# COMMAND ----------

# MAGIC %md
# MAGIC **And a column that is not sorted?** `rider` has all 50 values in every file, so every file's range covers every value and nothing can be skipped. Statistics help only when the **layout** separates the values. The clustering notebook fixes this.

# COMMAND ----------

print("Filter on rider:", scan_report(spark.sql("SELECT * FROM trips WHERE rider = 'r7'")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Is it always consistent with the data?
# MAGIC **Concept.** Yes. A write commits to the metadata table first and to the data timeline last. If the data commit does not complete, readers ignore the matching metadata commit. So the metadata table is never ahead of or behind the data for a reader.
# MAGIC
# MAGIC The metadata table is maintained like any Hudi table: it gets its own compaction and cleaning, automatically, inside the writer. A write does pay for it. If writes become slow, look at how many index partitions are enabled.
# MAGIC
# MAGIC ## Compared with Delta and Iceberg
# MAGIC | Question | Delta | Iceberg | Hudi |
# MAGIC |---|---|---|---|
# MAGIC | Where are file statistics? | In the log and checkpoints | In manifests | In the metadata table |
# MAGIC | Can you look up one key? | No | No | Yes, with the record index |
# MAGIC | Structure | JSON + Parquet | Avro tree | A key-value table (HFile), read by key |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The metadata table is an internal MoR table that holds listings, stats and indexes.
# MAGIC 2. Its best answer in an interview: *it turns listing and index lookups into key lookups.*
# MAGIC 3. Statistics help only if the data layout separates the values.
# MAGIC
# MAGIC **Next:** `../../02_keys_and_indexes/01_keys/01_keys_ordering_merge_modes`
