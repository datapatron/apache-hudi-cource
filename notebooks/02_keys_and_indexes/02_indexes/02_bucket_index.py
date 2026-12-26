# Databricks notebook source
# MAGIC %md
# MAGIC # Bucket index
# MAGIC **Goal:** know why hashing removes the lookup, and what you pay for it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Hash instead of lookup
# MAGIC **Concept.** With a bucket index, the file group of a key is calculated: `hash(key) % number_of_buckets`. There is nothing to look up and nothing to store. The cost of tagging does not grow with the table.
# MAGIC
# MAGIC The bucket number is visible: it is the first 8 characters of the file id.
# MAGIC
# MAGIC **What the code does.** It creates a merge-on-read table with 4 buckets, loads 1,000 keys and updates one.

# COMMAND ----------

fresh_db("bucket")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE trips (id INT, fare DOUBLE, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts',
               'hoodie.index.type' = 'BUCKET', 'hoodie.bucket.index.num.buckets' = '4')""")
write_hudi(spark.range(1000).selectExpr("cast(id AS int) AS id", "id * 1.0D AS fare", "1L AS ts"), "trips",
           hoodie__index__type="BUCKET", hoodie__bucket__index__num__buckets=4)
write_hudi(spark.sql("SELECT 7 AS id, 700.0D AS fare, 2L AS ts"), "trips",
           hoodie__index__type="BUCKET", hoodie__bucket__index__num__buckets=4)
data_files("trips").select("file_group", "kind", "bytes").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** the file groups `00000000` to `00000003`. The update went straight to one of them.
# MAGIC
# MAGIC ## 2. How the keys are spread
# MAGIC **What the code does.** It counts rows per bucket. The hash should give similar counts.

# COMMAND ----------

(spark.table("trips").groupBy(F.substring("_hoodie_file_name", 1, 8).alias("bucket")).count().orderBy("bucket")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The price: you choose the bucket count
# MAGIC **Concept.** With the simple engine, the number is fixed **per partition** and cannot change.
# MAGIC
# MAGIC - Too few buckets: files become very large, and few tasks can write in parallel.
# MAGIC - Too many buckets: many small files, in **every** partition.
# MAGIC
# MAGIC **A rule of thumb:** `partition size at the end ÷ target file group size`. Example: 200 GB per partition with file groups of 1 GB gives about 200 buckets.
# MAGIC
# MAGIC | Variant | What it adds | Limits |
# MAGIC |---|---|---|
# MAGIC | Simple | Fixed count | CoW and MoR |
# MAGIC | Partition-level (1.1+) | Different fixed counts per partition, chosen by a pattern | CoW and MoR |
# MAGIC | Consistent hashing | Buckets split and merge through clustering | **MoR only** |
# MAGIC
# MAGIC Set the variant with `hoodie.index.bucket.engine` (`SIMPLE` or `CONSISTENT_HASHING`).
# MAGIC
# MAGIC ## 4. Why it matters for concurrency
# MAGIC **Concept.** Because every writer calculates the **same** file group for a key, two writers can append log files to it without talking to each other. That is why non-blocking concurrency control requires a bucket index. See `03_writes/04_concurrency/02_non_blocking`.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC The nearest idea in Delta or Spark is a bucketed table. The difference is that Hudi uses the buckets for **writes**, to route updates.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Bucket index = calculated location. The tagging cost is constant.
# MAGIC 2. The bucket count is the hard decision. Skewed or growing partitions make it harder.
# MAGIC 3. It is a requirement for non-blocking concurrency.
# MAGIC
# MAGIC **Next:** `03_read_indexes`
