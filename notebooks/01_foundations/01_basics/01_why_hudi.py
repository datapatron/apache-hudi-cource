# Databricks notebook source
# MAGIC %md
# MAGIC # Why Hudi exists
# MAGIC **Goal:** explain in two minutes what Hudi is for, and see the difference in a small test.
# MAGIC
# MAGIC **In one sentence:** Hudi is a table format **plus** a storage engine, built for tables that receive frequent updates by key.
# MAGIC
# MAGIC It started at Uber in 2016. Trips change after they are created (fare, status, rating), and rewriting whole partitions every few hours was too slow. The name was *Hadoop Upserts Deletes and Incrementals*, and those three words are still the best summary.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The problem: update a few rows in plain Parquet
# MAGIC **Concept.** Parquet files cannot be changed. To update 3 rows, you must find the files, rewrite them, and make sure nobody reads a half-finished result. Plain Spark on Parquet gives you none of that.
# MAGIC
# MAGIC **What the code does.** It writes 3,000 trips as Parquet, then applies 3 updates in the only way available: join, and rewrite everything.

# COMMAND ----------

plain_path = f"{LAB_DIR}/plain_trips"
trips = spark.range(3000).select(F.col("id").alias("trip_id"),
                                 F.concat(F.lit("city_"), (F.col("id") % 3).cast("string")).alias("city"),
                                 (F.col("id") * 0.1).alias("fare"), F.lit(1).cast("long").alias("ts"))
trips.write.mode("overwrite").parquet(plain_path)

changes = spark.createDataFrame([(5, "city_2", 99.0, 2), (17, "city_2", 98.0, 2), (3000, "city_0", 97.0, 2)],
                                "trip_id long, city string, fare double, ts long")
old = spark.read.parquet(plain_path)
result = old.join(changes, "trip_id", "left_anti").unionByName(changes)
result.write.mode("overwrite").parquet(plain_path + "_v2")
print("Rows written to change 3 rows:", spark.read.parquet(plain_path + "_v2").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The same change in Hudi
# MAGIC **Concept.** You give Hudi a **record key** (`trip_id`) and an **ordering field** (`ts`). Then you send only the changes. Hudi looks up where each key lives, updates it, and inserts the rest. This is an **upsert**.
# MAGIC
# MAGIC **What the code does.** It loads the same 3,000 trips into a merge-on-read table, then upserts the 3 changes. The write options are explained in the next notebook.

# COMMAND ----------

fresh_db("why")
options = {"hoodie.table.name": "trips",
           "hoodie.datasource.write.recordkey.field": "trip_id",
           "hoodie.table.ordering.fields": "ts",
           "hoodie.datasource.write.table.type": "MERGE_ON_READ"}
path = f"{WAREHOUSE}/why.db/trips"

trips.write.format("hudi").options(**options).option("hoodie.datasource.write.operation", "bulk_insert").mode("overwrite").save(path)
changes.write.format("hudi").options(**options).option("hoodie.datasource.write.operation", "upsert").mode("append").save(path)

hudi_trips = spark.read.format("hudi").load(path)
print("Rows in the table:", hudi_trips.count())
plain(hudi_trips.where("trip_id IN (5, 17, 3000)")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. How much did the upsert write?
# MAGIC **Concept.** On a merge-on-read table, updates go to small **log files** next to the Parquet files. The big files are not rewritten. A background job called **compaction** merges them later.
# MAGIC
# MAGIC **What the code does.** It registers the folder as a table and lists the physical files. Compare the size of the `log` files with the `base` files.

# COMMAND ----------

spark.sql(f"CREATE TABLE trips USING hudi LOCATION '{path}'")
data_files("trips").select("file_group", "instant", "kind", "bytes").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** two things.
# MAGIC - The base files are more than 400 KB, although they hold few rows. Each one carries a **bloom filter** for its keys, sized for 60,000 keys by default. It helps Hudi find keys. In real tables with 100 MB files this overhead is small.
# MAGIC - The upsert touched only some file groups. The two updates went to a log file. The new trip 3000 was an insert, and Hudi packed it into an existing **small** file, so that one base file was written again. This is automatic file sizing.
# MAGIC
# MAGIC ## 4. Read only what changed
# MAGIC **Concept.** Hudi stamps every row with the commit that wrote it (`_hoodie_commit_time`). So a downstream job can ask: *give me the rows that changed after commit X*. This is an **incremental query**, and it was a goal of Hudi from the first day.
# MAGIC
# MAGIC **What the code does.** It takes the completion time of the first commit and asks for everything after it.

# COMMAND ----------

first_commit = timeline("trips").first()["completed_time"]
plain(spark.sql(f"SELECT * FROM hudi_table_changes('why.trips', 'latest_state', '{first_commit}')")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## What Hudi gives you
# MAGIC | Capability | What it means |
# MAGIC |---|---|
# MAGIC | Atomic commits | Readers see all of a write or nothing |
# MAGIC | Record keys and **indexes** | Fast "where is this key?" for upserts and deletes |
# MAGIC | Two **table types** | Copy-on-write for reads, merge-on-read for writes |
# MAGIC | **Table services** | Cleaning, compaction and clustering are part of the engine, and can run inside the writer |
# MAGIC | Incremental and CDC queries | Read only changes |
# MAGIC | Time travel, savepoints, restore | Undo |
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Starting idea | A transaction log on Parquet | A keyed store with upserts |
# MAGIC | Primary key | Not required, informational on Databricks | **Central**: every record has a key |
# MAGIC | Finding rows for a `MERGE` | Join, with file skipping | **Index** lookup, then write |
# MAGIC | Maintenance | You run `OPTIMIZE` and `VACUUM`, or predictive optimization does | Services run with the writer by default (cleaning) or by config |
# MAGIC | Typical home | Databricks, Spark | Streaming and CDC ingestion with Spark or Flink |
# MAGIC
# MAGIC ## When not to choose Hudi
# MAGIC - Append-only data with no keys: you pay for features you do not use.
# MAGIC - A Databricks-only platform: Databricks documents no Hudi support (see `07_databricks`).
# MAGIC - A small team without time to tune: Hudi has more settings than Delta or Iceberg. This is its main drawback.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Hudi = table format + indexes + table services.
# MAGIC 2. Choose it for frequent **keyed upserts**, CDC and incremental pulls.
# MAGIC 3. The price is more concepts and more tuning.
# MAGIC
# MAGIC **Next:** `02_first_table`
