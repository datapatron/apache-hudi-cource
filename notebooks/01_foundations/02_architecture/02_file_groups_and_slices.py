# Databricks notebook source
# MAGIC %md
# MAGIC # File groups and file slices
# MAGIC **Goal:** explain how Hudi stores versions of data, and watch a file group grow.
# MAGIC
# MAGIC ```
# MAGIC partition
# MAGIC   └── file group  (fixed id, "home" of a set of keys)
# MAGIC         ├── file slice 1:  base file  +  log files
# MAGIC         └── file slice 2:  base file  +  log files      <- latest slice, what a query reads
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The key idea: a record has a home
# MAGIC **Concept.** When a key is first inserted, Hudi puts it into a **file group**. From then on, every update of that key goes to the **same** file group. Only clustering, or a move to another partition, changes that.
# MAGIC
# MAGIC This is the main difference from Delta and Iceberg. There, an update puts the new row version into any new file. In Hudi, the mapping *key → file group* is stable, so it can be **indexed**.
# MAGIC
# MAGIC **What the code does.** It creates a copy-on-write table with two partitions, then updates one row.

# COMMAND ----------

fresh_db("fg")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
spark.sql("""CREATE TABLE cow_trips (trip_id INT, rider STRING, fare DOUBLE, ts BIGINT, city STRING) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'trip_id', orderingFields = 'ts') PARTITIONED BY (city)""")
spark.sql("""INSERT INTO cow_trips VALUES (1, 'asha', 10.0, 1, 'chennai'), (2, 'ben', 20.0, 1, 'chennai'),
                                          (3, 'carla', 30.0, 1, 'lisbon')""")
spark.sql("UPDATE cow_trips SET fare = 11.0, ts = 2 WHERE trip_id = 1")
data_files("cow_trips").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** in `city=chennai`: one file group, two base files. The update rewrote the whole file as a **new slice**. The old slice stays for running queries and time travel, until the cleaner removes it. `lisbon` was not touched.
# MAGIC
# MAGIC ## 2. Read a base file name
# MAGIC **Concept.** The name tells you everything:
# MAGIC
# MAGIC `<file id>_<write token>_<instant>.parquet`
# MAGIC
# MAGIC | Part | Meaning |
# MAGIC |---|---|
# MAGIC | file id | The file group. It never changes. |
# MAGIC | write token | Spark partition, stage and attempt. It keeps retries apart. |
# MAGIC | instant | The requested time of the commit |
# MAGIC
# MAGIC So a reader needs a listing, the timeline and these names to know the current state.

# COMMAND ----------

name = data_files("cow_trips").where("partition = 'city=chennai'").orderBy(F.desc("instant")).first()["name"]
file_id, token, instant = name.replace(".parquet", "").split("_")
print(f"file id     : {file_id}\nwrite token : {token}\ninstant     : {instant}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Merge-on-read: base file plus logs
# MAGIC **Concept.** In a merge-on-read table, an update is appended to a **log file** in the same file group. The slice is now *base + logs*, and a query merges them.
# MAGIC
# MAGIC **What the code does.** Same data and update, plus a delete, on a merge-on-read table.

# COMMAND ----------

spark.sql("""CREATE TABLE mor_trips (trip_id INT, rider STRING, fare DOUBLE, ts BIGINT, city STRING) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'trip_id', orderingFields = 'ts') PARTITIONED BY (city)""")
spark.sql("""INSERT INTO mor_trips VALUES (1, 'asha', 10.0, 1, 'chennai'), (2, 'ben', 20.0, 1, 'chennai'),
                                          (3, 'carla', 30.0, 1, 'lisbon')""")
spark.sql("UPDATE mor_trips SET fare = 11.0, ts = 2 WHERE trip_id = 1")
spark.sql("DELETE FROM mor_trips WHERE trip_id = 2")
data_files("mor_trips").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** that the logs are hidden files (their name starts with a dot) and are below 1 KB, while the base file was not rewritten.
# MAGIC
# MAGIC In Hudi 1.x the time in a log file name is the instant of the **delta commit that wrote it**. In 0.x it was the instant of the base file. Which slice a log belongs to is now decided by completion time. This detail lets several writers append to one file group at the same time.
# MAGIC
# MAGIC ## 4. Look into a log file
# MAGIC **Concept.** A log file is a sequence of blocks: **data blocks** (Avro by default) with new row versions, and **delete blocks** with keys. There are also command blocks for rollbacks.

# COMMAND ----------

update_log = data_files("mor_trips").where("kind LIKE 'log%'").orderBy("instant").first()
pattern = f"{table_dir('mor_trips')}/{update_log['partition']}/{update_log['name']}"
row = spark.sql(f"CALL show_logfile_records(table => 'mor_trips', log_file_path_pattern => '{pattern}')").first()
print(json.dumps(json.loads(row[0]), indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Hudi's own view of file slices
# MAGIC **Concept.** `show_fsview_latest` and `show_fsview_all` print the file slices as Hudi sees them after applying the timeline. Use them in real tables, where you cannot list the folder by hand.

# COMMAND ----------

(spark.sql("CALL show_fsview_all(table => 'mor_trips', path_regex => '*/')")
    .select("partition", F.substring("file_id", 1, 8).alias("file_group"), "base_instant",
            "data_file_size", "num_delta_files", "total_delta_file_size").show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Question | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Unit of change | A data file | A file group |
# MAGIC | Where does an updated row go? | Any new file | The same file group |
# MAGIC | How is an old row hidden? | `remove` action, or a deletion vector | A newer slice, or a log record with the same key |
# MAGIC | What lists the current files? | The log | File names + timeline, cached in the metadata table |
# MAGIC
# MAGIC **The trade-off.** A stable home makes keyed updates cheap. The cost is an index to maintain, and less freedom to reorganise data: clustering has to create new file groups and update the index.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. File **group** = home of a set of keys. File **slice** = one version of it: a base file plus its logs.
# MAGIC 2. Copy-on-write makes a new base file. Merge-on-read adds a log file.
# MAGIC 3. A key lives in one file group at a time. That is what makes indexing possible.
# MAGIC
# MAGIC **Next:** `03_table_types_and_queries`
