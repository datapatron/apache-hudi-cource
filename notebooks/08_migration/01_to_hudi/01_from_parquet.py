# Databricks notebook source
# MAGIC %md
# MAGIC # Move a Parquet table to Hudi
# MAGIC **Goal:** compare the three ways, choose one, and prove that no data was lost.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The three ways
# MAGIC | Way | Rewrites data? | You get | Use it for |
# MAGIC |---|---|---|---|
# MAGIC | **A. Full rewrite** (`bulk_insert` or `CREATE TABLE AS SELECT`) | Yes | Clean files, good size, sorted, all features | Most tables |
# MAGIC | **B. Bootstrap, metadata only** | No. Writes small "skeleton" files with keys next to the old files | Fast start, upserts work, old files stay in use | Very large tables where a rewrite is too expensive |
# MAGIC | **C. Only new partitions** are Hudi | No | History stays plain Parquet, and Hudi functions do not work on it | Append-only history that nobody changes |
# MAGIC
# MAGIC **What the code does.** It creates the old table: partitioned Parquet with 90,000 orders.

# COMMAND ----------

fresh_db("mig")
source = f"{LAB_DIR}/legacy_orders"
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")     # see "Lab notes" in section 5
(spark.range(90_000).selectExpr("id", "id * 0.5D AS amount", "timestamp_seconds(1700000000 + id) AS updated_at",
                                "concat('r', id % 3) AS region")
      .write.mode("overwrite").partitionBy("region").parquet(source))
spark.conf.unset("spark.sql.parquet.outputTimestampType")
legacy = spark.read.parquet(source)
print("Rows:", legacy.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Check the key first
# MAGIC **Concept.** A Parquet table has no key, but Hudi needs one. Most migrations fail here, not in the copy. Test your candidate:
# MAGIC
# MAGIC 1. Is it **never null**? A null key stops the write.
# MAGIC 2. Is it **unique**, per partition or globally?
# MAGIC 3. Does a record ever **move** to another partition?
# MAGIC
# MAGIC If duplicates exist, decide now: remove them with a rule, or extend the key. `bulk_insert` does **not** remove them.

# COMMAND ----------

checks = legacy.agg(F.count("*").alias("rows"), F.countDistinct("id").alias("different_keys"),
                    F.count(F.when(F.col("id").isNull(), 1)).alias("null_keys")).first()
print(checks)
assert checks["rows"] == checks["different_keys"] and checks["null_keys"] == 0, "Fix the key first"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Way A: rewrite, partition by partition
# MAGIC **Concept.** Create the table with the properties you want, and load it with `bulk_insert`. For a large table, load **one partition (or month) at a time**. Each load is one commit. If the job stops, you continue with the next partition.
# MAGIC
# MAGIC To make a repeated load safe, use `insert_overwrite` for the partition: running it twice gives the same result.
# MAGIC
# MAGIC **What the code does.** It loads each region with `insert_overwrite`, and runs region `r1` twice on purpose.

# COMMAND ----------

spark.sql("""CREATE TABLE orders (id BIGINT, amount DOUBLE, updated_at TIMESTAMP, region STRING) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'updated_at') PARTITIONED BY (region)""")
for region in ("r0", "r1", "r1", "r2"):
    write_hudi(legacy.where(F.col("region") == region), "orders", operation="insert_overwrite")
    print(region, "loaded. Rows in the table:", spark.table("orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Compare old and new
# MAGIC **Concept.** A row count is not enough. Compare a **fingerprint** per partition: count plus the sum of a hash over all columns. The order of the rows does not matter for a sum.
# MAGIC
# MAGIC **What the code does.** It compares both tables and prints the partitions that differ.

# COMMAND ----------

def fingerprint(df):
    return df.groupBy("region").agg(F.count("*").alias("n"),
        F.sum(F.xxhash64("id", "amount", "updated_at").cast("decimal(38,0)")).alias("hash"))
a, b = fingerprint(legacy), fingerprint(plain("orders"))
print("Partitions that differ:", a.exceptAll(b).count() + b.exceptAll(a).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Way B: bootstrap without copying
# MAGIC **Concept.** `run_bootstrap` writes for each old Parquet file a **skeleton file** that holds only the Hudi columns (key, commit time, file name). A reader joins both files row by row. When a record is updated, Hudi rewrites that file group as a normal file, so the table changes step by step.
# MAGIC
# MAGIC Drawbacks:
# MAGIC - Reads are slower, because two files are joined.
# MAGIC - The **old files are now part of the Hudi table**. Do not delete or change them.
# MAGIC - Old problems stay: small files, bad sorting.
# MAGIC
# MAGIC **Lab notes (Hudi 1.2.1, Spark 4.0):**
# MAGIC - **Timestamps:** Spark writes timestamps in Parquet as `INT96` by default, and the bootstrap stopped with `INT96 is deprecated`. Most old Spark tables have such files. Here the source was written with `TIMESTAMP_MICROS`. If your files use `INT96`, choose way A.
# MAGIC - The call worked only with the column and partition statistics switched off.
# MAGIC - The selector for a *full record* bootstrap failed. For a full copy, way A is simpler anyway.
# MAGIC
# MAGIC **What the code does.** It bootstraps the same source, registers the result as a table, and updates one order.

# COMMAND ----------

for name in ("column", "partition"):
    spark.sql(f"SET hoodie.metadata.index.{name}.stats.enable=false")
target = f"{WAREHOUSE}/mig.db/orders_boot"
spark.sql(f"""CALL run_bootstrap(table => 'orders_boot', table_type => 'COPY_ON_WRITE',
    bootstrap_path => '{source}', base_path => '{target}', rowKey_field => 'id',
    partition_path_field => 'region', parallelism => 2, bootstrap_overwrite => true,
    selector_class => 'org.apache.hudi.client.bootstrap.selector.MetadataOnlyBootstrapModeSelector')""").show()
spark.sql(f"CREATE TABLE orders_boot USING hudi LOCATION '{target}'")
print("Rows:", spark.table("orders_boot").count())
spark.sql("UPDATE orders_boot SET amount = -1 WHERE id = 7")
plain(spark.table("orders_boot").where("id IN (7, 10)").select("id", "amount", "region")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It shows which physical file each record comes from. File names of the bootstrap contain the special instant `00000000000001`. The updated file group has a normal instant.

# COMMAND ----------

(spark.table("orders_boot").groupBy(F.col("_hoodie_commit_time").alias("commit_time")).count().show(truncate=False))
data_files("orders_boot").groupBy("instant").agg(F.count("*").alias("files")).show(truncate=False)
for name in ("column", "partition"):
    spark.sql(f"RESET hoodie.metadata.index.{name}.stats.enable")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The switch-over plan
# MAGIC 1. Load the history with way A (or B), one partition at a time.
# MAGIC 2. Write **both** tables for some days, from the same input.
# MAGIC 3. Compare fingerprints per partition every day.
# MAGIC 4. Move the readers, one team at a time. A view with a stable name makes this a one-line change.
# MAGIC 5. Stop the old writer. Keep the old data until the agreed date. With a bootstrap, keep it for ever.
# MAGIC 6. Set up table services and alerts **before** the first day in production.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Check the key before you copy anything.
# MAGIC 2. A rewrite per partition with `insert_overwrite` can be repeated safely.
# MAGIC 3. A metadata-only bootstrap is fast, but the table depends on the old files.
# MAGIC
# MAGIC **Next:** `02_from_delta`
