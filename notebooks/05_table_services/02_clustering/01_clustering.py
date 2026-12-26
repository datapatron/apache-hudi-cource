# Databricks notebook source
# MAGIC %md
# MAGIC # Clustering: file sizes and data layout
# MAGIC **Goal:** join small files and sort data for faster filters, and know what happens to writers at the same time.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Why a separate service?
# MAGIC **Concept.** Ingestion and queries want different layouts. Ingestion groups data by **arrival**. Queries filter by **customer** or **region**. Clustering rewrites file groups in a better order, later and independent of the ingestion.
# MAGIC
# MAGIC It solves two problems:
# MAGIC 1. **Many small files**, for example from `bulk_insert`.
# MAGIC 2. **Poor skipping:** if every file contains every customer, min/max statistics exclude nothing.
# MAGIC
# MAGIC **What the code does.** It loads 12 small files in random order. `bulk_insert` does not look for small files, so every load adds new ones.

# COMMAND ----------

fresh_db("cluster")
def load_rides(table):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT, rider INT, fare DOUBLE) USING hudi
    TBLPROPERTIES (type = 'cow', primaryKey = 'id')""")
    for i in range(3):
        batch = spark.range(i * 40_000, (i + 1) * 40_000).selectExpr(
            "id", "CAST(rand(7) * 1000 AS INT) AS rider", "round(rand(9) * 100, 2) AS fare")
        write_hudi(batch, table, operation="bulk_insert",
                   hoodie__bulkinsert__shuffle__parallelism=4, hoodie__bulkinsert__sort__mode="NONE")

load_rides("rides")
print("Files:", data_files("rides").count())
print("Scan for one rider:", scan_report(spark.table("rides").where("rider = 42")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run clustering with an order
# MAGIC **Concept.** `run_clustering` schedules a plan and runs it.
# MAGIC
# MAGIC - The **plan** selects file groups smaller than `hoodie.clustering.plan.strategy.small.file.limit` (300 MB) and builds groups of files.
# MAGIC - The **execution** reads them, sorts them, and writes files of about `hoodie.clustering.plan.strategy.target.file.max.bytes` (1 GB).
# MAGIC - The result is a `replacecommit`: new file groups **replace** old ones. This is different from compaction, where the file group stays the same.
# MAGIC
# MAGIC **What the code does.** It clusters by `rider`. In this small lab, the target size is lowered so that several files are written.

# COMMAND ----------

spark.sql("SET hoodie.clustering.plan.strategy.target.file.max.bytes=1048576")
spark.sql("SET hoodie.clustering.plan.strategy.max.num.groups=30")
spark.sql("CALL run_clustering(table => 'rides', order => 'rider')").show(truncate=False)
spark.sql("REFRESH TABLE rides")
current = spark.table("rides").select("_hoodie_file_name").distinct().count()
print("Files in the current version:", current, "  Physical files:", data_files("rides").count())
print("Scan for one rider:", scan_report(spark.table("rides").where("rider = 42")))
timeline("rides").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC The query reads fewer files, because each file now holds a small range of riders. The old files still exist until the cleaner removes them.
# MAGIC
# MAGIC ## 3. Linear, Z-order or Hilbert
# MAGIC **Concept.** `hoodie.layout.optimize.strategy`:
# MAGIC
# MAGIC | Strategy | Good for |
# MAGIC |---|---|
# MAGIC | `linear` (default) | Filters on the first sort column, or on all columns from left to right |
# MAGIC | `z-order` | Two to four columns, filtered separately |
# MAGIC | `hilbert` | Like Z-order, and usually keeps nearby values together a bit better |
# MAGIC
# MAGIC This is the same decision as `ZORDER` or liquid clustering in Delta. The difference: Hudi applies the order only when the clustering service runs. Liquid clustering is a table property that `OPTIMIZE` follows.
# MAGIC
# MAGIC **The trap: two columns with different types.** By default (`hoodie.layout.optimize.curve.build.method = direct`), Hudi mixes the **raw bits** of the values. An `INT` and a `DOUBLE` use their bits very differently, so one column can win completely. The method `sample` first converts the values to **ranks**, and both columns count equally. It costs an extra sampling step.
# MAGIC
# MAGIC **What the code does.** It clusters two new copies with Z-order, one with each method, and tests a filter on each column.

# COMMAND ----------

for method in ("direct", "sample"):
    table = f"rides_{method}"
    load_rides(table)
    spark.sql(f"""CALL run_clustering(table => '{table}', order => 'rider,fare', order_strategy => 'z-order',
                  options => 'hoodie.layout.optimize.curve.build.method={method}')""").collect()
    spark.sql(f"REFRESH TABLE {table}")
    total = spark.table(table).select("_hoodie_file_name").distinct().count()
    print(method, "files:", total,
          "| rider = 42 reads", scan_report(spark.table(table).where("rider = 42"))["files_read"],
          "| fare > 99.5 reads", scan_report(spark.table(table).where("fare > 99.5"))["files_read"])

# COMMAND ----------

# MAGIC %md
# MAGIC With `direct`, the filter on `rider` reads (nearly) every file. With `sample`, both filters skip most files. So always **measure** after you change a layout.
# MAGIC
# MAGIC ## 4. What if an update hits files that are being clustered?
# MAGIC **Concept.** Clustering moves records to other file groups. An update for the same file groups at the same time is a real conflict. The **update strategy** decides:
# MAGIC
# MAGIC | Strategy | Behaviour |
# MAGIC |---|---|
# MAGIC | `SparkRejectUpdateStrategy` (default) | The **update fails** if its file group is in a pending clustering plan |
# MAGIC | `SparkAllowUpdateStrategy` | The update continues, and the clustering fails at commit if they overlap |
# MAGIC
# MAGIC So with default settings, a pending clustering plan can stop your ingestion. Practical rules:
# MAGIC - Cluster only **older partitions** that receive no updates. Set the plan strategy, for example "skip the newest partitions" (`hoodie.clustering.plan.partition.filter.mode`).
# MAGIC - Watch plans that stay pending after a crash.
# MAGIC
# MAGIC **When is a plan created?** In this lab, a second call on an unchanged table created no new plan. That makes sense: there is nothing new to cluster. So the next cell first changes a row.
# MAGIC
# MAGIC **What the code does.** It schedules a plan without running it, and then tries to update a row in it.

# COMMAND ----------

spark.sql("UPDATE rides SET fare = 2.0 WHERE id = 6")
spark.sql("CALL run_clustering(table => 'rides', op => 'schedule', order => 'rider')").collect()
spark.sql("CALL show_clustering(table => 'rides')").show(truncate=60)
expect_error(lambda: spark.sql("UPDATE rides SET fare = 1.0 WHERE id = 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It finishes the pending plan. After that the update works.

# COMMAND ----------

spark.sql("CALL run_clustering(table => 'rides', op => 'execute')").collect()
spark.sql("REFRESH TABLE rides")
spark.sql("UPDATE rides SET fare = 1.0 WHERE id = 5")
spark.sql("SELECT id, fare FROM rides WHERE id = 5").show()
for key in ("target.file.max.bytes", "max.num.groups"):
    spark.sql(f"RESET hoodie.clustering.plan.strategy.{key}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Bucket index and clustering
# MAGIC With a bucket index, the file group is fixed by the hash of the key. Free clustering would break this rule. A **simple** bucket table can sort inside each bucket, and the **consistent hashing** bucket index uses clustering to split and merge buckets.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Hudi |
# MAGIC |---|---|---|
# MAGIC | Join small files | `OPTIMIZE` | Clustering, plus small-file handling at write time |
# MAGIC | Layout | `ZORDER`, liquid clustering | `linear`, `z-order`, `hilbert` |
# MAGIC | Conflict with updates | Often avoided with row-level concurrency on Databricks | The update is rejected by default |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Clustering replaces file groups. Compaction keeps them.
# MAGIC 2. Sort by the columns in your filters. For Z-order on different types, try the method `sample`, and measure.
# MAGIC 3. A pending plan blocks updates to its file groups. Cluster quiet partitions.
# MAGIC
# MAGIC **Next:** `../03_cleaning/01_cleaning_and_archival`
