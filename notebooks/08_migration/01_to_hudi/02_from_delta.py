# Databricks notebook source
# MAGIC %md
# MAGIC # From Delta to Hudi
# MAGIC **Goal:** know when this makes sense, what has to be translated, and why "just convert the metadata" is not a migration.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Should you do it?
# MAGIC **Concept.** On Databricks, usually **not**: you would lose managed tables, predictive optimization and Unity Catalog features. Good reasons exist outside Databricks:
# MAGIC
# MAGIC - The platform changes to open-source Spark, Flink or EMR.
# MAGIC - Very frequent upserts from **Flink**, with a bucket or record index.
# MAGIC - Many incremental consumers that need record-level changes without setup.
# MAGIC
# MAGIC If other engines only need to **read** the data, do not move it. Use Delta with Iceberg reads (UniForm), or Delta Sharing.
# MAGIC
# MAGIC ## 2. Metadata only: XTable from Delta to Hudi
# MAGIC **Concept.** XTable can also write `.hoodie` next to a Delta table. In a test for this course (XTable 0.6.0-SNAPSHOT), Hudi 1.2.1 could read the result, but the table properties showed:
# MAGIC
# MAGIC | Property | Value | Meaning |
# MAGIC |---|---|---|
# MAGIC | `hoodie.table.recordkey.fields` | empty | **No key**, so no real upserts |
# MAGIC | `hoodie.populate.meta.fields` | `false` | No `_hoodie_` columns |
# MAGIC | `hoodie.table.version` | `6` | Old layout |
# MAGIC | `hoodie.table.type` | `COPY_ON_WRITE` | No merge-on-read |
# MAGIC
# MAGIC So this is a good way to give Hudi **readers** access. It is not a base for Hudi **writers**. An `UPDATE` in the lab stopped with a configuration conflict. For a real move, write the data again.
# MAGIC
# MAGIC ## 3. What has to be translated
# MAGIC | Delta | Hudi | Attention |
# MAGIC |---|---|---|
# MAGIC | No key | `primaryKey` | Find and test one |
# MAGIC | `MERGE ... WHEN MATCHED AND s.ts > t.ts` | `orderingFields = 'ts'` and an upsert | The rule moves from the query into the table |
# MAGIC | Deletion vectors | `type = 'mor'` | You must plan compaction |
# MAGIC | Liquid clustering, `ZORDER` | Clustering with an order | A service that you run |
# MAGIC | `VACUUM` with 7 days | Cleaner by hours | The default of 10 commits is much shorter |
# MAGIC | Change Data Feed | `hoodie.table.cdc.enabled` | Consumers must be rewritten: other columns, other position |
# MAGIC | Identity and generated columns, `CHECK` constraints | No direct equivalent. Pre-commit validators can check data | Calculate and test in the job |
# MAGIC | Version numbers | Instants | Old history does **not** move with the data |
# MAGIC
# MAGIC ## 4. Move the data
# MAGIC **Concept.** Your Databricks session can read Delta, and the lab session can write Hudi. The bridge is a **Parquet export** of one fixed Delta version. A fixed version makes the comparison possible while the source keeps changing.
# MAGIC
# MAGIC Never copy the Parquet files out of the Delta folder. Removed files and deletion vectors would be ignored, and you would get deleted rows back.
# MAGIC
# MAGIC **What the code does.** If you enter a table and a volume path, it exports your Delta table with the Databricks session. This part was not run on a real workspace. Without input it creates sample data, so that the rest of the notebook works.

# COMMAND ----------

DELTA_TABLE = ""        # for example "main.sales.orders"
VOLUME_PATH = ""        # for example "/Volumes/main/sales/export/orders"
KEY, ORDERING, PARTITION = "id", "updated_at", "region"

if DELTA_TABLE and VOLUME_PATH:
    version = dbx_spark.sql(f"DESCRIBE HISTORY {DELTA_TABLE} LIMIT 1").first()["version"]
    dbx_spark.sql(f"SELECT * FROM {DELTA_TABLE} VERSION AS OF {version}").write.mode("overwrite").parquet(VOLUME_PATH)
    export = VOLUME_PATH
    print("Exported version", version)
else:
    export = f"{LAB_DIR}/delta_export"
    (spark.range(30_000).selectExpr("id", "round(id * 0.7D, 2) AS amount", "timestamp_seconds(1700000000 + id) AS updated_at",
                                    "concat('r', id % 3) AS region").write.mode("overwrite").parquet(export))
    print("Using sample data")
exported = spark.read.parquet(export)
exported.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It checks the key and creates the Hudi table from the export. The column types are taken over from the DataFrame.

# COMMAND ----------

fresh_db("fromdelta")
rows, keys = exported.count(), exported.select(KEY).distinct().count()
assert rows == keys, f"{rows - keys} duplicate keys. Fix them first."
exported.limit(0).createOrReplaceTempView("shape")
other_columns = [c for c in exported.columns if c != PARTITION]
spark.sql(f"""CREATE TABLE orders USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = '{KEY}', orderingFields = '{ORDERING}')
PARTITIONED BY ({PARTITION}) AS SELECT {', '.join(other_columns)}, {PARTITION} FROM shape""")
write_hudi(exported.select(*other_columns, PARTITION), "orders", operation="bulk_insert")
print("Rows in Hudi:", spark.table("orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Catch up with the changes since the export
# MAGIC **Concept.** While you copied, the source received new changes. Read them from the Delta **Change Data Feed**, starting with the version after the export, and upsert them. Because of the ordering field, it does not matter if some changes arrive twice or late.
# MAGIC
# MAGIC Mapping: `insert` and `update_postimage` become an upsert, `delete` becomes a row with `_hoodie_is_deleted = true`, and `update_preimage` is dropped.
# MAGIC
# MAGIC **What the code does.** It uses a small sample that has the shape of a change feed: one update, one delete, one insert, and one old image.

# COMMAND ----------

feed = spark.createDataFrame(
    [(1, 0.7, "2026-12-01 10:00:00", "r1", "update_preimage"), (1, 111.0, "2026-12-01 10:00:01", "r1", "update_postimage"),
     (2, 1.4, "2026-12-01 10:00:02", "r2", "delete"), (90001, 5.0, "2026-12-01 10:00:03", "r0", "insert")],
    "id long, amount double, updated_at string, region string, _change_type string")
changes = (feed.where("_change_type <> 'update_preimage'")
               .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
               .withColumn("_hoodie_is_deleted", F.col("_change_type") == "delete")
               .select("id", "amount", "updated_at", "region", "_hoodie_is_deleted"))
write_hudi(changes, "orders")
spark.sql("SELECT id, amount, region FROM orders WHERE id IN (1, 2, 90001) ORDER BY id").show()
print("Rows:", spark.table("orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC Order 2 is gone, order 1 is changed, and order 90001 is new. The row count is the same as before (one more, one less).
# MAGIC
# MAGIC ## 6. Finish
# MAGIC Compare fingerprints per partition against the Delta version that you caught up to (function in `01_from_parquet`), run both pipelines in parallel for some days, then move readers and stop the old writer.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. On Databricks there is rarely a good reason to leave Delta. Say this in an interview before you explain how.
# MAGIC 2. A metadata conversion gives readers access, but no key and so no upserts.
# MAGIC 3. Export a fixed version, load it, and catch up with the change feed.
# MAGIC
# MAGIC **Next:** `../../09_capstone/01_project/01_cdc_pipeline`
