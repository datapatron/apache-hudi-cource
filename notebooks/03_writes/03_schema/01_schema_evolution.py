# Databricks notebook source
# MAGIC %md
# MAGIC # Schema evolution
# MAGIC **Goal:** know which changes are safe, which need a special mode, and where the catalog surprises you.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Schema evolution on write
# MAGIC **Concept.** This is the default mode, and it is meant for backwards-compatible changes:
# MAGIC
# MAGIC | Change | Allowed? |
# MAGIC |---|---|
# MAGIC | Add a nullable column at the end | Yes |
# MAGIC | Widen a type (int → long → float → double → string) | Yes |
# MAGIC | Add a non-nullable column | No |
# MAGIC | Narrow a type | No |
# MAGIC | Rename or drop a column | Not in this mode |
# MAGIC
# MAGIC A DataFrame write with a new column evolves the table by itself. You do not need an option like Delta's `mergeSchema`.
# MAGIC
# MAGIC **What the code does.** It writes a batch with a new column `tip`, and with `fare` widened from int to double.

# COMMAND ----------

fresh_db("schema")
spark.sql("""CREATE TABLE trips (id INT, rider STRING, fare INT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO trips VALUES (1, 'asha', 10, 1), (2, 'ben', 20, 1)")
path = table_dir("trips")
write_hudi(spark.sql("SELECT 3 AS id, 'carla' AS rider, 30.5D AS fare, 2L AS ts, 1.5D AS tip"), "trips")
by_path = plain(spark.read.format("hudi").load(path))
by_path.printSchema()
by_path.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The catalog does not follow
# MAGIC **Concept.** The write above went to the **path**. Hudi knows the new schema, but the catalog entry `trips` still says `fare INT` and has no `tip`. In production, **Hive or Glue sync** updates the catalog after each commit (`hoodie.datasource.hive_sync.*`). Without a sync, SQL users see an old schema, or errors.
# MAGIC
# MAGIC **What the code does.** It reads by name, which fails here because the file has a double and the catalog says int. Then it registers the path again.

# COMMAND ----------

expect_error(lambda: spark.table("trips").collect())
spark.sql(f"CREATE TABLE trips_v2 USING hudi LOCATION '{path}'")
plain("trips_v2").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **In practice:** change the schema with `ALTER TABLE` when you work with SQL, or let one job write and sync the catalog.
# MAGIC
# MAGIC ## 3. Missing columns
# MAGIC **Concept.** What if a batch does **not** contain a column of the table? By default the write fails. That is good protection against broken sources. Two settings change it:
# MAGIC
# MAGIC | Setting | Effect |
# MAGIC |---|---|
# MAGIC | `hoodie.write.set.null.for.missing.columns=true` | Fills the missing column with null |
# MAGIC | `hoodie.datasource.write.schema.allow.auto.evolution.column.drop=true` | Accepts that the column is gone from the table |
# MAGIC
# MAGIC **Careful with the first one** in an upsert: the null **replaces** the stored value.

# COMMAND ----------

incomplete = spark.sql("SELECT 1 AS id, 'asha' AS rider, 5L AS ts")
expect_error(lambda: write_hudi(incomplete, "trips_v2"))
write_hudi(incomplete, "trips_v2", hoodie__write__set__null__for__missing__columns="true")
plain("trips_v2").show()

# COMMAND ----------

# MAGIC %md
# MAGIC Trip 1 lost its fare. If you want to keep it, use a `MERGE` that sets only the columns you have.
# MAGIC
# MAGIC ## 4. Rename and drop: schema on read
# MAGIC **Concept.** Renaming needs more than names, because old files contain the old name. With `hoodie.schema.on.read.enable=true`, Hudi keeps a history of schemas with **column ids**, like Iceberg, and translates old files while reading.
# MAGIC
# MAGIC Two warnings:
# MAGIC - The docs still call this feature **experimental**, and it cannot be turned off again for a table.
# MAGIC - In Hudi 1.2.1 the rename also needs the "column drop" setting from section 3. Otherwise the schema check stops it.
# MAGIC
# MAGIC **What the code does.** It renames and drops a column on a new table. No file is rewritten.

# COMMAND ----------

spark.sql("SET hoodie.schema.on.read.enable=true")
spark.sql("SET hoodie.datasource.write.schema.allow.auto.evolution.column.drop=true")
spark.sql("""CREATE TABLE people (id INT, name STRING, note STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO people VALUES (1, 'Asha', 'vip', 1)")
spark.sql("ALTER TABLE people RENAME COLUMN name TO full_name")
spark.sql("ALTER TABLE people DROP COLUMN note")
spark.sql("INSERT INTO people VALUES (2, 'Ben', 1)")
plain("people").show()
spark.sql("RESET hoodie.schema.on.read.enable")
spark.sql("RESET hoodie.datasource.write.schema.allow.auto.evolution.column.drop")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta and Iceberg
# MAGIC | | Delta | Iceberg | Hudi |
# MAGIC |---|---|---|---|
# MAGIC | Add a column | `mergeSchema` or `ALTER` | `ALTER` | Automatic in DataFrame writes, or `ALTER` |
# MAGIC | Rename, drop | Column mapping | Always, by column id | Schema on read, experimental |
# MAGIC | Partition evolution | Liquid clustering changes keys freely | Yes, metadata only | No. Folders are fixed. Use expression indexes or rewrite. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Safe by default: add nullable columns, widen types.
# MAGIC 2. The catalog schema needs a sync.
# MAGIC 3. Renames and drops need schema on read. For a critical table, a view on top is the safer choice.
# MAGIC
# MAGIC **Next:** `../04_concurrency/01_occ_and_locks`
