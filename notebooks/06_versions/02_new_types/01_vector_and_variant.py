# Databricks notebook source
# MAGIC %md
# MAGIC # New in 1.2: vectors, VARIANT and BLOB
# MAGIC **Goal:** know what the new types are for, try two of them, and judge how mature they are.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Overview
# MAGIC Hudi 1.2 added types for AI and semi-structured data:
# MAGIC
# MAGIC | Type | For | Status in this lab (1.2.1, Spark 4.0) |
# MAGIC |---|---|---|
# MAGIC | `VECTOR(n)` | Embeddings and similarity search | Works in SQL |
# MAGIC | `VARIANT` | JSON with changing structure | Works in SQL: create, insert, update, read |
# MAGIC | `BLOB` | Images, documents, audio: stored in the table, or as a reference to a file | Not tried here |
# MAGIC
# MAGIC These features are new. Test them with your own data before you plan a product around them.
# MAGIC
# MAGIC **Compared with Databricks:** `VARIANT` is a normal Delta feature there, and similarity search is a separate service (AI Search, formerly Vector Search) with its own index.
# MAGIC
# MAGIC ## 2. Vectors and similarity search
# MAGIC **Concept.** An **embedding** is a list of numbers that represents the meaning of a text or an image. Similar meanings have vectors that point in similar directions. `hudi_vector_search(table, column, query_vector, k)` returns the `k` nearest rows and adds the column `_hudi_distance`. Smaller is more similar.
# MAGIC
# MAGIC **What the code does.** It stores four tiny vectors and searches the two nearest. Real embeddings have hundreds of dimensions. The merger class in the properties is needed because vector columns use Spark's own record format.

# COMMAND ----------

fresh_db("newtypes")
spark.sql("""CREATE TABLE docs (id INT, title STRING, emb VECTOR(3)) USING hudi
TBLPROPERTIES (type = 'cow', primaryKey = 'id',
  'hoodie.write.record.merge.custom.implementation.classes' = 'org.apache.hudi.DefaultSparkRecordMerger')""")
spark.sql("""INSERT INTO docs VALUES
  (1, 'Cats',    array(CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT), CAST(0.0 AS FLOAT))),
  (2, 'Kittens', array(CAST(0.9 AS FLOAT), CAST(0.2 AS FLOAT), CAST(0.0 AS FLOAT))),
  (3, 'Cars',    array(CAST(0.0 AS FLOAT), CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT))),
  (4, 'Taxes',   array(CAST(0.0 AS FLOAT), CAST(0.0 AS FLOAT), CAST(1.0 AS FLOAT)))""")
(spark.sql("""SELECT * FROM hudi_vector_search('newtypes.docs', 'emb',
              array(CAST(0.95 AS FLOAT), CAST(0.05 AS FLOAT), CAST(0.0 AS FLOAT)), 2)""")
      .select("id", "title", "_hudi_distance").orderBy("_hudi_distance").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. VARIANT
# MAGIC **Concept.** `VARIANT` stores JSON in a binary form. You keep the flexibility of JSON and avoid parsing text in every query. It fits a bronze layer, where the source can add fields at any time.
# MAGIC
# MAGIC - A field inside a VARIANT cannot be a record key, an ordering field or a partition column. Extract those into normal columns.
# MAGIC - If you always read the same field, a normal column is still better.
# MAGIC
# MAGIC **What the code does.** It writes two events with different structure and reads one field from each.

# COMMAND ----------

spark.sql("""CREATE TABLE raw_events (id INT, payload VARIANT, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("""INSERT INTO raw_events SELECT id, parse_json(json), 1L FROM VALUES
  (1, '{"type": "click", "page": "home"}'),
  (2, '{"type": "order", "amount": 25.5, "items": [1, 2]}') AS t(id, json)""")
spark.sql("""SELECT id, variant_get(payload, '$.type', 'string') AS type,
                    try_variant_get(payload, '$.amount', 'double') AS amount
             FROM raw_events ORDER BY id""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. File formats
# MAGIC **Concept.** The base file format is Parquet by default. ORC and HFile exist too (HFile is used inside the metadata table). Hudi 1.2 also adds **Lance**, a format made for random access to vectors and blobs. Hudi 1.1 made the **table format pluggable**: the Hudi write engine can produce another table format through a plugin.
# MAGIC
# MAGIC For the interview it is enough to say what problem these solve. Nobody expects you to have used them in production.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. 1.2 brings `VECTOR`, `VARIANT` and `BLOB`. They are new, so test before you rely on them.
# MAGIC 2. Vector search is a table function with a distance column.
# MAGIC 3. Keys, ordering fields and partitions must be normal columns.
# MAGIC
# MAGIC **Next:** `../../07_databricks/01_options/01_hudi_and_databricks`
