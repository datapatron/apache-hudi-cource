# Databricks notebook source
# MAGIC %md
# MAGIC # Learn Apache Hudi with PySpark on Databricks
# MAGIC A hands-on course for people who already know Spark and Delta Lake. Every code cell has an explanation above it, and new ideas are compared with Delta.
# MAGIC
# MAGIC **Versions:** Apache Hudi 1.2.1 and Apache Spark 4.0.5 in the lab. Facts about Hudi and Databricks were checked in December 2026.
# MAGIC
# MAGIC ## How the lab works
# MAGIC Databricks does not ship Hudi, and its documentation does not list Hudi as a supported table format. The Hudi JAR is built for open-source Spark, and Databricks Runtime is a modified Spark, so installing the JAR on a cluster can break in ways that nobody supports.
# MAGIC
# MAGIC So the notebooks start a **small, separate open-source Spark server on the driver** and point `spark` at it. You write normal PySpark in normal Databricks notebooks. Data is on the driver's local disk, and nothing in your workspace is touched.
# MAGIC
# MAGIC Three steps need something from you, and are skipped or shown as SQL text otherwise:
# MAGIC - `07/02_interoperability`: the path of an XTable JAR that you build once.
# MAGIC - `07`: SQL that you copy into your Databricks session, to load or register a table.
# MAGIC - `08/02_from_delta`: the name of a Delta table, if you want to export your own data.
# MAGIC
# MAGIC ## Which compute to use
# MAGIC - **Recommended:** a single-node cluster, access mode **Dedicated**, Databricks Runtime **17.3 LTS** or later, with 16 GB of memory or more.
# MAGIC - The driver needs internet access to PyPI and Maven Central. If Maven Central is blocked, see the configuration cell in `lab_setup`.
# MAGIC - **Serverless and Free Edition:** not tested. They limit internet access and background processes, so the lab may not start there.
# MAGIC - Any computer with Python and Java 17 or 21 also works for the lab folders, because the lab is only open-source Spark.
# MAGIC
# MAGIC In the lab, use Python cells with `spark.sql(...)`. A `%sql` cell goes to Databricks and does not see the lab tables. Use `.show()`, because `display()` is meant for the Databricks session.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that the lab works
# MAGIC The next cell starts the lab. The first run downloads about 550 MB and takes a few minutes. Later notebooks on the same cluster connect in seconds.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ./lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC Now create a table, change it and read its timeline. If you see two completed commits below, everything works.

# COMMAND ----------

fresh_db("hello")
spark.sql("CREATE TABLE world (id INT, name STRING) USING hudi TBLPROPERTIES (primaryKey = 'id')")
spark.sql("INSERT INTO world VALUES (1, 'Hudi'), (2, 'Delta')")
spark.sql("DELETE FROM world WHERE id = 2")
plain("world").show()
timeline("world").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Course map
# MAGIC | Folder | Sub-topics | You can then explain |
# MAGIC |---|---|---|
# MAGIC | `01_foundations` | basics, architecture | Timeline, file groups, table types, metadata table |
# MAGIC | `02_keys_and_indexes` | keys, indexes | How Hudi finds a record, and which version wins |
# MAGIC | `03_writes` | operations, file sizing, schema, concurrency, streaming | Every write path and what can conflict |
# MAGIC | `04_reads` | time travel, incremental | Undo, incremental pulls, CDC |
# MAGIC | `05_table_services` | compaction, clustering, cleaning, monitoring | How to keep a table healthy |
# MAGIC | `06_versions` | table versions, new types | What changed in 1.x, and how to upgrade |
# MAGIC | `07_databricks` | options, interoperability | How to use Hudi data on Databricks |
# MAGIC | `08_migration` | to Hudi | How to move existing tables |
# MAGIC | `09_capstone` | project | A complete CDC pipeline |
# MAGIC | `10_interview_questions` | by topic, comparison, scenarios, practice | Your answers, under pressure |
# MAGIC
# MAGIC ## Suggested plans
# MAGIC **Interview soon (about 6 hours):** `01/02_architecture` (all four), `02/01_keys`, `02/02_indexes/01`, `03/01_operations/01`, `03/04_concurrency` (both), `04/02_incremental/01`, `05/01_compaction`, `05/03_cleaning`, then `10/01_by_topic` and `10/04_practice/01_trap_questions`.
# MAGIC
# MAGIC **Full course:** in folder order. After each topic folder, do its interview notebook in `10/01_by_topic`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Troubleshooting
# MAGIC | Problem | What to do |
# MAGIC |---|---|
# MAGIC | "The lab server did not start" | Read the log lines in the error. The full log is in `/tmp/hudi_lab/server.log`. |
# MAGIC | A download fails | Check internet access from the cluster. For the JAR, use `JAR_DIR` in `lab_setup`. |
# MAGIC | "Column" or "DataFrame" type errors | You imported `functions` again. Use the `F` and `Window` that the lab defines. |
# MAGIC | A notebook is in a strange state | Run it from the top. `fresh_db` drops and recreates its database. |
# MAGIC | You want your Databricks session back | It is in the variable `dbx_spark`. |
# MAGIC | You want to start over | Restart the cluster. The lab lives in `/tmp` only. |
# MAGIC
# MAGIC ## Main sources
# MAGIC - Apache Hudi: [docs](https://hudi.apache.org/docs/overview), [technical specification](https://hudi.apache.org/learn/tech-specs), [release 1.2 notes](https://hudi.apache.org/releases/release-1.2/), [release 1.1 notes](https://hudi.apache.org/releases/release-1.1/), [configurations](https://hudi.apache.org/docs/configurations)
# MAGIC - Interoperability: [Apache XTable](https://xtable.apache.org/docs/features-and-limitations/), [XTable and Unity Catalog](https://xtable.apache.org/docs/unity-catalog/)
# MAGIC - Databricks: [Unity Catalog requirements and formats](https://docs.databricks.com/aws/en/data-governance/unity-catalog/requirements)
