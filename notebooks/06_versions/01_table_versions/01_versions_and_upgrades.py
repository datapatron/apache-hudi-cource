# Databricks notebook source
# MAGIC %md
# MAGIC # Table versions and upgrades
# MAGIC **Goal:** know the difference between library version and table version, and upgrade without breaking readers.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two version numbers
# MAGIC **Concept.** The **library version** is the JAR you run. The **table version** is the layout of the files under `.hoodie`, stored in `hoodie.properties`.
# MAGIC
# MAGIC | Library | Table version | Main changes |
# MAGIC |---|---|---|
# MAGIC | 0.14, 0.15 | 6 | Record level index in the metadata table, auto-generated keys |
# MAGIC | 1.0 | 8 | New timeline with completion times, LSM history, secondary and expression indexes, non-blocking concurrency |
# MAGIC | 1.1, 1.2 | 9 | Index versions, merge modes replace payload classes, pluggable table formats |
# MAGIC
# MAGIC In Delta, the comparable idea is the protocol: reader version, writer version and **table features**. Delta switches on single features. Hudi raises one number for the whole table.
# MAGIC
# MAGIC **What the code does.** It creates a table and reads its version from the properties file.

# COMMAND ----------

fresh_db("versions")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
def table_version(table):
    text = open(f"{table_dir(table)}/.hoodie/hoodie.properties").read()
    return re.search(r"hoodie.table.version=(\d+)", text)[1]

spark.sql("""CREATE TABLE cities (id INT, name STRING, ts BIGINT) USING hudi
TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts')""")
spark.sql("INSERT INTO cities VALUES (1, 'Chennai', 1), (2, 'Leeds', 1)")
spark.sql("UPDATE cities SET name = 'Leeds (UK)', ts = 2 WHERE id = 2")
print("Table version:", table_version("cities"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The trap: automatic upgrade
# MAGIC **Concept.** `hoodie.write.auto.upgrade = true` is the default. The **first write** with a new library upgrades the table. Readers with an old library then stop working. So "I only changed the JAR of one job" can break every other team.
# MAGIC
# MAGIC There is no automatic way back. The downgrade is a manual step.
# MAGIC
# MAGIC **What the code does.** It downgrades the table to version 8 on purpose. This is what you would do if an older reader must still use the table. A downgrade first compacts and rolls back open work, so plan time for it.

# COMMAND ----------

spark.sql("CALL downgrade_table(table => 'cities', to_version => 'EIGHT')").show()
print("Table version:", table_version("cities"))

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It writes with automatic upgrade switched **off** and with the old version as target. The table stays on version 8.

# COMMAND ----------

spark.sql("SET hoodie.write.auto.upgrade=false")
spark.sql("SET hoodie.write.table.version=8")
spark.sql("INSERT INTO cities VALUES (3, 'Lisbon', 3)")
print("After a write with auto upgrade off:", table_version("cities"))
spark.sql("RESET hoodie.write.auto.upgrade")
spark.sql("RESET hoodie.write.table.version")

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** Now one normal write with default settings. The table is upgraded, and nobody asked for it.

# COMMAND ----------

spark.sql("INSERT INTO cities VALUES (4, 'Pune', 4)")
print("After a write with the defaults:", table_version("cities"))
plain("cities").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A safe order for an upgrade from 0.x to 1.x
# MAGIC **Concept.** A Hudi 1.x library can still read and write version 6. So separate the change of the **library** from the change of the **table**.
# MAGIC
# MAGIC 1. Take a **savepoint**, and test the whole procedure on a copy.
# MAGIC 2. Set `hoodie.write.auto.upgrade=false` and `hoodie.write.table.version=6` for all writers. The Hudi deployment guide also says to switch off the metadata table (`hoodie.metadata.enable=false`) until the upgrade is finished.
# MAGIC 3. Upgrade the library of the **writers**, then of the **table services**, then of all **readers**. The table is still version 6, so you can go back at any time.
# MAGIC 4. When every reader uses 1.x, allow the new table version. Complete pending compactions first.
# MAGIC 5. Switch the metadata table and new features on again.
# MAGIC
# MAGIC **Rule:** *library first, table last.* Going back is easy before step 4 and hard after it.
# MAGIC
# MAGIC ## 4. Things that changed their behaviour in 1.x
# MAGIC | Topic | Before | Now | What to check |
# MAGIC |---|---|---|---|
# MAGIC | `INSERT INTO` in SQL | Older versions could upsert | Default operation is `insert`. Duplicates are possible | Set `hoodie.spark.sql.insert.into.operation` |
# MAGIC | Incremental queries | Based on start time | Based on completion time | Checkpoints from old jobs |
# MAGIC | Payload classes | Usual way to customise merging | Deprecated. Use merge modes | Custom payload classes in old tables |
# MAGIC | `preCombineField` | Usual name | `orderingFields` | Both names appear in blogs and old code |
# MAGIC | Bucket and complex keys | - | Key encoding was fixed in 1.1 | Read the release notes if you use a complex key with one field |
# MAGIC
# MAGIC **What the code does.** It prints the properties that control the merge behaviour. Look at these after every upgrade.

# COMMAND ----------

spark.sql("CALL show_table_properties(table => 'cities', limit => 100)").where(
    "key RLIKE 'version|merge|ordering|recordkey|table.type'").show(50, truncate=60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. The library version and the table version are separate, and you should change them separately.
# MAGIC 2. Automatic upgrade is on by default. Switch it off before a rolling upgrade.
# MAGIC 3. Use a savepoint and a test copy, and upgrade all readers before the table.
# MAGIC
# MAGIC **Next:** `../02_new_types/01_vector_and_variant`
