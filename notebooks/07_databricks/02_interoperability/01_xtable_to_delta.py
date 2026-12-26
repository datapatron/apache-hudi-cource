# Databricks notebook source
# MAGIC %md
# MAGIC # Apache XTable: read a Hudi table as Delta
# MAGIC **Goal:** add Delta metadata to a Hudi table without copying data, register it in Unity Catalog, and know the limits.
# MAGIC
# MAGIC The lab part works on this driver. The sync step needs an XTable JAR that you build once. If you do not have it, read the cells and skip that step.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Hudi lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. How it works
# MAGIC **Concept.** Delta, Iceberg and Hudi all store data in Parquet files. The difference is the **metadata**. XTable (an incubating Apache project) reads the metadata of one format and writes the metadata of another format next to it:
# MAGIC
# MAGIC ```
# MAGIC trips/
# MAGIC ├── city=chennai/…parquet        one copy of the data
# MAGIC ├── .hoodie/                     written by Hudi (the source, all writes go here)
# MAGIC └── _delta_log/                  written by XTable (for readers only)
# MAGIC ```
# MAGIC
# MAGIC - It is a **one-way** sync. Write only with the source format.
# MAGIC - It is **not automatic**. Run it after each commit, or on a schedule. Between two syncs, Delta readers see the older version.
# MAGIC - It can sync incrementally, so later runs translate only the new commits.
# MAGIC
# MAGIC **The limit for merge-on-read.** Delta readers cannot read Hudi log files. XTable syncs only the **base files**, so Delta shows the state of the last compaction. It is the same as a *read-optimized* query.
# MAGIC
# MAGIC **What the code does.** It creates one copy-on-write table and one merge-on-read table with the same data, and updates row 1 in both.

# COMMAND ----------

fresh_db("xtable")
spark.sql("SET hoodie.spark.sql.insert.into.operation=upsert")
for kind in ("cow", "mor"):
    spark.sql(f"""CREATE TABLE sales_{kind} (id INT, amount DOUBLE, ts BIGINT, region STRING) USING hudi
    TBLPROPERTIES (type = '{kind}', primaryKey = 'id', orderingFields = 'ts') PARTITIONED BY (region)""")
    spark.sql(f"INSERT INTO sales_{kind} VALUES (1, 10.0, 1, 'eu'), (2, 20.0, 1, 'us'), (3, 30.0, 1, 'eu')")
    spark.sql(f"UPDATE sales_{kind} SET amount = 99.0, ts = 2 WHERE id = 1")
plain("sales_mor").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Get XTable
# MAGIC **Concept.** At the time of writing, Maven Central has the XTable libraries but not the ready-made command-line JAR. Build it once from the source, for example on your laptop:
# MAGIC
# MAGIC ```bash
# MAGIC git clone https://github.com/apache/incubator-xtable.git && cd incubator-xtable
# MAGIC mvn package -DskipTests -pl xtable-utilities -am
# MAGIC # result: xtable-utilities/target/xtable-utilities_2.12-<version>-bundled.jar
# MAGIC ```
# MAGIC
# MAGIC Then upload it, for example to a Unity Catalog volume, and enter the path below.
# MAGIC
# MAGIC **Java version matters.** In a test for this course, the JAR ran on **Java 17** with extra `--add-opens` flags. It failed on Java 21.

# COMMAND ----------

XTABLE_JAR = os.environ.get("XTABLE_JAR", "")         # for example "/Volumes/main/tools/jars/xtable-utilities_2.12-0.6.0-SNAPSHOT-bundled.jar"
JAVA_17 = os.environ.get("XTABLE_JAVA", "java")       # path of a Java 17 program
print("XTable JAR:", XTABLE_JAR or "not set, the sync cells will be skipped")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run the sync
# MAGIC **Concept.** A small YAML file describes the source format, the target formats and the tables. `partitionSpec` tells XTable how to read the partition path: `region:VALUE` means "the folder name holds the value of `region`".
# MAGIC
# MAGIC **What the code does.** It writes the configuration for both tables and starts XTable. For a table on S3 or ADLS, use the cloud path as `tableBasePath` and give the JAR the storage settings with `--hadoopConfig`.

# COMMAND ----------

import subprocess
tables = ["sales_cow", "sales_mor"]
config = "sourceFormat: HUDI\ntargetFormats:\n  - DELTA\ndatasets:\n" + "".join(
    f"  - tableBasePath: file://{table_dir(t)}\n    tableName: {t}\n    partitionSpec: region:VALUE\n" for t in tables)
config_file = f"{LAB_DIR}/xtable.yaml"
open(config_file, "w").write(config)
print(config)

def run_xtable(config_file):
    if not XTABLE_JAR:
        return print("Skipped: set XTABLE_JAR first")
    opens = [f"--add-opens=java.base/{p}=ALL-UNNAMED" for p in
             ("java.lang", "java.nio", "sun.nio.ch", "java.util", "java.net", "java.lang.invoke")]
    done = subprocess.run([JAVA_17, *opens, "--add-exports=java.base/sun.security.action=ALL-UNNAMED",
                           "-jar", XTABLE_JAR, "--datasetConfig", config_file], capture_output=True, text=True)
    log = done.stdout + done.stderr
    print("\n".join(line[:160] for line in log.splitlines() if "Sync is successful" in line) or log[-1500:])

run_xtable(config_file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. What does Delta see?
# MAGIC **Concept.** The Delta log names the files of the current version. Let us read it like a Delta reader does: start with all `add` entries and take away all `remove` entries.
# MAGIC
# MAGIC **What the code does.** It finds the active files in `_delta_log` and reads only these.

# COMMAND ----------

def read_as_delta(table):
    active = {}
    for log_file in sorted(glob.glob(f"{table_dir(table)}/_delta_log/*.json")):
        for line in open(log_file):
            action = json.loads(line)
            if "add" in action:
                active[action["add"]["path"]] = True
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
    if not active:
        return print(table, "has no Delta log yet")
    paths = [p if p.startswith(("/", "file:")) else f"{table_dir(table)}/{p}" for p in active]
    print(table, "read through the Delta log:")
    spark.read.option("basePath", table_dir(table)).parquet(*paths).select("id", "amount", "region").orderBy("id").show()

for t in tables:
    read_as_delta(t)

# COMMAND ----------

# MAGIC %md
# MAGIC If you ran the sync: the copy-on-write table shows `99.0` for row 1. The merge-on-read table still shows `10.0`, because the update is only in a log file. Nothing failed, the number is just old. This is the most important limit of this solution.
# MAGIC
# MAGIC ## 5. Fix the merge-on-read table: compact, then sync
# MAGIC **What the code does.** It compacts and syncs again.

# COMMAND ----------

spark.sql("""CALL run_compaction(op => 'schedule', table => 'sales_mor',
             options => 'hoodie.compact.inline.max.delta.commits=1')""").collect()
spark.sql("CALL run_compaction(op => 'run', table => 'sales_mor')").collect()
run_xtable(config_file)
read_as_delta("sales_mor")

# COMMAND ----------

# MAGIC %md
# MAGIC Now Delta shows the update as well. In production, run the sync **after each compaction** for such tables, and tell the readers how fresh the data is.
# MAGIC
# MAGIC ## 6. Register the table in Unity Catalog
# MAGIC **Concept.** After the sync, the folder is an ordinary Delta table on external storage. In your Databricks session, an **external location** must cover the path. Then create an external table:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE TABLE main.sales.trips USING DELTA LOCATION 's3://my-bucket/hudi/trips';
# MAGIC ```
# MAGIC
# MAGIC Rules for this table:
# MAGIC 1. **Read only.** Give users only `SELECT`. A write through Delta would not be visible in Hudi, and the next sync could conflict with it.
# MAGIC 2. Do not run `OPTIMIZE` or `VACUUM` on it from Databricks. The Hudi table services own the files.
# MAGIC 3. The **Hudi cleaner deletes files** that an older Delta version may still use. A long query on a version that has not been synced again can fail with "file not found". Keep enough commits.
# MAGIC 4. The `_hoodie_` columns are visible. Hide them with a view.
# MAGIC 5. Predictive optimization works only on managed tables, so the layout is the job of Hudi clustering.
# MAGIC
# MAGIC This section was written from the XTable and Databricks docs. It was not run on a real workspace.
# MAGIC
# MAGIC ## 7. Other directions
# MAGIC | Direction | Remark |
# MAGIC |---|---|
# MAGIC | Hudi to Iceberg | Same tool with `ICEBERG` as target. For nested arrays, the Hudi docs ask for the writer setting `parquet.avro.write-old-list-structure=false` |
# MAGIC | Delta to Hudi | Works for reading. See `08_migration/01_to_hudi/02_from_delta` for the limit |
# MAGIC | Iceberg to Delta, and so on | Same configuration, other names |
# MAGIC
# MAGIC **Compared with UniForm:** Databricks can write Iceberg metadata for a Delta table by itself. That is built in, and the source is always Delta. XTable is a separate tool, but the source can be any of the three formats.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. XTable copies metadata, not data. One format writes, the others only read.
# MAGIC 2. For merge-on-read, only compacted data is visible.
# MAGIC 3. Freshness is your responsibility: sync after a commit, or after a compaction.
# MAGIC
# MAGIC **Next:** `../../08_migration/01_to_hudi/01_from_parquet`
