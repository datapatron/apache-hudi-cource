# Databricks notebook source
# MAGIC %md
# MAGIC # Lab setup (run by every lab notebook through `%run`)
# MAGIC
# MAGIC **You do not need to run this notebook directly.** Lab notebooks call it in their first cell.
# MAGIC
# MAGIC ### Why this exists
# MAGIC Hudi is a set of JARs that extend Spark, and Databricks does not ship or document support for it. The Hudi bundle is compiled against
# MAGIC **open-source** Spark, while Databricks Runtime is a modified Spark, so the bundle can fail there. A user on the
# MAGIC [Databricks community forum](https://community.databricks.com/t5/data-engineering/create-a-hudi-table-with-databrick-17/td-p/139396)
# MAGIC hit such an error on Runtime 17 with an older bundle. A separate open-source Spark avoids the problem.
# MAGIC
# MAGIC ### What it does
# MAGIC 1. Downloads open-source Spark and the Hudi bundle into `/tmp/hudi_lab` on the driver.
# MAGIC 2. Starts a small, separate Spark server there. It listens on `127.0.0.1` only.
# MAGIC 3. Points the Python variable **`spark`** at that server through Spark Connect. Your original session is kept as **`dbx_spark`**.
# MAGIC 4. Defines `F`, `Window` and a few small helpers.
# MAGIC
# MAGIC The first run downloads about 550 MB. Later runs on the same cluster reuse the running server.
# MAGIC Everything lives on the driver's local disk and disappears when the cluster stops, so no cloud data is touched.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration
# MAGIC Change these only if you need other versions, or if your workspace blocks Maven Central.
# MAGIC In that case upload the bundle JAR (its name is in `_hudi_jar()` below) to a Unity Catalog volume and set `JAR_DIR` to that `/Volumes/...` folder.
# MAGIC
# MAGIC The Hudi bundle must match the Spark **minor** version. Bundle `hudi-spark4.0-bundle_2.13` goes with Spark 4.0 and Scala 2.13.

# COMMAND ----------

import os

SPARK_VERSION = "4.0.5"
HUDI_VERSION  = "1.2.1"
LAB_DIR       = os.environ.get("HUDI_LAB_DIR", "/tmp/hudi_lab")
LAB_PORT      = int(os.environ.get("HUDI_LAB_PORT", "15199"))
DRIVER_MEMORY = "4g"
JAR_DIR       = os.environ.get("HUDI_LAB_JARS", "")  # optional: folder with the JAR you uploaded

WAREHOUSE = f"{LAB_DIR}/warehouse"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Install and start the lab server
# MAGIC The important part is the `conf` dictionary. These four settings are how you turn on Hudi in **any** open-source Spark:
# MAGIC
# MAGIC | Setting | Why |
# MAGIC |---|---|
# MAGIC | `spark.serializer` = Kryo | Hudi requires it |
# MAGIC | `spark.kryo.registrator` | Registers Hudi's classes with Kryo |
# MAGIC | `spark.sql.extensions` | Adds `CALL` procedures, `MERGE INTO`, `CREATE INDEX` and more |
# MAGIC | `spark.sql.catalog.spark_catalog` | Lets SQL create and alter Hudi tables |

# COMMAND ----------

import glob, json, re, shutil, socket, subprocess, sys, time, urllib.request


def _pip_target(package, folder):
    """Install a package into its own folder, so nothing in the notebook environment changes."""
    if not os.path.isdir(folder):
        tmp = folder + ".partial"
        shutil.rmtree(tmp, ignore_errors=True)
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--no-deps", "--use-pep517",
                        "--target", tmp, package], check=True)
        os.rename(tmp, folder)
    return folder


def _java_home():
    """Use the driver's Java if it is 17 or 21. Otherwise fetch a private JRE from PyPI."""
    candidates = [os.environ.get("JAVA_HOME")]
    if shutil.which("java"):
        candidates.append(os.path.dirname(os.path.dirname(os.path.realpath(shutil.which("java")))))
    for home in filter(None, candidates):
        try:
            out = subprocess.run([f"{home}/bin/java", "-version"], capture_output=True, text=True).stderr
            if re.search(r'version "(17|21)\.', out):
                return home
        except OSError:
            pass
    home = _pip_target("jdk4py==21.*", f"{LAB_DIR}/jre") + "/jdk4py/java-runtime"
    for exe in glob.glob(f"{home}/bin/*") + glob.glob(f"{home}/lib/jspawnhelper"):
        os.chmod(exe, 0o755)
    return home


def _port_open():
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", LAB_PORT)) == 0


def _hudi_jar():
    """Return the path of the Hudi bundle. Download it when missing."""
    name = f"hudi-spark{'.'.join(SPARK_VERSION.split('.')[:2])}-bundle_2.13"
    file = f"{name}-{HUDI_VERSION}.jar"
    path = f"{JAR_DIR or LAB_DIR}/{file}"
    if not os.path.exists(path):
        url = f"https://repo1.maven.org/maven2/org/apache/hudi/{name}/{HUDI_VERSION}/{file}"
        urllib.request.urlretrieve(url, path + ".partial")
        if os.path.getsize(path + ".partial") < 50_000_000:
            raise RuntimeError(f"Incomplete download from {url}. Run the cell again, or set JAR_DIR.")
        os.rename(path + ".partial", path)
    return path


def start_lab_server():
    if _port_open():
        return "reused"
    os.makedirs(WAREHOUSE, exist_ok=True)
    spark_home = _pip_target(f"pyspark=={SPARK_VERSION}", f"{LAB_DIR}/spark-{SPARK_VERSION}") + "/pyspark"
    os.makedirs(f"{LAB_DIR}/conf", exist_ok=True)

    conf = {
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.kryo.registrator": "org.apache.spark.HoodieSparkKryoRegistrar",
        "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        "spark.sql.warehouse.dir": WAREHOUSE,
        "spark.sql.shuffle.partitions": "4",
        "spark.default.parallelism": "4",
        "spark.sql.session.timeZone": "UTC",
        "spark.driver.extraJavaOptions": "-Duser.timezone=UTC",
        "spark.ui.enabled": "false",
        "spark.connect.grpc.binding.address": "127.0.0.1",
        "spark.connect.grpc.binding.port": str(LAB_PORT),
        # Lab only: small tables, so keep the metadata table small and fast too.
        "spark.hoodie.metadata.global.record.level.index.min.filegroup.count": "2",
    }
    cmd = [f"{spark_home}/bin/spark-submit", "--master", "local[4]", "--driver-memory", DRIVER_MEMORY,
           "--driver-class-path", _hudi_jar(),
           "--class", "org.apache.spark.sql.connect.service.SparkConnectServer"]
    for key, value in conf.items():
        cmd += ["--conf", f"{key}={value}"]
    cmd.append("spark-internal")

    # A clean environment, so that no Databricks Spark settings leak into the open-source server.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SPARK", "PYSPARK", "DATABRICKS", "HADOOP", "HIVE", "CLASSPATH", "PYTHONPATH"))}
    env.update(JAVA_HOME=_java_home(), SPARK_HOME=spark_home, SPARK_CONF_DIR=f"{LAB_DIR}/conf",
               SPARK_LOCAL_IP="127.0.0.1", SPARK_LOCAL_DIRS=f"{LAB_DIR}/tmp")
    # A trimmed JRE lacks one optional module that Spark's launcher asks for. Build the same command without it.
    java = f"{env['JAVA_HOME']}/bin/java"
    modules = subprocess.run([java, "--list-modules"], capture_output=True, text=True, env=env).stdout
    if "jdk.incubator.vector" not in modules:
        printed = subprocess.run([java, "-cp", f"{spark_home}/jars/*", "org.apache.spark.launcher.Main",
                                  "org.apache.spark.deploy.SparkSubmit", *cmd[1:]],
                                 capture_output=True, text=True, check=True,
                                 env={**env, "SPARK_SCALA_VERSION": "2.13"}).stdout
        cmd = [part.strip() for part in printed.split("\0") if part.strip() and "jdk.incubator.vector" not in part]
    log = open(f"{LAB_DIR}/server.log", "w")
    proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, cwd=LAB_DIR, start_new_session=True)
    for _ in range(120):
        if _port_open():
            return "started"
        if proc.poll() is not None:
            break
        time.sleep(1)
    raise RuntimeError("The lab server did not start. Last log lines:\n"
                       + "".join(open(f"{LAB_DIR}/server.log").readlines()[-25:]))


_status = start_lab_server()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Connect, and define the helpers
# MAGIC | Name | What it does |
# MAGIC |---|---|
# MAGIC | `spark` | Session on the lab server (open-source Spark with Hudi) |
# MAGIC | `dbx_spark` | Your original Databricks session |
# MAGIC | `F`, `Window` | PySpark functions that match the lab session. Do not re-import `F`, because a classic cluster would give you the wrong kind of column. |
# MAGIC | `fresh_db(name)` | Drops and recreates a database and makes it the current one, so a notebook can be re-run from the top |
# MAGIC | `table_dir(table)` | Returns the table's folder on the driver's disk |
# MAGIC | `timeline(table)` | Lists the active timeline, read from the file names in `.hoodie/timeline` |
# MAGIC | `data_files(table)` | Lists every base and log file on disk, with its file group and the instant that wrote it |
# MAGIC | `plain(table)` | Returns the rows without the five `_hoodie_` metadata columns |
# MAGIC | `write_hudi(df, table, operation)` | Writes a DataFrame into an existing Hudi table and refreshes Spark's cached file list |
# MAGIC | `scan_report(df)` | Runs a query and returns how many files Spark read, and how many rows came out of the scan |
# MAGIC | `expect_error(fn)` | Runs something that should fail and prints the reason |

# COMMAND ----------

from pyspark.sql.connect.session import SparkSession as _LabSession
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.window import Window

if "dbx_spark" not in globals():
    dbx_spark = globals().get("spark")

spark = _LabSession.builder.remote(f"sc://127.0.0.1:{LAB_PORT}").create()


def fresh_db(name):
    spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    shutil.rmtree(f"{WAREHOUSE}/{name}.db", ignore_errors=True)
    spark.sql(f"CREATE DATABASE {name}")
    spark.sql(f"USE {name}")
    print(f"Using database {name}")


def table_dir(table):
    """Folder that holds the partitions and the .hoodie directory of a table."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name = 'Location'").collect()
    return re.sub("^file:/+", "/", rows[0]["data_type"])


def timeline(table):
    """One row per instant on the active timeline, taken from the file names."""
    instants = {}
    for path in glob.glob(f"{table_dir(table)}/.hoodie/timeline/[0-9]*"):
        times, _, action = os.path.basename(path).partition(".")
        requested, _, completed = times.partition("_")
        state = "COMPLETED" if completed else ("INFLIGHT" if action.endswith("inflight") else "REQUESTED")
        action = re.sub(r"\.?(requested|inflight)$", "", action) or "commit"
        rank = ("REQUESTED", "INFLIGHT", "COMPLETED").index(state)
        key = (requested, action == "savepoint")  # a savepoint reuses the instant time of the commit it protects
        if key not in instants or rank > instants[key][0]:
            instants[key] = (rank, requested, action, state, completed or None)
    rows = [r[1:] for r in sorted(instants.values(), key=lambda r: (r[1], r[4] or "9"))]
    return spark.createDataFrame(rows, "requested_time string, action string, state string, completed_time string")


def data_files(table):
    """One row per physical file. `instant` is the write that created the file."""
    root, rows = table_dir(table), []
    for path in glob.glob(f"{root}/**/*", recursive=True) + glob.glob(f"{root}/**/.*.log.*", recursive=True):
        name = os.path.basename(path)
        base = re.match(r"^([0-9a-f-]{36}(?:-\d+)?|\d{8}-[0-9a-f-]+)_([\d-]+)_(\d+)(_\d+)?\.parquet$", name)
        log = re.match(r"^\.(.+?)_(\d+)\.log\.(\d+)_", name)
        if base or (log and not name.endswith(".crc")):
            group, instant = (base[1], base[3]) if base else (log[1], log[2])
            rows.append((os.path.dirname(path)[len(root) + 1:], group[:8], instant,
                         "base" if base else f"log {log[3]}", os.path.getsize(path), name))
    return (spark.createDataFrame(rows, "partition string, file_group string, instant string, kind string, bytes long, name string")
            .orderBy("partition", "file_group", "instant", "kind"))


def plain(df_or_table):
    """Hide the five _hoodie_ metadata columns and sort by the first column."""
    df = spark.table(df_or_table) if isinstance(df_or_table, str) else df_or_table
    df = df.select([c for c in df.columns if not c.startswith("_hoodie_")])
    return df.orderBy(df.columns[0])


def write_hudi(df, table, operation="upsert", **options):
    """DataFrame write into an existing table, then refresh, so that SQL sees the new files.
    Give extra Hudi settings with __ instead of dots, for example hoodie__index__type="BLOOM"."""
    extra = {k.replace("__", "."): str(v) for k, v in options.items()}
    config = open(f"{table_dir(table)}/.hoodie/hoodie.properties").read()
    (df.write.format("hudi").option("hoodie.table.name", re.search(r"hoodie.table.name=(.+)", config)[1])
       .option("hoodie.datasource.write.operation", operation).options(**extra)
       .mode("append").save(table_dir(table)))
    spark.sql(f"REFRESH TABLE {table}")


def scan_report(df):
    """Run the query and return the scan metrics that Spark reports."""
    df.collect()
    report = {"files_read": 0, "rows_from_scan": 0}
    for node in df.executionInfo.metrics._metrics:
        if "Scan" in node.name:
            for metric in node.metrics:
                if metric.name == "numFiles":
                    report["files_read"] += int(metric.value)
                if metric.name == "numOutputRows":
                    report["rows_from_scan"] += int(metric.value)
    return report


def expect_error(fn):
    try:
        fn()
        print("No error was raised (unexpected).")
    except Exception as e:
        print(f"Failed as expected: {type(e).__name__}\n  {str(e).strip().splitlines()[0][:400]}")


print(f"Lab server {_status}. Spark {spark.version}, Hudi {HUDI_VERSION}. Default catalog: spark_catalog (HoodieCatalog)")
