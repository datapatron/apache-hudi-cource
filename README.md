# Learn Apache Hudi with PySpark on Databricks

42 notebooks in Databricks `.py` source format, plus the shared `lab_setup`. Every code cell has a markdown explanation above it. New ideas are compared with Delta Lake.

## Import
- **Git folder:** in Databricks, create a Git folder from this repository and open the `notebooks` folder.
- **Databricks CLI:** clone the repository, then `databricks workspace import-dir notebooks /Users/<you>/hudi-course`

Keep the folder structure, because the notebooks call `lab_setup` by relative path. Start with `notebooks/00_setup/00_start_here`.

## Compute
Use a single-node cluster with **Dedicated** access mode, Databricks Runtime **17.3 LTS** or later, 16 GB of memory or more, and internet access to PyPI and Maven Central.

Databricks has no native Hudi support. So `lab_setup` starts a small open-source Spark 4.0.5 server with Hudi 1.2.1 on the driver, and the notebooks use that. Your workspace data is not touched.

## What was tested
| Part | Status |
|---|---|
| `00` to `09` and the coding challenges (33 notebooks) | Run from start to finish on open-source Spark 4.0.5 with Hudi 1.2.1, December 2026. Not run on a Databricks cluster. |
| Hudi to Delta with XTable (`07_databricks/02_interoperability`) | Run with an XTable JAR built from source (0.6.0-SNAPSHOT) on Java 17. Without a JAR, the notebook skips the sync. |
| SQL for your Databricks session (`07_databricks`), Delta export in `08/01_to_hudi/02_from_delta` | Written from the docs. Not run. |
| Other notebooks in `10_interview_questions` (9) | Text only |
| Serverless and Free Edition | Not tested. The lab may not start there. |

## Hudi 1.2.1 behaviour to know before you use it for real work
Found while testing the notebooks. Each one is shown or explained in the notebook named here.

| Behaviour | Notebook |
|---|---|
| `MERGE` with overlapping `WHEN MATCHED` conditions left a row of nulls instead of deleting it | `03/01_operations/02_merge_update_delete` |
| `MERGE` on merge-on-read: a conditional `UPDATE SET` of only some columns set the other columns to null | same |
| SQL `INSERT INTO` does not check the key, so duplicates are possible | `03/01_operations/01_insert_upsert_bulk_insert` |
| `INSERT OVERWRITE` without a `PARTITION` clause replaces the whole table by default | same |
| Spark batch writers compact merge-on-read tables inline after 5 delta commits | `05/01_compaction` |
| Z-order on columns of different types can ignore one of them | `05/02_clustering` |
