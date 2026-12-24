# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 · Drought: REST API → landing → bronze → silver (FSA-110)
# MAGIC
# MAGIC **What you're learning**
# MAGIC * **Pulling** from a REST API (instead of files arriving), with timeouts and retries.
# MAGIC * **Watermark**: fetch from the latest loaded week minus 14 days. An empty table = backfill from Oct 1.
# MAGIC * **Land the raw response first**, so we can reprocess without calling the API again.
# MAGIC * **MERGE on `state_code + map_date`**: reruns and the 14-day overlap never create duplicates.
# MAGIC
# MAGIC The logic lives in `src/fsa_lakehouse/drought.py` (unit-tested). This notebook only does I/O.

# COMMAND ----------

import json, os, sys, time
from datetime import date, datetime, timezone

sys.path.append(os.path.abspath("../src"))

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from fsa_lakehouse import config as C
from fsa_lakehouse import drought as D
from fsa_lakehouse import transforms as T

PCT_DDL = ", ".join(f"`{c}` DECIMAL(5,2)" for c in D.PCT_COLS)

# COMMAND ----------

# MAGIC %md ### 1 · Create the silver tables (first run only)
# MAGIC Silver must exist before step 2 can ask it "what's the latest week you have?"

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C.SILVER_DROUGHT} (
  state_code   STRING,
  map_date     DATE,
  valid_start  DATE,
  valid_end    DATE,
  {PCT_DDL},
  _source_file STRING,
  _ingest_ts   TIMESTAMP
)
COMMENT 'USDM weekly drought % of state area (cumulative: d2 = D2 or worse). One row per state_code + map_date.'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {C.SILVER_DROUGHT_QUARANTINE} (
  state_code   STRING,
  map_date     DATE,
  valid_start  DATE,
  valid_end    DATE,
  {PCT_DDL},
  _source_file STRING,
  _ingest_ts   TIMESTAMP,
  dq_errors    ARRAY<STRING>
)
COMMENT 'Drought rows that failed DQ rules, with the reasons'
""")

# COMMAND ----------

# MAGIC %md ### 2 · Watermark: which dates do we fetch?

# COMMAND ----------

latest = spark.sql(f"SELECT max(map_date) FROM {C.SILVER_DROUGHT}").first()[0]   # None if empty
start, end = D.fetch_window(latest, date.today())
print(f"Latest week in silver: {latest}  ->  fetching {start} to {end}")

# COMMAND ----------

# MAGIC %md ### 3 · Call the API for each state and land the raw responses
# MAGIC One folder per run, one file per state. Files are saved exactly as the API sent them.

# COMMAND ----------

run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
run_folder = f"{C.DROUGHT_LANDING}/{run_id}"
os.makedirs(run_folder, exist_ok=True)

session = D.make_session()
rows_per_state = {}
for state, fips in D.STATE_FIPS.items():
    body = D.fetch_state(session, fips, start, end)   # retries, then fails loudly
    with open(f"{run_folder}/{state}.json", "w") as f:
        f.write(body)
    rows_per_state[state] = len(json.loads(body))

total_rows = sum(rows_per_state.values())
print(f"Landed {len(rows_per_state)} files in {run_folder}")
print(rows_per_state, "| total rows:", total_rows)

# COMMAND ----------

if total_rows == 0:
    # Normal when USDM has published nothing in the window. Not an error.
    dbutils.notebook.exit(f"No rows returned for {start}..{end}; nothing to load.")

# COMMAND ----------

# MAGIC %md ### 4 · Bronze: append this run's files, all values as strings
# MAGIC We read only this run's folder: we just wrote these files, so we know exactly which are new.
# MAGIC (Auto Loader is for files that arrive from outside on their own schedule.)

# COMMAND ----------

bronze_batch = (
    spark.read
    .option("multiLine", True)            # each file is one JSON array, not one object per line
    .option("primitivesAsString", True)   # bronze keeps everything as text
    .json(run_folder)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id", F.lit(run_id))     # tags every row with this run, for the next steps
)
bronze_batch.write.mode("append").option("mergeSchema", "true").saveAsTable(C.BRONZE_DROUGHT)

this_run = spark.table(C.BRONZE_DROUGHT).filter(F.col("_run_id") == run_id)
rows_in = this_run.count()
print(f"Bronze rows appended: {rows_in}")

# COMMAND ----------

# MAGIC %md ### 5 · Silver: type, check, quarantine, dedupe, MERGE

# COMMAND ----------

checked = D.add_drought_dq_flags(D.standardize_drought(this_run))
valid, quarantine = T.split_valid_quarantine(checked)

quarantine.write.mode("append").saveAsTable(C.SILVER_DROUGHT_QUARANTINE)

# MERGE fails if two source rows match the same target row, so dedupe first.
staged = T.dedupe_latest(valid, ["state_code", "map_date"], "_ingest_ts").drop("dq_errors")

values_changed = " OR ".join(f"NOT (s.`{c}` <=> t.`{c}`)" for c in D.PCT_COLS)
(DeltaTable.forName(spark, C.SILVER_DROUGHT).alias("t")
 .merge(staged.alias("s"), "t.state_code = s.state_code AND t.map_date = s.map_date")
 .whenMatchedUpdateAll(condition=values_changed)   # only when USDM corrected a value
 .whenNotMatchedInsertAll()                        # a new week
 .execute())

# COMMAND ----------

# MAGIC %md ### 6 · Audit + what changed

# COMMAND ----------

n_valid, n_quarantined, n_staged = valid.count(), quarantine.count(), staged.count()

(spark.createDataFrame(
    [("silver", "drought", int(time.time()), rows_in, n_valid, n_quarantined, n_staged)],
    "layer string, entity string, batch_id long, rows_in long, rows_valid long, "
    "rows_quarantined long, rows_after_dedupe long")
 .withColumn("run_ts", F.current_timestamp())
 .write.mode("append").option("mergeSchema", "true").saveAsTable(C.OPS_RUN_AUDIT))

m = spark.sql(f"DESCRIBE HISTORY {C.SILVER_DROUGHT} LIMIT 1").first()["operationMetrics"]
print(f"rows in: {rows_in} | valid: {n_valid} | quarantined: {n_quarantined}")
print(f"MERGE -> inserted: {m.get('numTargetRowsInserted')}, updated: {m.get('numTargetRowsUpdated')}")

display(spark.sql(f"""
  SELECT state_code, count(*) AS weeks, min(map_date) AS first_week, max(map_date) AS latest_week
  FROM {C.SILVER_DROUGHT} GROUP BY state_code ORDER BY state_code
"""))
