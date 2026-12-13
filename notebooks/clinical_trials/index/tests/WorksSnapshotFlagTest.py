# Databricks notebook source
# MAGIC %md
# MAGIC # Works snapshot: the clinical trials launch flag (oxjob #3261, Launch B)
# MAGIC export_works' own cell (read from this checkout's notebook) builds the works snapshot table from six real works
# MAGIC that carry the two trials columns as the End 2 End builds them, in each state of the flag; then its JSONL view and
# MAGIC a Parquet copy are written to a scratch folder and read back, with the export's writer options.
# MAGIC
# MAGIC - Off: no flags table; the flag's newest row false; on then off again (the revert); another flag on. The table and
# MAGIC   the files have exactly the schema today's production `openalex_works_snapshot` has, and no trials keys.
# MAGIC - On (newest row true): today's schema plus `clinical_trials` and `cited_by_clinical_trial_count` after `funders`; the
# MAGIC   linked work carries its list, the others [] and 0 (NULL as [] / 0, as the API serves it).
# MAGIC - On, but works without the columns (today's openalex_works): no trials fields and no failure.
# MAGIC
# MAGIC Writes only `openalex.oxjobs.ct3261_sf_*` tables and `/Volumes/openalex/oxjobs/data/ct3261_sf/` (dropped when every
# MAGIC check passes). Nothing reaches the snapshot bucket or the production snapshot table.

# COMMAND ----------

import json, os, re

ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "..", ".."))
T = "openalex.oxjobs.ct3261_sf_"
VOL = "/Volumes/openalex/oxjobs/data/ct3261_sf"
FLAG = "works_snapshot_clinical_trials"
LINKED, CITED = 2243006048, 26574   # LINKED gains a work-held link, CITED a trial-held citation (count 3)
NULLS = 2756379779                  # NULL columns (coalesced to [] / 0); every other work [] and 0, as CreateWorksBase seeds
IDS = (2243006048, 2465112930, 2756379779, 26574, 2144295528, 2741809807)
TRIALS_TYPE = "ARRAY<STRUCT<id: STRING, registration_numbers: ARRAY<STRING>, reports_results: BOOLEAN>>"
# The flags table as works_snapshot_trials_flag.py creates it (oxjob #3261 work/), so the read is tested on that shape.
FLAGS_DDL = """CREATE TABLE IF NOT EXISTS {table} (flag STRING NOT NULL, is_on BOOLEAN NOT NULL, set_at TIMESTAMP NOT NULL,
  set_by STRING, why STRING)"""

nb = json.load(open(os.path.join(ROOT, "notebooks", "snapshot", "export_works.ipynb")))
code = ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]

def one(marker):
    hits = [c for c in code if marker in c]
    assert len(hits) == 1, f"{len(hits)} cells contain {marker!r}"
    return hits[0]

IMPORTS = one("from pyspark.sql import functions as F")
BUILD = one('.saveAsTable("openalex.works.openalex_works_snapshot")')
JSONL_VIEW = re.search(r"^def works_jsonl_view\(df\):\n(?:    .*\n?)+", one("def works_jsonl_view"), re.M).group(0)
assert 'TRIALS_FLAGS = "openalex.clinical_trials.launch_flags"' in BUILD and "TRIALS_IN_SNAPSHOT" in BUILD

def build_for_test(works, flags, out):
    """export_works' cell with its tables pointed at scratch ones; refuses if a production table is left."""
    subs = [('spark.read.table("openalex.works.openalex_works")', f'spark.read.table("{works}")', 1),
            ('spark.table("openalex.works.openalex_works")', f'spark.table("{works}")', None),
            ('TRIALS_FLAGS = "openalex.clinical_trials.launch_flags"', f'TRIALS_FLAGS = "{flags}"', 1),
            ('.saveAsTable("openalex.works.openalex_works_snapshot")', f'.saveAsTable("{out}")', 1)]
    src = BUILD
    for old, new, n in subs:
        assert (src.count(old) == n) if n else src.count(old) > 0, (old, src.count(old))
        src = src.replace(old, new)
    left = re.findall(r"openalex\.(?:works|clinical_trials)\.\w+", re.sub(r"#[^\n]*", "", src))
    assert not left, f"production tables left in the test cell: {left}"
    return src

# COMMAND ----------

# Inputs: the six works from today's openalex_works, with and without the two trials columns.
id_list = ", ".join(map(str, IDS))
spark.sql(f"CREATE OR REPLACE TABLE {T}works_today AS SELECT * FROM openalex.works.openalex_works WHERE id IN ({id_list})")
spark.sql(f"""CREATE OR REPLACE TABLE {T}works AS
SELECT w.*,
  CAST(CASE WHEN id = {LINKED} THEN array(named_struct('id', 'https://openalex.org/R1000112421',
            'registration_numbers', array('NCT01131676'), 'reports_results', true))
       WHEN id = {NULLS} THEN NULL ELSE array() END AS {TRIALS_TYPE}) AS clinical_trials,
  CAST(CASE WHEN id = {CITED} THEN 3 WHEN id = {NULLS} THEN NULL ELSE 0 END AS INT) AS cited_by_clinical_trial_count
FROM {T}works_today w""")
assert spark.table(f"{T}works").count() == len(IDS) == spark.table(f"{T}works_today").count()

PROD = spark.table("openalex.works.openalex_works_snapshot").schema   # today's schema, written by main's export_works
PROD_SHAPE = [(f.name, f.dataType.simpleString()) for f in PROD.fields]
assert "clinical_trials" not in [n for n, _ in PROD_SHAPE]
i = [n for n, _ in PROD_SHAPE].index("funders") + 1
ON_SHAPE = PROD_SHAPE[:i] + [("clinical_trials", "array<struct<id:string,registration_numbers:array<string>,reports_results:boolean>>"),
                             ("cited_by_clinical_trial_count", "int")] + PROD_SHAPE[i:]

results = []
def check(name, ok, detail=""):
    results.append((name, bool(ok), detail))
    print(("PASS " if ok else "FAIL ") + name + (f": {detail}" if detail and not ok else ""))

def set_flag(table, is_on, flag=FLAG):
    spark.sql(FLAGS_DDL.format(table=table))
    spark.sql(f"INSERT INTO {table} (flag, is_on, set_at, set_by, why) VALUES "
              f"(:flag, :is_on, current_timestamp(), current_user(), 'oxjob #3261 dev test')", args={"flag": flag, "is_on": is_on})

def run_state(state, works, flags, expect_on):
    out = f"{T}snap_{state}"
    g = dict(globals())
    exec(IMPORTS, g)
    exec(build_for_test(works, flags, out), g)
    check(f"{state}: the cell includes the trials fields: {'yes' if expect_on else 'no'}",
          g["TRIALS_IN_SNAPSHOT"] == expect_on, f"TRIALS_IN_SNAPSHOT={g['TRIALS_IN_SNAPSHOT']}")
    df = spark.table(out)
    shape = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    want = ON_SHAPE if expect_on else PROD_SHAPE
    check(f"{state}: table schema = {'today + the two trials fields' if expect_on else 'today'} (names, order, types)",
          shape == want, f"extra {[s for s in shape if s not in want]}, missing {[s for s in want if s not in shape]}")
    check(f"{state}: {len(IDS)} rows", df.count() == len(IDS))
    # The files, with the export's writer options (_utils.export_partitioned_jsonl / _parquet).
    exec(JSONL_VIEW, g)
    jpath, ppath = f"{VOL}/{state}/jsonl", f"{VOL}/{state}/parquet"
    g["works_jsonl_view"](df).write.mode("overwrite").option("compression", "gzip").option("ignoreNullFields", "false").json(jpath)
    df.write.mode("overwrite").option("compression", "gzip").parquet(ppath)
    lines = [json.loads(r.value) for r in spark.read.text(jpath).collect()]
    keys = {k for d in lines for k in d}
    check(f"{state}: JSONL keys = the table's columns", len(lines) == len(IDS) and all(list(d) == df.columns for d in lines),
          f"{len(lines)} lines; keys {sorted(keys ^ set(df.columns))} differ")
    check(f"{state}: Parquet columns = the table's", spark.read.parquet(ppath).columns == df.columns)
    has = {"clinical_trials", "cited_by_clinical_trial_count"} <= keys
    check(f"{state}: trials keys in the files {'present' if expect_on else 'absent'}",
          has == expect_on and (expect_on or not keys & {"clinical_trials", "cited_by_clinical_trial_count"}))
    if expect_on:
        by_id = {d["id"]: d for d in lines}
        w = lambda n: by_id[f"https://openalex.org/W{n}"]
        check(f"{state}: the linked work carries its link",
              w(LINKED)["clinical_trials"] == [{"id": "https://openalex.org/R1000112421",
                                                "registration_numbers": ["NCT01131676"], "reports_results": True}], w(LINKED)["clinical_trials"])
        check(f"{state}: the cited work's count is 3, its list []", w(CITED)["cited_by_clinical_trial_count"] == 3 and w(CITED)["clinical_trials"] == [])
        check(f"{state}: NULL columns served as [] and 0", w(NULLS)["clinical_trials"] == [] and w(NULLS)["cited_by_clinical_trial_count"] == 0)
        others = [d for i, d in by_id.items() if i not in {f"https://openalex.org/W{n}" for n in (LINKED, CITED)}]
        check(f"{state}: every other work [] and 0", len(others) == 4 and all(
            d["clinical_trials"] == [] and d["cited_by_clinical_trial_count"] == 0 for d in others))

# COMMAND ----------

FLAGS = f"{T}flags"
def rm_scratch():
    try:
        dbutils.fs.rm(VOL, True)
    except Exception as e:   # not there yet
        if "FileNotFound" not in str(e) and "does not exist" not in str(e):
            raise

spark.sql(f"DROP TABLE IF EXISTS {FLAGS}")
rm_scratch()

run_state("off_no_table", f"{T}works", FLAGS, expect_on=False)
set_flag(FLAGS, False)
run_state("off_row_false", f"{T}works", FLAGS, expect_on=False)
set_flag(FLAGS, True)
run_state("on", f"{T}works", FLAGS, expect_on=True)
run_state("on_works_without_columns", f"{T}works_today", FLAGS, expect_on=False)
set_flag(FLAGS, False)
run_state("off_after_on", f"{T}works", FLAGS, expect_on=False)
set_flag(FLAGS, True, flag="some_other_flag")
run_state("off_other_flag_on", f"{T}works", FLAGS, expect_on=False)

# COMMAND ----------

failed = [r for r in results if not r[1]]
print(f"\n{len(results) - len(failed)}/{len(results)} checks pass")
print("Flag rows:", [tuple(r) for r in spark.sql(f"SELECT flag, is_on, set_at FROM {FLAGS} ORDER BY set_at").collect()])
if failed:
    raise AssertionError(f"{len(failed)} checks failed (scratch tables {T}* and {VOL} kept): {[r[0] for r in failed]}")
for t in [r.tableName for r in spark.sql("SHOW TABLES IN openalex.oxjobs LIKE 'ct3261_sf_*'").collect()]:
    spark.sql(f"DROP TABLE IF EXISTS openalex.oxjobs.{t}")
rm_scratch()
print("PASS: scratch tables and files dropped")
