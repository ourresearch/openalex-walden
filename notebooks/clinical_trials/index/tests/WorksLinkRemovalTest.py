# Databricks notebook source
# MAGIC %md
# MAGIC # Works side: a work that loses its trial links, or its yes on results (oxjob #3261, Launch B)
# MAGIC Four nights on five real works, through the code the nightly runs, read from this checkout's notebooks:
# MAGIC the links library's `work_field_sql` (BuildTrialWorkLinks), CreateWorksBase's seed columns, CreateWorksEnriched's
# MAGIC `trial` source and SET lines, its content hash, its `openalex_works_hash` MERGE and its candidate view, then
# MAGIC sync_works' own cells (input, transform, bulk actions) on the works the night stamped, as its watermark would pick
# MAGIC them. Nothing is sent to Elasticsearch: the actions are built and checked, not sent.
# MAGIC
# MAGIC - Night 0: no links. Every work's hash equals the one stored in production (no re-stamp from the new hash lines).
# MAGIC - Night 1: A, B, E gain a work-held link; D gains a trial-held citation; C never has one. B also reports the trial's
# MAGIC   results: one entry, reports_results true; A and E say false.
# MAGIC - Night 2: A and E lose their only link, D its only citing trial, B keeps its link. E's release row is dropped
# MAGIC   outright (a builder that forgot the emptied row); A's and D's are emptied ([] and 0), as the links step writes.
# MAGIC - Night 3: B's results link is withdrawn, its citation stays: the same entry, now false, and B alone re-stamps.
# MAGIC
# MAGIC The MERGE here is the notebook's `trial` source and its two SET lines alone: in the nightly MERGE a work without a
# MAGIC trial row comes through the FULL OUTER JOIN with NULL trial columns and COALESCE keeps the base's [] and 0, which is
# MAGIC what an unmatched work does here. Writes only `openalex.oxjobs.ct3261_lr_*` tables (dropped when every check passes).

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.45-py3-none-any.whl

# COMMAND ----------

import json, os, re, sys
from pyspark.sql.functions import udf   # sync_works cell 5 uses the notebook global

ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "notebooks", "clinical_trials", "links", "lib"))
sys.path.insert(0, os.path.join(ROOT, "notebooks", "clinical_trials", "index"))
import trial_work_links as twl
import trials_mapping as tm

T = "openalex.oxjobs.ct3261_lr_"
LOOKUP = "openalex.clinical_trials.trial_lookup"
A, B, C, D, E = 2243006048, 2465112930, 2756379779, 26574, 2144295528   # real works
IDS = (A, B, C, D, E)
EMPA = ("nct", "NCT01131676")          # EMPA-REG OUTCOME, R1000112421
CITER = ("nct", "NCT02417428")         # a trial whose registry record lists D as background

def code_cells(rel):
    nb = json.load(open(os.path.join(ROOT, rel)))
    return ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]

def one(cells, marker):
    hits = [c for c in cells if marker in c]
    assert len(hits) == 1, f"{len(hits)} cells contain {marker!r}"
    return hits[0]

RENAMES = [  # longest names first: openalex_works_hash is a prefix of openalex_works_hash_staging
    ("openalex.works.openalex_works_hash_staging", T + "hash_staging"),
    ("openalex.works.openalex_works_precision_changed", T + "precision_changed"),
    ("openalex.works.openalex_works_created_date", T + "created_date"),
    ("openalex.works.openalex_works_candidate", T + "candidate"),
    ("openalex.works.openalex_works_build", T + "build"),
    ("openalex.works.openalex_works_hash", T + "hash"),
    ("openalex.clinical_trials.work_clinical_trials_release", T + "release"),
]

def to_test(sql):
    for prod, test in RENAMES:
        sql = sql.replace(prod, test)
    code = re.sub(r"--[^\n]*", "", sql)
    left = [t for t in re.findall(r"openalex\.(?:works|clinical_trials)\.\w+", code) if not t.endswith("e2e_override_active")]
    assert not left, f"production tables left in a test statement: {left}"
    return sql.rstrip().rstrip(";")

enriched = code_cells("notebooks/end2end/CreateWorksEnriched.ipynb")
joins = one(enriched, "\ntrial AS (")
TRIAL_SRC = re.search(r"\ntrial AS \(\n(.*?)\n\),", joins, re.S).group(1)
SETS = sorted(set(re.findall(r"^\s*(target\.(?:clinical_trials|cited_by_clinical_trial_count) = [^\n]*?),?$", joins, re.M)))
assert len(SETS) == 2 and "FULL OUTER JOIN trial USING (work_id)" in joins, (SETS, "trial join")
STAGING = to_test(one(enriched, "CREATE OR REPLACE TABLE openalex.works.openalex_works_hash_staging"))
HASH_MERGE = to_test(one(enriched, "MERGE INTO openalex.works.openalex_works_hash AS target"))
CANDIDATE = to_test(one(enriched, "CREATE OR REPLACE VIEW openalex.works.openalex_works_candidate"))
MERGE = to_test(f"""MERGE INTO openalex.works.openalex_works_build AS target
USING ({TRIAL_SRC}) AS source
ON target.id = source.work_id
WHEN MATCHED THEN UPDATE SET {', '.join(SETS)}""")

base = "\n".join(code_cells("notebooks/end2end/CreateWorksBase.ipynb"))
SEED_CT = re.findall(r"CAST\(\s*ARRAY\(\) AS [^()]+\) AS clinical_trials\b", base)
SEED_N = re.findall(r"CAST\(0 AS INT\) AS cited_by_clinical_trial_count", base)
assert len(SEED_CT) == 1 and len(SEED_N) == 1, (SEED_CT, SEED_N)

sync = code_cells("notebooks/elastic/sync_works.ipynb")
SYNC_CELLS = [one(sync, m) for m in ('ELASTIC_INDEX = "works"', "SYNC_STATE_TABLE =", "D7_DISPLAY_TITLE =",
                                     "def truncate_abstract_index_string", "def generate_prepared_actions")]
assert re.search(r'send_partition_to_elastic\(partition, partition_idx, "index"\)', one(sync, "mapPartitionsWithIndex")), \
    "sync_works no longer sends whole documents (op_type index): a lost field would stay in Elasticsearch"
PIPS = [l.strip() for l in sync[0].splitlines() if l.strip().startswith("%pip")]
assert PIPS == ["%pip install elasticsearch==8.19.0",
                "%pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.45-py3-none-any.whl"], \
    f"sync_works installs other libraries now: {PIPS}; copy them to this notebook's first cell"
print("trial source:", TRIAL_SRC.strip().replace("\n", " "))
print("set lines:", SETS)
print("seed:", SEED_CT[0].replace("\n", " "), "|", SEED_N[0])

# COMMAND ----------

# Setup: the five works as tonight's base would hold them, their stored hashes, empty side tables.
assert "clinical_trials" not in spark.table("openalex.works.openalex_works").columns, "openalex_works has the fields: rewrite the seed"
spark.sql(f"""CREATE OR REPLACE TABLE {T}seed AS
SELECT w.*, {SEED_CT[0]}, {SEED_N[0]} FROM openalex.works.openalex_works w WHERE w.id IN {IDS}""")
assert spark.table(T + "seed").count() == 5
spark.sql(f"CREATE OR REPLACE TABLE {T}hash AS SELECT * FROM openalex.works.openalex_works_hash WHERE id IN {IDS}")
assert spark.table(T + "hash").count() == 5
for t in ("precision_changed", "created_date"):
    spark.sql(f"CREATE OR REPLACE TABLE {T}{t} AS SELECT * FROM openalex.works.openalex_works_{t} WHERE FALSE")
spark.sql(f"CREATE OR REPLACE TABLE {T}links AS SELECT * FROM openalex.clinical_trials.trial_work_links WHERE FALSE")
spark.sql(f"DROP TABLE IF EXISTS {T}release")
rebaseline = spark.sql("SELECT openalex.works.e2e_override_active('hash_rebaseline', 'false') AS a").first().a
assert not rebaseline, "a hash_rebaseline night is pre-cleared today: stamps are kept, so this test can't see them"

def hashes():
    return {r.id: (r.updated_date, r.content_hash) for r in spark.table(T + "hash").collect()}

STORED = hashes()

def night(name, links, drop_release_rows=()):
    """links: (registry, number, work_id, link_type, held_by, decided_by). Returns the works it stamped."""
    spark.sql(f"TRUNCATE TABLE {T}links")
    if links:
        spark.sql(f"INSERT INTO {T}links VALUES " + ", ".join(
            f"('{r}', '{n}', {w}, '{lt}', '{hb}', '{db}', array('test'), TRUE)" for r, n, w, lt, hb, db in links))
    prev = T + "release" if spark.catalog.tableExists(T + "release") else None
    spark.sql(f"CREATE OR REPLACE TABLE {T}release_next AS {twl.work_field_sql(T + 'links', LOOKUP, previous=prev)}")
    spark.sql(f"CREATE OR REPLACE TABLE {T}release AS SELECT * FROM {T}release_next")
    for w in drop_release_rows:
        spark.sql(f"DELETE FROM {T}release WHERE work_id = {w}")
    spark.sql(f"CREATE OR REPLACE TABLE {T}build AS SELECT * FROM {T}seed")          # DEEP CLONE of the base
    spark.sql(MERGE)
    before = hashes()
    spark.sql(STAGING)
    spark.sql(HASH_MERGE)
    spark.sql(CANDIDATE)
    after = hashes()
    stamped = sorted(i for i in IDS if after[i][0] != before[i][0])
    ts = min([after[i][0] for i in stamped], default=None)
    # sync_works' nightly selection: updated_date >= its watermark (taken before the run's stamps)
    where = f"updated_date >= TIMESTAMP'{ts}'" if ts else "FALSE"
    spark.sql(f"CREATE OR REPLACE TABLE {T}rows_{name} AS SELECT * FROM {T}candidate WHERE {where}")
    print(f"{name}: release", [(r.work_id, len(r.clinical_trials), r.cited_by_clinical_trial_count)
                               for r in spark.table(T + "release").orderBy("work_id").collect()],
          "| stamped", stamped)
    return stamped, before, after

# COMMAND ----------

results = []
def check(name, ok, detail=""):
    results.append((name, bool(ok), str(detail)))
    print(("PASS " if ok else "FAIL ") + name, detail)

def row(i):
    return spark.sql(f"SELECT clinical_trials, cited_by_clinical_trial_count n FROM {T}candidate WHERE id = {i}").first()

# Night 0 (the first Launch B night before any link is served): the hash lines add nothing to a work without links.
s0, _, h0 = night("n0", [])
staged = {r.id: r.content_hash for r in spark.table(T + "hash_staging").collect()}
check("0 hash of every work without links equals production's stored hash",
      all(staged[i] == STORED[i][1] for i in IDS), {i: (staged[i], STORED[i][1]) for i in IDS if staged[i] != STORED[i][1]})
check("0 stamps nothing", s0 == [], s0)

EMPA_A = (*EMPA, A, "citation", "work", "names_number")
EMPA_B = (*EMPA, B, "citation", "work", "names_number")
EMPA_B_RESULTS = (*EMPA, B, "results", "work", "listed")
EMPA_E = (*EMPA, E, "citation", "work", "names_number")
CITES_D = (*CITER, D, "citation", "trial", "listed_background")

s1, _, h1 = night("n1", [EMPA_A, EMPA_B, EMPA_B_RESULTS, EMPA_E, CITES_D])
check("1 stamps A, B, D, E and not C", s1 == sorted([A, B, D, E]), s1)
a = row(A)
check("1 A carries its link in the works table", len(a.clinical_trials) == 1 and a.clinical_trials[0].id ==
      "https://openalex.org/R1000112421" and a.n == 0 and a.clinical_trials[0].reports_results is False, a)
b = row(B)
check("1 B, linked twice, lists the trial once and says it reports the results",
      len(b.clinical_trials) == 1 and b.clinical_trials[0].reports_results is True, b)
check("1 the release's own check passes", (lambda r: r.entries == 3 and r.entries_reporting_results == 1 and
      not r.works_with_an_empty_field and not r.works_listing_a_trial_twice)(
      spark.sql(tm.work_links_check_sql(tm.load_fields()[0], T + "release")).first()))
check("1 the release table, the base's empty columns and the contract have one shape", all(
      {f.name: f.dataType.simpleString() for f in spark.table(T + t).schema if f.name in tm.works_side_types(tm.load_fields()[0])}
      == tm.works_side_types(tm.load_fields()[0]) for t in ("release", "seed", "candidate")))
check("1 D carries its citing trial", len(row(D).clinical_trials) == 0 and row(D).n == 1, row(D))

s2, b2, h2 = night("n2", [EMPA_B, EMPA_B_RESULTS], drop_release_rows=[E])
check("2 stamps A, D, E (lost their only link) and not B, C", s2 == sorted([A, D, E]), s2)
for i, label in ((A, "A emptied row"), (D, "D emptied row"), (E, "E no release row")):
    r = row(i)
    check(f"2 {label}: works table holds [] and 0", r.clinical_trials is not None and len(r.clinical_trials) == 0 and r.n == 0, r)
check("2 B keeps its link and its updated_date", len(row(B).clinical_trials) == 1 and h2[B][0] == h1[B][0], row(B))
check("2 C never stamped", h2[C][0] == h0[C][0], (h2[C][0], h0[C][0]))

s3, _, _ = night("n3", [EMPA_B])
check("3 stamps B alone (its yes became a no)", s3 == [B], s3)
check("3 B keeps the entry, now false", [e.reports_results for e in row(B).clinical_trials] == [False], row(B))

# COMMAND ----------

# sync_works' own cells on the stamped rows (rows_table mode), with the works index mapped as
# PutWorksClinicalTrialsMapping maps it. Nothing is sent: cell 9 (the bulk send) is not run.
ADD = tm.works_side_mapping(tm.load_fields()[0])["properties"]

class _Widgets:
    def __init__(self, values): self.values = values
    def text(self, name, default, *a, **k): self.values.setdefault(name, default)
    def get(self, name): return self.values[name]

class _Dbutils:
    def __init__(self, real, values): self._real, self.widgets = real, _Widgets(values)
    def __getattr__(self, name): return getattr(self._real, name)

_real_dbutils = dbutils

def sync_actions(rows_table):
    global dbutils
    dbutils = _Dbutils(_real_dbutils, {"rows_table": rows_table, "manage_replicas": "false"})
    try:
        exec(SYNC_CELLS[0], globals())
        exec(SYNC_CELLS[1], globals())
        live = WRITE_CLINICAL_TRIALS
        for m in _mappings.values():
            m["mappings"].setdefault("properties", {}).update(ADD)
        globals()["WRITE_CLINICAL_TRIALS"] = all(_trials_mapped(m) for m in _mappings.values())
        for cell in SYNC_CELLS[2:]:
            exec(cell, globals())
        errors = []
        acts = list(generate_prepared_actions(df_transformed.collect(), errors, "index"))
    finally:
        dbutils = _real_dbutils
    assert not errors, errors
    return live, WRITE_CLINICAL_TRIALS, {int(str(a["_id"]).rsplit("W", 1)[-1]): a for a in acts}

live1, mapped1, acts1 = sync_actions(T + "rows_n1")
check("sync: the live works index does not map the fields yet (sync leaves them out before Launch B)", not live1)
check("sync: with PutWorksClinicalTrialsMapping's fields mapped, sync writes them", mapped1)
check("sync n1: docs for exactly the stamped works", sorted(acts1) == s1, sorted(acts1))
src = acts1[A]["_source"]
check("sync n1: A's doc carries its link, no zero count",
      [e["id"] for e in src.get("clinical_trials", [])] == ["https://openalex.org/R1000112421"]
      and "cited_by_clinical_trial_count" not in src, {k: src.get(k) for k in ("clinical_trials", "cited_by_clinical_trial_count")})
check("sync n1: A's doc says false and B's true", [acts1[i]["_source"]["clinical_trials"][0]["reports_results"] for i in (A, B)] == [False, True])
src = acts1[D]["_source"]
check("sync n1: D's doc carries count 1, no empty list",
      src.get("cited_by_clinical_trial_count") == 1 and "clinical_trials" not in src,
      {k: src.get(k) for k in ("clinical_trials", "cited_by_clinical_trial_count")})

_, _, acts2 = sync_actions(T + "rows_n2")
check("sync n2: docs for exactly the stamped works", sorted(acts2) == s2, sorted(acts2))
for i, label in ((A, "A"), (D, "D"), (E, "E")):
    act = acts2[i]
    check(f"sync n2: {label}'s doc is a whole-document index with neither field",
          act["_op_type"] == "index" and "clinical_trials" not in act["_source"]
          and "cited_by_clinical_trial_count" not in act["_source"] and act["_source"].get("title"),
          {k: act["_source"].get(k) for k in ("clinical_trials", "cited_by_clinical_trial_count")})

_, _, acts3 = sync_actions(T + "rows_n3")
check("sync n3: B's doc alone, its entry false", sorted(acts3) == [B] and
      acts3[B]["_source"]["clinical_trials"] == [{"id": "https://openalex.org/R1000112421", "registration_numbers": ["NCT01131676"],
                                                  "reports_results": False}], acts3.get(B, {}).get("_source", {}).get("clinical_trials"))

# COMMAND ----------

failed = [r for r in results if not r[1]]
summary = {"passed": len(results) - len(failed), "failed": [r[0] + ": " + r[2] for r in failed], "works": IDS}
print(json.dumps(summary, indent=1, default=str))
if not failed:
    for t in ("seed", "hash", "hash_staging", "precision_changed", "created_date", "links", "release", "release_next",
              "build", "rows_n0", "rows_n1", "rows_n2", "rows_n3"):
        spark.sql(f"DROP TABLE IF EXISTS {T}{t}")
    spark.sql(f"DROP VIEW IF EXISTS {T}candidate")
assert not failed, f"{len(failed)} checks failed (tables kept for a look): {failed}"
dbutils.notebook.exit(json.dumps(summary, default=str))
