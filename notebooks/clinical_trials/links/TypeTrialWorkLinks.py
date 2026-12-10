# Databricks notebook source
# MAGIC %md
# MAGIC # Trial-work links, step 1 of 2: find and type the pairs (oxjob #3259)
# MAGIC
# MAGIC Finds every candidate (trial number, work) pair, types what the rules can decide, and asks Jev about the rest:
# MAGIC only pairs with no verdict yet for the current question (`QUESTION_VERSION`), so a night costs minutes and a
# MAGIC new question re-queues everything. Writes `trial_work_link_typed` (every pair, its ways, flags and rule) and
# MAGIC appends to `trial_work_link_verdicts`. Step 2 (`BuildTrialWorkLinks`) turns them into links and served fields.
# MAGIC Rules, question and reasons: `lib/trial_work_links.py`.

# COMMAND ----------

import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", "..", ".."))
sys.path.insert(0, REPO_ROOT)
import trial_work_links as twl  # noqa: E402
from utils import study_design as sd  # noqa: E402  (its JevClient: broker lease, pacing, retries)

dbutils.widgets.text("registrations", "openalex.clinical_trials.registrations")
dbutils.widgets.text("mentions", "openalex.clinical_trials.work_registry_mentions")
dbutils.widgets.text("trial_lookup", "openalex.clinical_trials.trial_lookup")
dbutils.widgets.text("verdicts", "openalex.clinical_trials.trial_work_link_verdicts")
dbutils.widgets.text("out_schema", "openalex.clinical_trials")
dbutils.widgets.text("max_pairs", "400000")   # a night's ceiling; the rest waits for the next night
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
I = {k: dbutils.widgets.get(k) for k in ("registrations", "mentions", "trial_lookup", "verdicts", "out_schema")}
MAX_PAIRS = int(dbutils.widgets.get("max_pairs"))
DRY = dbutils.widgets.get("dry_run") == "true"
O = I["out_schema"] + "."
WORKS = "openalex.works.openalex_works"

def ctas(name, q):
    spark.sql(f"CREATE OR REPLACE TABLE {O}{name} AS {q}")
    print(name, spark.table(O + name).count())

# COMMAND ----------

# Inputs, as relations the builders read (the silver registrations carry the registry's reference list and dates).
spark.sql(f"""CREATE OR REPLACE TEMP VIEW refs AS
SELECT registry, registration_number, CAST(ref.pmid AS BIGINT) AS pmid, lower(ref.doi) AS doi, upper(ref.type) AS ref_type
FROM {I['registrations']} LATERAL VIEW explode(references) e AS ref""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW trial_facts AS
SELECT registry, registration_number, start_date, registration_date, display_name AS brief_title,
  scientific_title AS official_title, acronym, study_type, phases, status, primary_completion_date, completion_date
FROM {I['registrations']}""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW pmid_work AS
SELECT CAST(regexp_extract(ids['pmid'], '([0-9]+)$', 1) AS BIGINT) AS pmid, id AS work_id
FROM {WORKS} WHERE ids['pmid'] IS NOT NULL""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW doi_work AS
SELECT lower(regexp_replace(doi, '^https://doi.org/', '')) AS doi, id AS work_id FROM {WORKS} WHERE doi IS NOT NULL""")
ctas("trial_work_link_survivors", twl.survivors_sql("openalex.works.merged_work_ids_map", WORKS))
ctas("trial_work_link_pairs", twl.pairs_sql("(" + " UNION ALL ".join([
    twl.ref_pairs_sql("refs", "pmid_work", "doi_work"), twl.mention_pairs_sql(I["mentions"]),
    twl.registration_pairs_sql(WORKS)]) + ")", O + "trial_work_link_survivors"))
# the candidate works' facts, read once (never SELECT * from works: it carries fulltext)
ctas("trial_work_link_work_facts", f"""
SELECT w.id AS work_id, w.type AS work_type, to_date(w.publication_date) AS publication_date, w.title,
  transform(w.study_designs, s -> regexp_extract(s.id, '([^/]+)$', 1)) AS study_designs,
  CAST(regexp_extract(w.ids['pmid'], '([0-9]+)$', 1) AS BIGINT) AS pmid, left(w.abstract, 1800) AS abstract,
  w.primary_location.source.display_name AS journal, slice(transform(w.authorships, a -> a.author.display_name), 1, 4) AS first_authors
FROM {WORKS} w LEFT SEMI JOIN {O}trial_work_link_pairs p ON p.work_id = w.id""")
# MEDLINE publication types, latest version of each candidate PMID (pubmed_works keeps only one type)
# shortcut: scans pubmed_items each night; keep an incremental pmid -> types table past ~1 h
ctas("trial_work_link_pub_types", f"""
SELECT pmid, pub_types FROM (
  SELECT MedlineCitation.PMID._VALUE AS pmid,
    transform(MedlineCitation.Article.PublicationTypeList.PublicationType, p -> p._VALUE) AS pub_types,
    row_number() OVER (PARTITION BY MedlineCitation.PMID._VALUE ORDER BY MedlineCitation.DateRevised.Year DESC NULLS LAST,
      MedlineCitation.DateRevised.Month DESC NULLS LAST, MedlineCitation.DateRevised.Day DESC NULLS LAST, ingested_at DESC) AS rn
  FROM openalex.pubmed.pubmed_items i
  LEFT SEMI JOIN {O}trial_work_link_work_facts f ON f.pmid = i.MedlineCitation.PMID._VALUE)
WHERE rn = 1""")
ctas("trial_work_link_typed", twl.rule_sql("(" + twl.features_sql(
    O + "trial_work_link_pairs", O + "trial_work_link_work_facts", O + "trial_work_link_pub_types", "trial_facts") + ")"))
display(spark.sql(f"SELECT rule_id, rule_type, count(*) pairs FROM {O}trial_work_link_typed GROUP BY ALL ORDER BY 1"))

# COMMAND ----------

# The queue: pairs only the model can type, with no verdict yet for this question.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {I['verdicts']} (registry STRING, registration_number STRING, work_id BIGINT,
  relation STRING, confidence DOUBLE, probabilities MAP<STRING, DOUBLE>, question_version STRING, model STRING,
  decided_at TIMESTAMP)""")
queue = spark.sql(f"""
SELECT t.registry, t.registration_number, t.work_id, t.n_named,
  named_struct('registration_number', t.registration_number, 'brief_title', f.brief_title, 'official_title', f.official_title,
    'acronym', f.acronym, 'study_type', f.study_type, 'phases', f.phases, 'status', f.status,
    'start_date', CAST(f.start_date AS STRING), 'primary_completion_date', CAST(f.primary_completion_date AS STRING)) AS trial,
  named_struct('title', w.title, 'type', w.work_type, 'journal', w.journal, 'publication_types', t.pub_types,
    'first_authors', w.first_authors, 'abstract', w.abstract,
    'publication_date', CAST(w.publication_date AS STRING)) AS work
FROM {O}trial_work_link_typed t
JOIN {O}trial_work_link_work_facts w ON w.work_id = t.work_id
LEFT JOIN trial_facts f ON f.registry = t.registry AND f.registration_number = t.registration_number
LEFT ANTI JOIN (SELECT * FROM {I['verdicts']} WHERE question_version = '{twl.QUESTION_VERSION}') v
  ON v.registry = t.registry AND v.registration_number = t.registration_number AND v.work_id = t.work_id
WHERE t.rule_type IN ('model', 'protocol_if_model_agrees')
LIMIT {MAX_PAIRS}""")
n_queue = queue.count()
print(f"queue: {n_queue:,} pairs for {twl.QUESTION_VERSION}")
if DRY or n_queue == 0:
    dbutils.notebook.exit(f"queue {n_queue}")

# COMMAND ----------

client = sd.JevClient(dbutils.secrets.get(scope="typesafe", key="api_key"), concurrency=64, rps=200,
                      broker_token=sd.broker_token(dbutils), job="clinical_trial_links")
CHUNK = 20000
rows_all = 0
it = queue.toLocalIterator()
done = False
while not done:
    chunk = []
    for r in it:
        chunk.append(r.asDict(recursive=True))
        if len(chunk) == CHUNK:
            break
    else:
        done = True
    if not chunk:
        break
    rows = []
    with ThreadPoolExecutor(64) as ex:
        futs = {ex.submit(client.decide, twl.state(c), twl.QUESTION): c for c in chunk}
        for f in as_completed(futs):
            c = futs[f]
            try:
                r = f.result()
                a = (r.get("answers") or {}).get("relation") or {}
                if not r.get("ok") or "choice" not in a:
                    continue  # errors are never verdicts: the pair stays queued
                rows.append((c["registry"], c["registration_number"], int(c["work_id"]), a["choice"],
                             float(a.get("confidence") or 0), {k: float(v) for k, v in (a.get("probabilities") or {}).items()},
                             twl.QUESTION_VERSION, r.get("model") or "jev"))
            except Exception as e:  # never lose the chunk to one bad thread
                print("error:", repr(e)[:200])
    if rows:
        (spark.createDataFrame(rows, "registry STRING, registration_number STRING, work_id BIGINT, relation STRING, "
                               "confidence DOUBLE, probabilities MAP<STRING, DOUBLE>, question_version STRING, model STRING")
         .selectExpr("*", "current_timestamp() AS decided_at").write.mode("append").saveAsTable(I["verdicts"]))
    rows_all += len(rows)
    print(f"{rows_all:,} verdicts, ${client.usd:.2f}", flush=True)
print(f"done: {rows_all:,} verdicts appended, ${client.usd:.2f}")
