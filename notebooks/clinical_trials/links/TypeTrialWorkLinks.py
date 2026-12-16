# Databricks notebook source
# MAGIC %md
# MAGIC # Trial-work links, step 1 of 2: find and type the pairs (oxjob #3259)
# MAGIC
# MAGIC Finds every candidate (trial number, work) pair, types what the rules can decide, and asks Jev about the rest:
# MAGIC only pairs with no verdict yet for the current question
# MAGIC (`QUESTION_VERSION`), so a night costs minutes and a new question re-queues everything. Writes `trial_work_link_typed` (every pair, its ways, flags and rule) and
# MAGIC appends to `trial_work_link_verdicts`. Step 2 (`BuildTrialWorkLinks`) turns them into links and served fields.
# MAGIC Rules, question and reasons: `lib/trial_work_links.py`.

# COMMAND ----------

import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor, wait

sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", "..", ".."))
sys.path.insert(0, REPO_ROOT)
import trial_work_links as twl  # noqa: E402
from utils import study_design as sd  # noqa: E402  (its JevClient: broker lease, pacing, retries)

dbutils.widgets.text("registrations", "openalex.clinical_trials.registrations")
dbutils.widgets.text("mentions", "openalex.clinical_trials.work_registry_mentions")
dbutils.widgets.text("trial_lookup", "openalex.clinical_trials.trial_lookup")
dbutils.widgets.text("verdicts", "openalex.clinical_trials.trial_work_link_verdicts")
dbutils.widgets.text("mention_sources", "openalex.clinical_trials.work_registry_mention_sources")
dbutils.widgets.text("candidates", "openalex.clinical_trials.registry_number_candidates")
dbutils.widgets.text("fulltext", "openalex.works.work_fulltext")
dbutils.widgets.text("work_references", "openalex.works.work_references")
dbutils.widgets.text("copy_tombstones", "openalex.clinical_trials.registry_copy_tombstones")  # #3317, once it exists
dbutils.widgets.text("out_schema", "openalex.clinical_trials")
dbutils.widgets.text("max_pairs", "400000")   # a night's ceiling; the rest waits for the next night
dbutils.widgets.text("max_rereads", "30000")   # of them, pairs read before whose card changed: they never crowd out new pairs
dbutils.widgets.text("max_usd", "25")   # Jev dollars for one question in 7 days, summed across runs and restarts
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
I = {k: dbutils.widgets.get(k) for k in ("registrations", "mentions", "trial_lookup", "verdicts", "work_references",
                                         "copy_tombstones", "mention_sources", "candidates", "fulltext", "out_schema")}
MAX_PAIRS = int(dbutils.widgets.get("max_pairs"))
MAX_REREADS = int(dbutils.widgets.get("max_rereads"))
MAX_USD = float(dbutils.widgets.get("max_usd"))
CHUNK = 20000
DRY = dbutils.widgets.get("dry_run") == "true"
O = I["out_schema"] + "."
WORKS = "openalex.works.openalex_works"

def T(name):
    """A step's relation: a table in out_schema, or in a dry run a temp view (a dry run writes nothing)."""
    return name if DRY else O + name

def ctas(name, q):
    if DRY:
        spark.sql(q).createOrReplaceTempView(name)
    else:
        spark.sql(f"CREATE OR REPLACE TABLE {O}{name} AS {q}")
    print(name, spark.table(T(name)).count())

# COMMAND ----------

# Inputs, as relations the builders read (the silver registrations carry the registry's reference list and dates).
spark.sql(f"""CREATE OR REPLACE TEMP VIEW refs AS
SELECT registry, registration_number, CAST(ref.pmid AS BIGINT) AS pmid, lower(ref.doi) AS doi, upper(ref.type) AS ref_type
FROM {I['registrations']} LATERAL VIEW explode(references) e AS ref""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW trial_facts AS
SELECT registry, registration_number, start_date, registration_date, display_name AS brief_title,
  scientific_title AS official_title, acronym, lead_sponsor.raw_institution_name AS sponsor, study_type, phases, status,
  primary_completion_date, completion_date
FROM {I['registrations']}""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW pmid_work AS
SELECT CAST(regexp_extract(ids['pmid'], '([0-9]+)$', 1) AS BIGINT) AS pmid, id AS work_id
FROM {WORKS} WHERE ids['pmid'] IS NOT NULL""")
spark.sql(f"""CREATE OR REPLACE TEMP VIEW doi_work AS
SELECT lower(regexp_replace(doi, '^https://doi.org/', '')) AS doi, id AS work_id FROM {WORKS} WHERE doi IS NOT NULL""")
ctas("trial_work_link_survivors", twl.survivors_sql("openalex.works.merged_work_ids_map", WORKS))
# registry copies (SCHEMA § 1): they hold no link, and works whose references cite one get a citation to its trial;
# copy_citations keeps last run's rows for copies that have since left works (#3317), so it reads its own last version
ctas("trial_work_link_copy_works", twl.copy_works_sql(WORKS))
prev_cc = O + "trial_work_link_copy_citations"
# #3317's tombstones: only whole works that left (not a mixed work that keeps its other records), and only active
# batches (a reverted batch stops counting)
GONE = (f"""(SELECT work_id, registry, registration_number FROM {I['copy_tombstones']}
  WHERE disposition = 'retire_work' AND active AND work_id IS NOT NULL)"""
        if spark.catalog.tableExists(I["copy_tombstones"]) else None)
ctas("trial_work_link_copy_citations", twl.copy_citations_sql(
    I["work_references"], T("trial_work_link_copy_works"), WORKS,
    previous=prev_cc if spark.catalog.tableExists(prev_cc) else None, gone=GONE))
display(spark.sql(f"""SELECT how, count(*) refs, count(DISTINCT work_id) citing_works, count(DISTINCT registry, registration_number) numbers
FROM {T('trial_work_link_copy_citations')} GROUP BY ALL"""))
ctas("trial_work_link_pairs", twl.pairs_sql("(" + " UNION ALL ".join([
    twl.ref_pairs_sql("refs", "pmid_work", "doi_work"), twl.mention_pairs_sql(I["mentions"]),
    twl.copy_citation_pairs_sql(T("trial_work_link_copy_citations"))]) + ")", T("trial_work_link_survivors"),
    T("trial_work_link_copy_works")))
# the candidate works' facts, read once (never SELECT * from works: it carries fulltext)
ctas("trial_work_link_work_facts", f"""
SELECT w.id AS work_id,
  -- oxjob #3395: the type the rules and the model's card were built on: a study's plan served as study-registration reads
  -- as the article or review it was (notebooks/work_types/MatchWorkType.sql), so its links, its rules (a review protocol
  -- is still not primary) and its card hash stay as they were; registry records read as study-registration
  openalex.common.match_work_type(w.type, transform(w.locations, l -> l.location_type), w.primary_location.location_type) AS work_type,
  to_date(w.publication_date) AS publication_date, w.title,
  wsd.study_designs,
  CAST(regexp_extract(w.ids['pmid'], '([0-9]+)$', 1) AS BIGINT) AS pmid, left(w.abstract, 1800) AS abstract,
  w.primary_location.source.display_name AS journal, slice(transform(w.authorships, a -> a.author.display_name), 1, 4) AS first_authors
FROM {WORKS} w LEFT SEMI JOIN {T('trial_work_link_pairs')} p ON p.work_id = w.id
-- oxjob #3395: the stored study designs (slugs), Study Protocol included: the served works.study_designs no longer
-- carries it (a study's plan is the work type study-registration), and a plan published before its trial started, with no
-- "protocol" in its title, would lose its protocol link
LEFT JOIN openalex.works.works_study_design wsd ON wsd.work_id = w.id""")
# MEDLINE publication types, latest version of each candidate PMID (pubmed_works keeps only one type)
# shortcut: scans pubmed_items each night; keep an incremental pmid -> types table past ~1 h
ctas("trial_work_link_pub_types", f"""
SELECT pmid, pub_types FROM (
  SELECT MedlineCitation.PMID._VALUE AS pmid,
    transform(MedlineCitation.Article.PublicationTypeList.PublicationType, p -> p._VALUE) AS pub_types,
    row_number() OVER (PARTITION BY MedlineCitation.PMID._VALUE ORDER BY
      try_cast(MedlineCitation.DateRevised.Year AS INT) DESC NULLS LAST, try_cast(MedlineCitation.DateRevised.Month AS INT) DESC NULLS LAST,
      try_cast(MedlineCitation.DateRevised.Day AS INT) DESC NULLS LAST, ingested_at DESC) AS rn
  FROM openalex.pubmed.pubmed_items i
  LEFT SEMI JOIN {T('trial_work_link_work_facts')} f ON f.pmid = i.MedlineCitation.PMID._VALUE)
WHERE rn = 1""")
ctas("trial_work_link_typed", twl.rule_sql("(" + twl.features_sql(
    T("trial_work_link_pairs"), T("trial_work_link_work_facts"), T("trial_work_link_pub_types"), "trial_facts") + ")"))
display(spark.sql(f"SELECT rule_id, rule_type, count(*) pairs FROM {T('trial_work_link_typed')} GROUP BY ALL ORDER BY 1"))

# COMMAND ----------

# The queue: pairs only the model can type, with no verdict yet for
# this question and this card (a changed abstract, type or date re-asks; the old verdict serves until then), minus pairs that failed 3 times on this card in a week. Materialized
# before the loop, so appending verdicts can't change what is being read. Pairs this question never read go first (a
# pair with no verdict serves nothing; one whose card changed still serves its last verdict), then small classes.
VERDICT_COLS = ("registry STRING, registration_number STRING, work_id BIGINT, relation STRING, confidence DOUBLE, "
                "probabilities MAP<STRING, DOUBLE>, question_version STRING, card_hash BIGINT, model STRING")
ERRORS = I["verdicts"] + "_errors"
SPEND = I["verdicts"] + "_spend"
if not DRY:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {I['verdicts']} ({VERDICT_COLS}, decided_at TIMESTAMP)")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ERRORS} (registry STRING, registration_number STRING, work_id BIGINT,
      question_version STRING, card_hash BIGINT, status INT, error STRING, at TIMESTAMP)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SPEND} (question_version STRING, what STRING, batch INT, pairs INT, usd DOUBLE,
      at TIMESTAMP)""")
ctas("trial_work_link_queue", f"""
WITH c AS (
  SELECT t.registry, t.registration_number, t.work_id, t.rule_id,
    CASE WHEN t.rule_id <> '{twl.FULLTEXT_RULE}' THEN t.n_named END AS n_named,
    CASE WHEN t.rule_id = '{twl.FULLTEXT_RULE}' THEN t.n_printed END AS n_printed,
    named_struct('registration_number', t.registration_number, 'brief_title', f.brief_title, 'official_title', f.official_title,
      'acronym', f.acronym, 'sponsor', f.sponsor, 'study_type', f.study_type, 'phases', f.phases, 'status', f.status,
      'start_date', CAST(f.start_date AS STRING), 'primary_completion_date', CAST(f.primary_completion_date AS STRING)) AS trial,
    named_struct('title', w.title, 'type', w.work_type, 'journal', w.journal, 'publication_types', t.pub_types,
      'first_authors', w.first_authors, 'abstract', w.abstract,
      'publication_date', CAST(w.publication_date AS STRING)) AS work
  FROM {T('trial_work_link_typed')} t
  JOIN {T('trial_work_link_work_facts')} w ON w.work_id = t.work_id
  LEFT JOIN trial_facts f ON f.registry = t.registry AND f.registration_number = t.registration_number
  WHERE t.rule_type = 'model'),
h AS (SELECT c.*, CASE WHEN n_printed IS NULL THEN xxhash64(to_json(trial), to_json(work), n_named)
    ELSE xxhash64(to_json(trial), to_json(work), n_printed, 'printed') END AS card_hash FROM c)
SELECT * EXCEPT (n, n_new), CAST((n - 1) DIV {CHUNK} AS INT) AS batch FROM (
SELECT h.*, count_if(d.was_read IS NULL) OVER () AS n_new, row_number() OVER (ORDER BY coalesce(d.was_read, FALSE),
  CASE rule_id WHEN 'M5_protocol_title_trial_type' THEN 0 WHEN 'R2_title_protocol' THEN 1 WHEN 'M1_names_one_trial' THEN 2
  ELSE 3 END, xxhash64(h.registry, h.registration_number, h.work_id)) AS n
FROM h
LEFT ANTI JOIN (SELECT registry, registration_number, work_id, max_by(card_hash, decided_at) AS card_hash FROM {I['verdicts']}
  WHERE question_version = '{twl.QUESTION_VERSION}' GROUP BY registry, registration_number, work_id) v  -- the verdict the links use
  ON v.registry = h.registry AND v.registration_number = h.registration_number AND v.work_id = h.work_id
  AND v.card_hash = h.card_hash
LEFT ANTI JOIN (SELECT registry, registration_number, work_id, card_hash FROM {ERRORS}
  WHERE question_version = '{twl.QUESTION_VERSION}' AND at > current_timestamp() - INTERVAL 7 DAYS GROUP BY ALL HAVING count(*) >= 3) e
  ON e.registry = h.registry AND e.registration_number = h.registration_number AND e.work_id = h.work_id
  AND e.card_hash = h.card_hash
LEFT JOIN (SELECT DISTINCT registry, registration_number, work_id, TRUE AS was_read FROM {I['verdicts']}
  WHERE question_version = '{twl.QUESTION_VERSION}') d
  ON d.registry = h.registry AND d.registration_number = h.registration_number AND d.work_id = h.work_id
) WHERE n <= least({MAX_PAIRS}, n_new + {MAX_REREADS})""")
n_queue = spark.table(T("trial_work_link_queue")).count()
print(f"queue: {n_queue:,} pairs for {twl.QUESTION_VERSION}")
if DRY or n_queue == 0:
    dbutils.notebook.exit(f"queue {n_queue}")
# The text around the number, for the queued pairs of FULLTEXT_RULE only. The full texts are ~1.5 TB, clustered by work:
# a short id list reads just those rows; a backfill joins.
queued = f"(SELECT registry, registration_number, work_id FROM {T('trial_work_link_queue')} WHERE rule_id = '{twl.FULLTEXT_RULE}')"
survivors = T("trial_work_link_survivors")
ids = [r["work_id"] for r in spark.sql(f"""SELECT work_id FROM {queued} UNION
SELECT s.loser_work_id FROM {survivors} s JOIN {queued} q ON q.work_id = s.survivor_work_id LIMIT 10001""").collect()]
some = f"WHERE work_id IN ({', '.join(map(str, ids)) or 'NULL'})" if len(ids) <= 10000 else ""
ctas("trial_work_link_excerpts", twl.excerpts_sql(
    queued, survivors, I["mention_sources"],
    f"(SELECT work_id, found_in, token, char_offset FROM {I['candidates']} {some})",
    f"(SELECT work_id, fulltext FROM {I['fulltext']} {some})"))
n_text = spark.table(T("trial_work_link_excerpts")).count()
print(f"text around the number: {n_text:,} of {spark.sql(f'SELECT count(*) FROM {queued}').first()[0]:,} queued pairs")

# COMMAND ----------

client = sd.JevClient(dbutils.secrets.get(scope="typesafe", key="api_key"), concurrency=64, rps=200,
                      broker_token=sd.broker_token(dbutils), job="clinical_trial_links")
CHOICES = set(twl.QUESTION["relation"]["criteria"])
RESERVE = 0.00009   # dollars a pair, set aside before a batch is read (measured: 0.0000862 with excerpts, 0.0000572 without)
BATCH_SECONDS = 900   # a batch takes ~100 s; calls still out by then are left for the next run


def book(what, batch, pairs, usd):
    spark.sql(f"""INSERT INTO {SPEND} VALUES ('{twl.QUESTION_VERSION}', '{what}', {batch}, {pairs}, {usd:.6f},
      current_timestamp())""")


def spent():
    return spark.sql(f"""SELECT coalesce(sum(usd), 0) usd FROM {SPEND}
      WHERE question_version = '{twl.QUESTION_VERSION}' AND at > current_timestamp() - INTERVAL 7 DAYS""").collect()[0]["usd"]


# One query per batch, not one iterator held open over the whole queue: on 11 Dec 2026 a run died and its retry hung
# between batches. Each batch's dollars are set aside before it is read and settled after, so a run that dies in the
# middle still counts, and the cap holds across restarts.
rows_all = errs_all = 0
for batch in range((n_queue - 1) // CHUNK + 1):
    chunk = [r.asDict(recursive=True) for r in spark.sql(
        f"""SELECT q.* EXCEPT (batch), x.excerpts FROM {T('trial_work_link_queue')} q
        LEFT JOIN {T('trial_work_link_excerpts')} x USING (registry, registration_number, work_id)
        WHERE q.batch = {batch}""").collect()]
    reserve, so_far = len(chunk) * RESERVE, spent()
    if so_far + reserve > MAX_USD:
        print(f"STOPPED AT THE CAP: ${so_far:.2f} spent on {twl.QUESTION_VERSION} in 7 days, the next batch needs "
              f"${reserve:.2f}, max_usd is ${MAX_USD:.2f}; {n_queue - rows_all - errs_all:,} pairs left unread")
        break
    book("set aside", batch, len(chunk), reserve)
    usd0 = client.usd
    rows, errs = [], []
    ex = ThreadPoolExecutor(64)
    futs = {ex.submit(client.decide, twl.state(c), twl.QUESTION): c for c in chunk}
    finished, late = wait(futs, timeout=BATCH_SECONDS)
    ex.shutdown(wait=False, cancel_futures=True)   # never block on a stuck call; its pair stays queued
    for f in finished:
        c = futs[f]
        key = (c["registry"], c["registration_number"], int(c["work_id"]))
        try:
            r = f.result()
            a = (r.get("answers") or {}).get("relation") or {}
            if not r.get("ok") or a.get("choice") not in CHOICES or "results" not in (a.get("probabilities") or {}):
                errs.append(key + (twl.QUESTION_VERSION, int(c["card_hash"]), int(r.get("status") or -2),
                                   str(r.get("error") or "malformed answer")[:300]))
                continue  # errors are never verdicts: the pair stays queued (3 strikes per card)
            rows.append(key + (a["choice"], float(a.get("confidence") or 0),
                               {k: float(v) for k, v in (a.get("probabilities") or {}).items()},
                               twl.QUESTION_VERSION, int(c["card_hash"]), r.get("model") or "jev"))
        except Exception as e:  # never lose the chunk to one bad call
            errs.append(key + (twl.QUESTION_VERSION, int(c["card_hash"]), -1, repr(e)[:300]))
    if late:
        print(f"batch {batch}: {len(late):,} calls not back after {BATCH_SECONDS} s; their pairs stay queued")
    book("settled", batch, len(rows), client.usd - usd0 - reserve)
    if rows:
        (spark.createDataFrame(rows, VERDICT_COLS).selectExpr("*", "current_timestamp() AS decided_at")
         .write.mode("append").saveAsTable(I["verdicts"]))
    if errs:
        (spark.createDataFrame(errs, "registry STRING, registration_number STRING, work_id BIGINT, question_version STRING, "
                               "card_hash BIGINT, status INT, error STRING")
         .selectExpr("*", "current_timestamp() AS at").write.mode("append").saveAsTable(ERRORS))
    rows_all += len(rows); errs_all += len(errs)
    print(f"{rows_all:,} verdicts, {errs_all:,} errors, ${client.usd:.2f} this run, ${spent():.2f} of ${MAX_USD:.2f}", flush=True)
    if len(errs) + len(late) > len(chunk) / 2:
        raise RuntimeError(f"{len(errs):,} of {len(chunk):,} calls failed and {len(late):,} never came back in one batch"
                           f"{' (first: ' + errs[0][-1] + ')' if errs else ''}; stopping")
print(f"done: {rows_all:,} verdicts appended, {errs_all:,} errors, ${client.usd:.2f}")
