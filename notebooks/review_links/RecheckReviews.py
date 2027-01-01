"""Published reviews are asked about every day: one its author or host withdrew leaves OpenAlex (oxjob #2481, 29 Dec 2026).

A review that is removed or changed at its host is removed or changed here within about a day (RULINGS § 3 'Reviews, daily recheck').
Edits already arrive with the nightly DataCite and Crossref harvests; a withdrawn DataCite record just stops being listed,
which only the monthly re-check (#1251) saw.

Twice a day (jobs/review_recheck.yaml, 00:30 and 12:30 UTC):
  1. Who is asked: every DataCite DOI on every peer review and book review, on the other works that are the review in a served
     review link (an audit typed preprint), and on every review this job already found withdrawn. Not a work that another
     host publishes too (ELSEWHERE: a Crossref DOI, which can't be withdrawn, or a PubMed, mEDRA or repository record): a
     lapsed DataCite DOI, such as ResearchGate's copy of a journal's review, doesn't withdraw it there. Copies of the
     same deposit don't count (Zenodo's and figshare's own feeds, the SHARE aggregator), nor does MAG (a frozen snapshot) or a
     page we read ourselves.
     Reviews with no DOI (Agents4Science 2025 on OpenReview) can't be asked: OpenReview answers machines only with an account.
  2. review_hosts.check asks DataCite, doi.org and Zenodo, and the host itself about a DOI that DataCite hides. A work is
     withdrawn when all its DataCite DOIs are gone; one live version keeps it. No clear answer changes nothing (review_state.py has the rules, test_review_state.py their cases).
  3. openalex.works.review_recheck keeps one row per DOI. CreateWorkReviewLinks reads it: a withdrawn review's links leave with
     the next Work Links run (18:00 UTC), after one answer.
  4. Gone again on every DOI in a run at least 11 h after the first gone answer: its records go on openalex.works.location_denylist (endpoint
     oxjob2481_review_withdrawn) and the work leaves with the next End 2 End (03:00 UTC). Published again: the rows are deleted
     and the work comes back the same way.
Safety stop: more than --max-new-gone reviews newly withdrawn in one run fails the run before anything is written (a host
outage, or a repository that moved): look, then run once with a higher number.
Every run adds a row to openalex.works.review_recheck_runs.

Undo: pause the job; DELETE FROM openalex.works.location_denylist WHERE endpoint = 'oxjob2481_review_withdrawn' (works come back
the next night); TRUNCATE TABLE openalex.works.review_recheck (links come back with the next Work Links run).
    argv: [--dry-run 0] [--max-new-gone 40]
"""
import os
import sys
import time
from collections import Counter
from datetime import timedelta

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import review_hosts  # noqa: E402
from review_state import FIELDS, next_state  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def arg(k, d):
    return type(d)(next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d))


DRY, MAX_NEW = arg("--dry-run", 0), arg("--max-new-gone", 40)
STATE, RUNS = "openalex.works.review_recheck", "openalex.works.review_recheck_runs"
DENY, ENDPOINT = "openalex.works.location_denylist", "oxjob2481_review_withdrawn"
ELSEWHERE = ("crossref", "pubmed", "medra", "repo", "repo_backfill")  # a record from one of these: another host publishes it too
SCHEMA = """doi STRING, work_id BIGINT, is_ai BOOLEAN, status STRING, detail STRING, checked_at TIMESTAMP, gone_since TIMESTAMP,
  last_live_at TIMESTAMP, work_withdrawn BOOLEAN, work_confirmed BOOLEAN, title STRING"""
T0 = time.time()


def sql(q):
    return spark.sql("-- oxjob 2481\n" + q)


sql(f"""CREATE TABLE IF NOT EXISTS {STATE} ({SCHEMA})
  COMMENT 'oxjob #2481: the last answer on every DataCite DOI of a peer review, book review or linked review (RecheckReviews, twice a day); gone_since = first of the unbroken gone answers; work_withdrawn = every DOI of the work is gone, read by CreateWorkReviewLinks; work_confirmed = gone again at least 11 h later, so its records are on location_denylist'""")
sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_at TIMESTAMP, dois INT, reviews INT, ai_reviews INT, live INT, moved INT, gone INT, unknown INT,
  reviews_withdrawn INT, records_listed INT, records_restored INT, seconds INT)
  COMMENT 'oxjob #2481: one row per RecheckReviews run'""")

# ---- 1. who is asked ----
prev = {r["doi"]: r.asDict() for r in sql(f"SELECT * FROM {STATE}").collect()}
pop = sql(f"""
WITH rv AS (
  SELECT id, type, title, coalesce(exists(authorships, a -> a.author.type = 'software-agent'), false) AS is_ai FROM openalex.works.openalex_works
),
w AS (
  SELECT origin_work_id AS id FROM openalex.works.work_review_links WHERE served
  UNION SELECT id FROM rv WHERE type IN ('peer-review', 'book-review')
  UNION SELECT coalesce(m.merge_into_id, s.work_id) FROM {STATE} s LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = s.work_id WHERE s.work_withdrawn
),
l AS (
  SELECT coalesce(m.merge_into_id, l.work_id) AS work_id, lower(l.native_id) AS doi, l.native_id_namespace AS ns, l.provenance
  FROM openalex.works.location_work_ids l
  LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = l.work_id
  WHERE l.provenance IN {('datacite', *ELSEWHERE)}
),
j AS (
  SELECT DISTINCT l.doi, l.ns, l.work_id, l.provenance, max(l.provenance IN {ELSEWHERE} AND l.doi NOT RLIKE 'zenodo|figshare|^oai:share.osf.io') OVER (PARTITION BY l.work_id) AS elsewhere
  FROM l JOIN w ON w.id = l.work_id
),
q AS (
  SELECT doi, work_id FROM j WHERE provenance = 'datacite' AND ns = 'doi' AND NOT elsewhere
  UNION  -- a withdrawn review that has left OpenAlex: asked on, so that it stays out, and is found if published again. "NOT IN j", not "NOT IN l": the
         -- night after it leaves, the work map gives its DOIs new, empty work ids, so they are in l under works nobody asks about (1 Jan 2027: 15 of 16 lost)
  SELECT s.doi, coalesce(m.merge_into_id, s.work_id) FROM {STATE} s LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = s.work_id
  WHERE s.work_withdrawn AND s.doi NOT IN (SELECT doi FROM j WHERE doi IS NOT NULL)
)
SELECT q.doi, q.work_id, rv.title, coalesce(rv.is_ai, false) OR s.work_id IS NOT NULL AS is_ai
FROM q LEFT JOIN rv ON rv.id = q.work_id
LEFT JOIN (SELECT DISTINCT work_id FROM openalex.works.review_screen WHERE made_by_ai = 'yes' AND coalesce(done_by, '') <> 'person') s ON s.work_id = q.work_id""").collect()
work = {r["doi"]: r["work_id"] for r in pop}
ai = {r["doi"] for r in pop if r["is_ai"]}
if len(work) != len(pop):
    raise RuntimeError("a DOI belongs to two works: nothing asked, nothing written")
print(f"{len(work):,} DOIs of {len(set(work.values())):,} reviews to ask about, {len(set(work[d] for d in ai)):,} of the reviews by AI")

# ---- 2. ask ----
title = {r["doi"]: r["title"] or (prev.get(r["doi"]) or {}).get("title") for r in pop}  # a review that left OpenAlex keeps the title it had
answers = review_hosts.check(list(work), title, first=ai)
n = Counter(s for s, _ in answers.values())
NOW = sql("SELECT current_timestamp() AS t").collect()[0]["t"]
rows, withdrawn, confirmed = next_state(prev, work, ai, answers, NOW)
new = withdrawn - {r["work_id"] for r in prev.values() if r["work_withdrawn"]}
print(f"answers {dict(n)}; {len(withdrawn)} reviews withdrawn, {len(new)} of them new, {len(confirmed)} confirmed, after {time.time() - T0:.0f} s")
for r in sorted(rows, key=lambda r: (r["status"], r["doi"])):
    if r["status"] != "live":
        print(" ", r["status"], r["doi"], f"W{r['work_id']}", r["detail"])
if n["unknown"] > 0.2 * max(1, len(answers)):
    raise RuntimeError(f"{n['unknown']:,} of {len(answers):,} DOIs got no clear answer: a host is down; nothing written")
if len(new) > MAX_NEW:
    raise RuntimeError(f"{len(new)} reviews newly withdrawn > --max-new-gone {MAX_NEW}: nothing written; look before raising it")
COLS = (*FIELDS, "title")
spark.createDataFrame([tuple({**r, "title": title[r["doi"]]}[c] for c in COLS) for r in rows], SCHEMA).createOrReplaceTempView("next_rows")


def write():
    # ---- 3. the table, replaced whole ----
    sql(f"INSERT OVERWRITE TABLE {STATE} ({', '.join(COLS)}) SELECT {', '.join(COLS)} FROM next_rows")

    # ---- 4. the denylist: this endpoint's rows made equal to the confirmed reviews' records (a run cut short here is finished by the next) ----
    want = sql(f"""
    -- every record of a confirmed review: one that another host also publishes is never asked about, so what is left are copies of the same deposit
    SELECT DISTINCT l.provenance, l.native_id_namespace, l.native_id, k.work_id
    FROM openalex.works.location_work_ids l LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = l.work_id
    JOIN (SELECT DISTINCT work_id FROM {STATE} WHERE work_confirmed) k ON k.work_id = coalesce(m.merge_into_id, l.work_id)
    UNION  -- once a review has left, its records are only here: a row goes when this run found its review published again, never because it wasn't asked
    SELECT d.provenance, d.native_id_namespace, d.native_id, coalesce(m.merge_into_id, d.work_id)
    FROM {DENY} d LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = d.work_id
    WHERE d.endpoint = '{ENDPOINT}' AND coalesce(m.merge_into_id, d.work_id) NOT IN (SELECT work_id FROM {STATE} WHERE NOT work_confirmed AND work_id IS NOT NULL)""").collect()
    spark.createDataFrame([tuple(r) for r in want], "provenance STRING, native_id_namespace STRING, native_id STRING, work_id BIGINT").createOrReplaceTempView("want")
    same = "w.provenance = d.provenance AND w.native_id_namespace = d.native_id_namespace AND w.native_id = d.native_id"
    have = sql(f"SELECT provenance, native_id_namespace, native_id FROM {DENY} WHERE endpoint = '{ENDPOINT}'").collect()
    keys = {tuple(r)[:3] for r in want}
    restored, listed = len({tuple(r) for r in have} - keys), len(keys - {tuple(r) for r in have})
    if restored:
        sql(f"DELETE FROM {DENY} d WHERE d.endpoint = '{ENDPOINT}' AND NOT EXISTS (SELECT 1 FROM want w WHERE {same})")
    if listed:
        sql(f"""INSERT INTO {DENY} (provenance, native_id_namespace, native_id, work_id, endpoint, group_n, listed_at)
        SELECT provenance, native_id_namespace, native_id, work_id, '{ENDPOINT}', CAST(NULL AS BIGINT), current_timestamp()
        FROM want w LEFT ANTI JOIN {DENY} d ON d.endpoint = '{ENDPOINT}' AND {same}""")
    sql(f"""INSERT INTO {RUNS} VALUES (current_timestamp(), {len(answers)}, {len(set(work.values()))}, {len(set(work[d] for d in ai))}, {n['live']}, {n['moved']},
      {n['gone']}, {n['unknown']}, {len(withdrawn)}, {listed}, {restored}, {int(time.time() - T0)})""")
    print(f"{listed} records put on the denylist, {restored} taken off")


if not DRY:
    write()

# every AI review has to be checked daily (RULINGS § 3, 30 Dec 2026): fail, with the answers written, when one has gone over a day without an answer
late = [r["doi"] for r in rows if r["is_ai"] and r["doi"] in prev and (r["checked_at"] is None or r["checked_at"] < NOW - timedelta(hours=25))]
print(f"AI reviews: {len(ai)} DOIs, {len(late)} without an answer for over a day")
if late:
    raise RuntimeError(f"written, but {len(late)} DOIs of AI reviews have had no answer for over a day: {late[:20]}")
