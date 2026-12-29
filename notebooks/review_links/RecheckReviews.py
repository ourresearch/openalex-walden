"""Published reviews are asked about every day: one its author or host withdrew leaves OpenAlex (oxjob #2481, 29 Dec 2026).

A review that is removed or changed at its host is removed or changed here within about a day (RULINGS § 3 'Reviews, daily recheck').
Edits already arrive with the nightly DataCite and Crossref harvests; a withdrawn DataCite record just stops being listed,
which only the monthly re-check (#1251) saw.

Twice a day (jobs/review_recheck.yaml, 00:30 and 12:30 UTC):
  1. Who is asked: every DataCite DOI on every peer review and book review, on the other works that are the review in a served
     review link (an audit typed preprint), and on every review this job already found withdrawn. Not a work that also has a
     Crossref DOI: that one cannot be withdrawn (its retraction arrives as an edit), so the review is still published there.
     Reviews with no DOI (Agents4Science 2025 on OpenReview) can't be asked: OpenReview answers machines only with an account.
  2. review_hosts.check asks DataCite, doi.org and Zenodo. A work is withdrawn when all its DataCite DOIs are gone; one live
     version keeps it. No clear answer changes nothing (review_state.py has the rules, test_review_state.py their cases).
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
SCHEMA = """doi STRING, work_id BIGINT, is_ai BOOLEAN, status STRING, detail STRING, checked_at TIMESTAMP, gone_since TIMESTAMP,
  last_live_at TIMESTAMP, work_withdrawn BOOLEAN, work_confirmed BOOLEAN"""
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
  SELECT id, coalesce(exists(authorships, a -> a.author.type = 'software-agent'), false) AS is_ai
  FROM openalex.works.openalex_works WHERE type IN ('peer-review', 'book-review')
),
w AS (
  SELECT origin_work_id AS id FROM openalex.works.work_review_links WHERE served
  UNION SELECT id FROM rv
  UNION SELECT coalesce(m.merge_into_id, s.work_id) FROM {STATE} s LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = s.work_id WHERE s.work_withdrawn
),
l AS (  -- a withdrawn record keeps its row here, so a review published again is found again
  SELECT coalesce(m.merge_into_id, l.work_id) AS work_id, lower(l.native_id) AS doi, l.provenance
  FROM openalex.works.location_work_ids l
  LEFT JOIN openalex.works.merged_work_ids_map m ON m.id = l.work_id
  WHERE l.provenance IN ('datacite', 'crossref') AND l.native_id_namespace = 'doi'
),
j AS (
  SELECT DISTINCT l.doi, l.work_id, l.provenance, max(l.provenance = 'crossref') OVER (PARTITION BY l.work_id) AS has_crossref
  FROM l JOIN w ON w.id = l.work_id
)
SELECT j.doi, j.work_id, coalesce(rv.is_ai, false) AS is_ai
FROM j LEFT JOIN rv ON rv.id = j.work_id
WHERE j.provenance = 'datacite' AND NOT j.has_crossref""").collect()
work = {r["doi"]: r["work_id"] for r in pop}
ai = {r["doi"] for r in pop if r["is_ai"]}
if len(work) != len(pop):
    raise RuntimeError("a DOI belongs to two works: nothing asked, nothing written")
print(f"{len(work):,} DOIs of {len(set(work.values())):,} reviews to ask about, {len(set(work[d] for d in ai)):,} of the reviews by AI")

# ---- 2. ask ----
answers = review_hosts.check(list(work))
n = Counter(s for s, _ in answers.values())
rows, withdrawn, confirmed = next_state(prev, work, ai, answers, sql("SELECT current_timestamp() AS t").collect()[0]["t"])
new = withdrawn - {r["work_id"] for r in prev.values() if r["work_withdrawn"]}
print(f"answers {dict(n)}; {len(withdrawn)} reviews withdrawn, {len(new)} of them new, {len(confirmed)} confirmed, after {time.time() - T0:.0f} s")
for r in sorted(rows, key=lambda r: (r["status"], r["doi"])):
    if r["status"] != "live":
        print(" ", r["status"], r["doi"], f"W{r['work_id']}", r["detail"])
if n["unknown"] > 0.2 * max(1, len(answers)):
    raise RuntimeError(f"{n['unknown']:,} of {len(answers):,} DOIs got no clear answer: a host is down; nothing written")
if len(new) > MAX_NEW:
    raise RuntimeError(f"{len(new)} reviews newly withdrawn > --max-new-gone {MAX_NEW}: nothing written; look before raising it")
spark.createDataFrame([tuple(r[f] for f in FIELDS) for r in rows], SCHEMA).createOrReplaceTempView("next_rows")


def write():
    # ---- 3. the table, replaced whole ----
    sql(f"INSERT OVERWRITE TABLE {STATE} ({', '.join(FIELDS)}) SELECT {', '.join(FIELDS)} FROM next_rows")

    # ---- 4. the denylist: this endpoint's rows made equal to the confirmed reviews' records (a run cut short here is finished by the next) ----
    sql(f"""
    CREATE OR REPLACE TEMP VIEW want AS
    WITH k AS (  -- the withdrawn DOIs, and Zenodo's own feed copy of the same records
      SELECT 'datacite' AS provenance, 'doi' AS ns, doi AS id, work_id FROM {STATE} WHERE work_confirmed
      UNION ALL
      SELECT 'repo', 'pmh', concat('oai:zenodo.org:', substr(doi, 16)), work_id
      FROM {STATE} WHERE work_confirmed AND doi RLIKE '^10[.]5281/zenodo[.][0-9]+$'
    )
    SELECT DISTINCT l.provenance, l.native_id_namespace, l.native_id, k.work_id
    FROM openalex.works.location_work_ids l JOIN k ON l.provenance = k.provenance AND l.native_id_namespace = k.ns AND lower(l.native_id) = k.id""")
    same = "w.provenance = d.provenance AND w.native_id_namespace = d.native_id_namespace AND w.native_id = d.native_id"
    want = sql("SELECT * FROM want").collect()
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
