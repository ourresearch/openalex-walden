# Databricks notebook source
# MAGIC %md
# MAGIC # Publishers' own review labels: daily rows for `record_declared_types` (oxjob #2759, after #2728)
# MAGIC
# MAGIC Publishers label review articles on the DOI landing page (`citation_article_type` 'Review article', Springer
# MAGIC `dc.type` ReviewPaper, OJS review sections, ScienceDirect's own 'Review article' / 'Short review'). Crossref says only
# MAGIC `journal-article`, so the type cascade served these reviews as articles, and `type:review` missed them. Oxjob #2728
# MAGIC (night 2026-12-01) and #2759 (wave 2b) wrote `record_declared_types` rows (platform `publisher-labels`, type
# MAGIC `review`) for the labelled reviews that passed a guard and Jev; the End 2 End's CreateWorksBase gives a work typed
# MAGIC article the type of its leading record's row. New items and newly crawled pages would stay article, so this notebook
# MAGIC re-runs the same rule every day and **adds** rows for keys that have none. It never updates or deletes a row.
# MAGIC
# MAGIC **The rule** (#2728 `work/review_class.sql`, `sd_review_src.sql`, `review_guard2.sql`, `jev/review_jev.py`; #2759
# MAGIC `work/wave2b_prereg.md`; bars: #2728 bar 5 60/60 + 60/60, #2759 bar 6 and its extended audit; outside reviews):
# MAGIC - **Label** (stored crawl of the DOI's landing page, `openalex.landing_page.meta_tags_for_work_type`, exact values):
# MAGIC   outside ScienceDirect, `dc.type` reviewpaper / review / review article / systematic review / mini review;
# MAGIC   `citation_article_type` review article / review paper / mini review / systematic review / review-article /
# MAGIC   meta-analysis / narrative review / invited review / short review / reviews, or 'review' outside Project MUSE
# MAGIC   (MUSE's 'review' is a book, performance or recording review); `dc.type.articletype` and `citation_section` review
# MAGIC   section names. Traps left out: Atypon `dc.Type` 'review-article' and OJS `dcterms.type` 'review article' (stamped on
# MAGIC   research articles). A page that also names another kind (book, film, letter, editorial, case, news ...) abstains.
# MAGIC   On ScienceDirect pages (#2574 types their other labels), `citation_article_type` 'Review article' / 'Short review'
# MAGIC   / 'Mini review' / 'Systematic review', when the page's citation_doi is the DOI or the page names none (as #2728).
# MAGIC - **Guard (#2728 guard v2):** #1976's model also says review at >= 0.95; >= 20 references; an abstract of >= 100
# MAGIC   characters that starts with no ASCII lowercase letter and ends with terminal punctuation (a heuristic against a
# MAGIC   body-text fragment or a cut abstract; Greek-letter and digit starts are chemical names, kept); no explicit research
# MAGIC   label beside the review label; no guideline, case-report, protocol, bibliometric or review-essay title; a structured
# MAGIC   or research-worded abstract only with a strict review word.
# MAGIC - **Jev** (TypeSafe's decision model, pinned `jev-1.13.0`): Choice `review-v1` on the title, journal, year and first
# MAGIC   2,500 characters of the abstract; kept at p(review) >= 0.98; an abstract over 2,500 characters is asked again whole
# MAGIC   (`review-v1-full`) and must clear 0.98 too. Answers are kept in `openalex.works.publisher_review_jev`, keyed on the
# MAGIC   work, the question and `input_sha` (a hash of the title, journal, year and whole abstract Jev was sent), so a work
# MAGIC   is asked once, and again only when what Jev would read changes. A (work, question, input) that failed 3 times is
# MAGIC   not asked again.
# MAGIC - **Rows:** keyed on the DOI's own Crossref record leading the work. A record gets a row only when every work it leads
# MAGIC   that is still article is kept for that record, at least one is, none has a type curation and none is under 7 days
# MAGIC   old (its works share its DOI, so one page and one family). A record with any platform's row keeps it. Rows are not revisited when evidence changes
# MAGIC   later (as every rdt producer); a type curation still beats the row (walden ce77332e).
# MAGIC
# MAGIC **Guards:** never writes while the End 2 End runs, nor after 02:30 UTC (the End 2 End starts at 03:00 UTC; the job
# MAGIC runs at 01:35 UTC, after the notice job, no queue); a work waits 7 days after it is created; at most `max_jev_calls` Jev
# MAGIC questions of each kind a run (a normal day asks tens to hundreds; the rest wait); a run fails (and so reaches Sentry)
# MAGIC when Jev is out of credit or more than 10% of a batch fails; stops before writing when a run would add more than
# MAGIC `max_new_rows` rows or type more than `max_new_works` works, when a forecast work is not a kept work, or when a key
# MAGIC would repeat; after the write, any key repeated by a concurrent writer has this run's copy deleted and the run fails.
# MAGIC Scratch tables are named with the run id and dropped at the end. **Dry run:** `dry_run` = `true` asks Jev and records
# MAGIC its answers (facts about the items, not rows), counts and samples; it never writes the rdt table.
# MAGIC **Revert one run:** pause the job (`pause_status: PAUSED` in `jobs/publisher_review_labels.yaml`, pushed) and cancel
# MAGIC any active run, then delete the run's rows by the UTC timestamp it printed:
# MAGIC `DELETE FROM openalex.works.record_declared_types WHERE oxjob = 2759 AND platform = 'publisher-labels' AND harvested_at = timestamp'<run ts>+00:00'`
# MAGIC (never while the End 2 End runs). The next night types those works back as article. Keep the job paused until the
# MAGIC rule is fixed: its cached Jev answers would write the same rows again.

# COMMAND ----------

import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from utils import study_design as sd  # noqa: E402  (JevClient: paced, retrying, pinned jev-1.13.0; the Jev broker)

spark.conf.set("spark.sql.session.timeZone", "UTC")

RDT = "openalex.works.record_declared_types"
MEMO = "openalex.works.publisher_review_jev"
END2END_JOB_ID = 616701029470182
PLATFORM = "publisher-labels"
OXJOB = 2759
TAU = 0.98
ABS_CHARS = 2500
TITLE_CHARS, JOURNAL_CHARS = 400, 200  # what Jev reads of each; input_sha hashes the same cut
JEV_THREADS = 32
WRITE_DEADLINE_UTC = (2, 30)  # no write at or after 02:30 UTC: the End 2 End starts at 03:00 UTC and reads this table
MAX_FAILS = 3                 # a (work, question, input) that failed this often is not asked again

dbutils.widgets.text("max_new_rows", "1000")
MAX_NEW_ROWS = int(dbutils.widgets.get("max_new_rows"))
dbutils.widgets.text("max_new_works", "2000")
MAX_NEW_WORKS = int(dbutils.widgets.get("max_new_works"))
dbutils.widgets.text("max_jev_calls", "20000")
MAX_JEV_CALLS = int(dbutils.widgets.get("max_jev_calls"))
dbutils.widgets.text("dry_run", "false")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
dbutils.widgets.text("keep_scratch", "false")  # a dry run that keeps its scratch tables, to compare with a hand-built set
KEEP_SCRATCH = DRY_RUN and dbutils.widgets.get("keep_scratch").strip().lower() == "true"
RUN_TS = spark.sql("SELECT date_format(date_trunc('second', current_timestamp()), 'yyyy-MM-dd HH:mm:ss') AS t").first()["t"]
RUN_ID = RUN_TS.replace("-", "").replace(":", "").replace(" ", "_")
SCRATCH = f"openalex.transient.oxjob2759_review_daily_{RUN_ID}"
NEW = SCRATCH + "_new"
FORECAST = SCRATCH + "_forecast"
print(f"run {RUN_TS} UTC dry_run={DRY_RUN} max_new_rows={MAX_NEW_ROWS:,} max_new_works={MAX_NEW_WORKS:,} "
      f"max_jev_calls={MAX_JEV_CALLS:,} scratch={SCRATCH}")


def drop_scratch():
    if KEEP_SCRATCH:
        return
    for t in (SCRATCH, NEW, FORECAST):
        spark.sql(f"DROP TABLE IF EXISTS {t}")


def end2end_active():
    from databricks.sdk import WorkspaceClient
    return [r.run_id for r in WorkspaceClient().jobs.list_runs(job_id=END2END_JOB_ID, active_only=True)]


def past_deadline():
    now = datetime.now(timezone.utc)
    return (now.hour, now.minute) >= WRITE_DEADLINE_UTC and now.hour < 12


def write(sql):
    """Run one write to the rdt table; retry when another producer writes it at the same moment. Never while the End 2 End
    runs or after the deadline: checked before every attempt (a check, not a lock; the 02:30 UTC deadline leaves 30 min)."""
    for attempt in range(4):
        active = end2end_active()
        if active or past_deadline():
            why = f"Walden End 2 End started (runs {active})" if active else "past 02:30 UTC"
            drop_scratch()
            dbutils.notebook.exit(f"skipped: {why}; the next run adds these rows.")
        try:
            return spark.sql(sql)
        except Exception as e:  # noqa: BLE001
            if "Concurrent" not in str(e) or attempt == 3:
                raise
            print(f"concurrent write, retry {attempt + 1}: {str(e)[:200]}")
            time.sleep(60 * (attempt + 1))


active = end2end_active()
if active and not DRY_RUN:
    dbutils.notebook.exit(f"skipped: Walden End 2 End is running (runs {active}); it reads {RDT}. The next run adds these rows.")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {MEMO} (
  work_id BIGINT NOT NULL, label_version STRING NOT NULL, input_sha STRING NOT NULL, ok BOOLEAN, choice STRING,
  p_review DOUBLE, probs MAP<STRING, DOUBLE>, jev_model STRING, input_tokens INT, error STRING, asked_at TIMESTAMP, oxjob INT
) CLUSTER BY (work_id)
COMMENT 'Jev review-v1 / review-v1-full answers for publisher-labelled review candidates (oxjob #2728, #2759). Append-only. input_sha = sha2 of title (first 400 chars, or (no title)), journal (first 200), year and the whole abstract, joined by chr(1): what Jev was sent. Read by PublisherReviewLabels.'
""")

# COMMAND ----------

# MAGIC %md ## 1. Every labelled review still typed article that passes the guard, whose record has no row yet

# COMMAND ----------

# input_sha: the same expression seeded the memo from #2728's and #2759's original inputs (#2759 work/seed_memo.sql)
BUILD_SQL = r"""
CREATE OR REPLACE TABLE __SCRATCH__ AS
WITH pg0 AS (
  -- every label value below contains 'review' or 'meta-analysis', so only pages with such a tag carry their tags through
  -- the one-page-per-DOI pick (the pick itself still sees every page, so an older labelled page never beats a newer one)
  SELECT lower(native_id) doi, IF(c, tx_meta, NULL) tx_meta,
    c AND coalesce(tx_page_title RLIKE '(ScienceDirect|-\\s*S(c(i(e(n(c(e(D(i(r(e(c(t)?)?)?)?)?)?)?)?)?)?)?)?)$', FALSE) sd_title
  FROM (SELECT *, exists(coalesce(tx_meta, array()), t -> lower(t) LIKE '%review%' OR lower(t) LIKE '%meta-analysis%') c
        FROM __META__ WHERE native_id_namespace = 'doi' AND native_id LIKE '10.%')
  QUALIFY row_number() OVER (PARTITION BY lower(native_id) ORDER BY derived_at DESC) = 1),
pg AS (
  SELECT doi, sd_title, (doi LIKE '10.1016/%' OR sd_title) is_sd,
    filter(transform(coalesce(tx_meta, array()), t -> named_struct(
        'n', lower(regexp_extract(t, '(?:name|property)="([^"]{1,60})"', 1)),
        'v', lower(trim(regexp_extract(t, 'content="([^"]{0,80})"', 1))))),
      x -> x.n IN ('dc.type', 'citation_article_type', 'prism.contenttype', 'dcterms.type', 'article-type', 'articletype',
                   'dc.type.articletype', 'prism.section', 'citation_section', 'dc.subject.type', 'article:section')) tags,
    lower(regexp_extract(array_join(filter(coalesce(tx_meta, array()), t -> lower(t) LIKE '%citation_article_type%'), ' '), 'content="([^"]{1,60})"', 1)) sd_cat,
    lower(regexp_extract(array_join(filter(coalesce(tx_meta, array()), t -> lower(t) LIKE '%citation_doi%'), ' '), 'content="([^"]{1,200})"', 1)) cdoi
  FROM pg0 WHERE tx_meta IS NOT NULL),
lab AS (
  -- family 'labels': a non-ScienceDirect page with an exact review label, no MUSE 'review', no other kind named
  SELECT doi, 'labels' fam,
    array_join(array_sort(transform(filter(tags, t -> t.v RLIKE 'review|meta-analysis'), t -> concat(t.n, '=', t.v))), ' | ') labs,
    exists(tags, t -> t.v RLIKE '^(originalpaper|original[ -](article|paper|research|contribution|investigation)s?|research[ -](article|paper|letter)s?|research|technical (article|note)|perspectives?|viewpoints?|opinion|short communication|brief (report|communication)|(study )?protocols?|data (descriptor|note)|software|hypothesis|essay|commentary)$' OR t.v RLIKE 'theoret') conflict
  FROM pg
  WHERE NOT is_sd
    AND exists(tags, t -> (t.n = 'dc.type' AND t.v IN ('reviewpaper','review','review article','systematic review','mini review','minireview'))
                   OR (t.n = 'citation_article_type' AND t.v IN ('review article','review paper','mini review','mini-review','minireview',
                        'systematic review','review-article','systematic review and meta-analysis','meta-analysis','narrative review',
                        'invited review','short review','reviews'))
                   OR (t.n = 'citation_article_type' AND t.v = 'review' AND regexp_extract(doi, '^(10\\.[0-9]+)/', 1) <> '10.1353')
                   OR (t.n = 'dc.type.articletype' AND t.v IN ('review article','review articles','review','literature review','review paper',
                        'review article(s)','systematic review','systematic reviews','mini review','mini-review'))
                   OR (t.n = 'citation_section' AND t.v IN ('review','clinical review','reviews','review article','review articles')))
    AND NOT (regexp_extract(doi, '^(10\\.[0-9]+)/', 1) = '10.1353' AND exists(tags, t -> t.n = 'citation_article_type' AND t.v = 'review'))
    AND NOT exists(tags, t -> t.v RLIKE 'book|film|product|peer ?review|correspond|letter|editorial|erratum|correction|retract|news|comment|case|abstract|announc|obitu')
  UNION ALL
  -- family 'sd': ScienceDirect's own review label (one citation_article_type per page, so no conflict test), on the
  -- DOI's own page (citation_doi equal, or absent: #2728's rule)
  SELECT doi, 'sd' fam, concat('citation_article_type=', sd_cat) labs, FALSE conflict
  FROM pg
  WHERE sd_title AND sd_cat IN ('review article', 'short review', 'mini review', 'mini-review', 'minireview', 'systematic review')
    AND coalesce(cdoi, '') IN ('', doi)),
w AS (
  SELECT w.id, lower(substr(w.doi, 17)) d, w.title, w.publication_year yr, w.referenced_works_count nref,
         w.primary_location.source.display_name sname, w.type_decision.type td, coalesce(w.type_decision.confidence, 0) conf,
         w.primary_location.provenance prov, w.primary_location.native_id nid, w.abstract abs
  FROM __WORKS__ w
  WHERE w.type = 'article' AND w.doi IS NOT NULL AND w.created_date <= date_sub(current_date(), 7)
    AND w.primary_location.provenance = 'crossref' AND lower(w.primary_location.native_id) = lower(substr(w.doi, 17))),
g AS (
  SELECT w.*, lab.fam, lab.labs, lab.conflict, lower(coalesce(w.title, '')) tl, lower(coalesce(w.abs, '')) al
  FROM w JOIN lab ON lab.doi = w.d
  LEFT ANTI JOIN __RDT__ r ON r.provenance = w.prov AND r.native_id = w.nid),
h AS (
  SELECT g.*,
    ((tl RLIKE '\\b(review|reviews|meta-?analys[ie]s|overview|state[- ]of[- ]the[- ]art|scoping|umbrella|übersicht|revisión|revisão|revue|rassegna|обзор|literature)\\b'
       OR tl RLIKE '\\brecent (progress|advances|developments)\\b|\\bprogress in\\b|\\badvances in\\b|^a survey\\b|\\bsurvey (of|on)\\b|\\bupdate on\\b')
      AND NOT tl RLIKE '\\b(chart|medical record|retrospective|institutional|clinical record) review\\b|\\b(cross-sectional|national|online|questionnaire|household|health|field|population) survey\\b'
     OR al RLIKE '\\b(this|the present|our|in this|a) (systematic |narrative |comprehensive |critical |scoping |mini[- ]?|brief |short |literature |integrative |state-of-the-art )?review\\b|\\bwe review\\b|\\bthis review\\b|\\bmeta-?analys[ie]s\\b|\\bsystematic(ally)? (search|review)|\\bliterature (search|review)\\b|\\bscoping review\\b|\\boverview of\\b|\\bthis (paper|article) (reviews|summari[sz]es|surveys)\\b') rev_word,
    (al RLIKE '\\b(methods?|methodology|materials? and methods|patients? and methods|study design|results|métodos|méthodes|methoden|material und methoden|methodik|ergebnisse|resultados|résultats)\\s*[:.;]'
     OR al RLIKE '^\\s*(background|objective|objectives|purpose|aims?|introduction)\\s*[:.;]?\\s') structured,
    (tl RLIKE 'case report|a case of|case series|randomi[sz]ed|\\btrial\\b|cohort|retrospective|prospective|cross-sectional|an? (experimental|empirical) (study|analysis)'
     OR al RLIKE 'we (retrospectively|prospectively) |we (enrolled|recruited|conducted a|performed a|measured|collected|surveyed|interviewed)|were (enrolled|recruited|randomi[sz]ed|interviewed|surveyed)') research,
    (tl RLIKE 'guideline|recommendation|consensus|position (statement|paper)|empfehlung|leitlinie|reporting system|standard operating|expert opinion|statement of the') guideline,
    (tl RLIKE '\\bcases?\\b|\\bfall(bericht)?\\b|\\bcaso\\b|relato de|patient with|in a (child|man|woman|boy|girl|patient)') casey,
    (tl RLIKE '\\bprotocol\\b' OR al RLIKE '\\b(this|the) protocol\\b|\\bprotocol for a (systematic|scoping)') protocol,
    (tl RLIKE 'bibliometric|scientometric|citespace|vosviewer|knowledge (map|mapping)|research trends? analysis' OR al RLIKE 'bibliometric|scientometric|citespace|vosviewer') biblio,
    (tl RLIKE 'review essay|book review|\\bbooks\\b') essay
  FROM g)
SELECT id, fam, d, prov, nid, title, sname, yr, nref, abs, labs,
       sha2(concat_ws(chr(1), substr(coalesce(nullif(title, ''), '(no title)'), 1, __TITLE_CHARS__), substr(coalesce(sname, ''), 1, __JOURNAL_CHARS__),
                      coalesce(CAST(yr AS STRING), ''), coalesce(abs, '')), 256) input_sha
FROM h
WHERE td = 'review' AND conf >= 0.95 AND nref >= 20 AND length(coalesce(abs, '')) >= 100 AND NOT conflict
  AND NOT guideline AND NOT casey AND NOT protocol AND NOT biblio AND NOT essay
  AND NOT ((structured OR research) AND NOT rev_word)
  AND regexp_like(trim(abs), '^[^a-z]')
  AND substr(trim(abs), -1) IN ('.', '!', '?', ')', ']', '"', '”', '’', '»')
"""


def render(sql):
    for k, v in {"__SCRATCH__": SCRATCH, "__NEW__": NEW, "__FORECAST__": FORECAST, "__WORKS__": "openalex.works.openalex_works",
                 "__META__": "openalex.landing_page.meta_tags_for_work_type",
                 "__RDT__": RDT, "__MEMO__": MEMO, "__PLATFORM__": PLATFORM, "__OXJOB__": str(OXJOB), "__RUN_TS__": RUN_TS,
                 "__TAU__": str(TAU), "__ABS_CHARS__": str(ABS_CHARS), "__TITLE_CHARS__": str(TITLE_CHARS),
                 "__JOURNAL_CHARS__": str(JOURNAL_CHARS)}.items():
        sql = sql.replace(k, v)
    return sql


spark.sql(render(BUILD_SQL))
n_scratch, n_ids = spark.sql(f"SELECT count(*) n, count(DISTINCT id) i FROM {SCRATCH}").first()
assert n_scratch == n_ids, f"{n_scratch - n_ids} repeated work ids in the candidates: a page or work joined twice"
display(spark.sql(f"SELECT fam, count(*) AS works FROM {SCRATCH} GROUP BY ALL ORDER BY works DESC"))

# COMMAND ----------

# MAGIC %md ## 2. Ask Jev what it was never asked about this input (review-v1, then review-v1-full for long kept ones)

# COMMAND ----------

# The question is #2728's review-v1 word for word (work/jev/review_jev.py): changing it changes what the bars measured.
INSTR = ("A journal published the item below. Judge it only from its title and abstract: does it report new findings "
         "of its own, or does it only summarize and evaluate research others have published? Which best describes it?")
CRIT = {
    "review": "A review: it summarizes and evaluates published research on a topic and reports no new findings of its "
              "own (a literature, narrative, systematic, scoping or umbrella review, a meta-analysis, a mini review, an "
              "overview of recent advances or of a field, a clinical review of the evidence on a condition or treatment)",
    "original_or_mixed": "It reports new findings of its own, even if it also reviews the literature: an experiment, a "
                         "clinical, field or lab study, a survey questionnaire, new simulations or data analysis, a new "
                         "model, method, framework, algorithm, design, device or dataset",
    "case_report": "A case report or case series, even one 'with a review of the literature'",
    "protocol": "A protocol for a study or a review that has not been done yet",
    "bibliometric": "A bibliometric or scientometric analysis: publication and citation counts, co-authorship or keyword "
                    "maps, research-trend mapping of a literature",
    "guideline": "A guideline, consensus statement, position statement or set of recommendations",
    "other": "Something else: an opinion piece, editorial, commentary, an essay on named books, a news item",
    "unknown": "The title and abstract cannot decide",
}
QS = {"q": {"type": "choice", "instructions": INSTR, "criteria": CRIT}}


def state(r, full):
    return {"item": {"title": (r["title"] or "(no title)")[:TITLE_CHARS], "journal": (r["sname"] or "")[:JOURNAL_CHARS],
                     "year": r["yr"], "abstract": (r["abs"] or "")[:None if full else ABS_CHARS]}}


def decode(res):
    """(ok, choice, p_review, probs, error): ok only for a whole, finite Choice answer over the question's options."""
    if not res.get("ok"):
        return False, None, None, None, f"{res.get('status')}: {str(res.get('error'))[:200]}"
    ans = (res.get("answers") or {}).get("q") or {}
    raw = ans.get("probabilities") or ans.get("distribution")
    if not isinstance(raw, dict) or "review" not in raw:
        return False, None, None, None, "malformed answer: no probabilities for 'review'"
    probs = {str(k): float(v) for k, v in raw.items()}
    if not all(math.isfinite(v) and 0.0 <= v <= 1.0 for v in probs.values()) or not set(probs) <= set(CRIT):
        return False, None, None, None, "malformed answer: probabilities out of range or unknown options"
    return True, ans.get("choice"), probs["review"], probs, None


def ask(rows, label_version, full, client):
    """One Jev Choice per work (never batched: #1298 measured 7% flips). Every call ends in a memo row: a failed or
    malformed answer is ok=False (asked again next run, at most MAX_FAILS times, never read as an answer)."""
    def one(r):
        res = {}
        try:
            res = client.decide(state(r, full), QS)
            ok, choice, p, probs, err = decode(res)
        except Exception as e:  # noqa: BLE001  never lose a batch to one bad call or answer
            ok, choice, p, probs, err = False, None, None, None, f"exception: {repr(e)[:200]}"
        return (int(r["id"]), label_version, r["input_sha"], ok, choice, p, probs, res.get("model"),
                int(res.get("input_tokens") or 0), err, OXJOB)
    with ThreadPoolExecutor(JEV_THREADS) as ex:
        return list(ex.map(one, rows))


def record(memo_rows):
    schema = ("work_id BIGINT, label_version STRING, input_sha STRING, ok BOOLEAN, choice STRING, p_review DOUBLE, "
              "probs MAP<STRING, DOUBLE>, jev_model STRING, input_tokens INT, error STRING, oxjob INT")
    df = spark.createDataFrame(memo_rows, schema).selectExpr("*", f"timestamp'{RUN_TS}' AS asked_at")
    df.select("work_id", "label_version", "input_sha", "ok", "choice", "p_review", "probs", "jev_model", "input_tokens",
              "error", "asked_at", "oxjob").write.mode("append").saveAsTable(MEMO)


def unasked(label_version, extra_where):
    return spark.sql(f"""
      SELECT s.id, s.title, s.sname, s.yr, s.abs, s.input_sha FROM {SCRATCH} s
      LEFT ANTI JOIN (SELECT work_id, input_sha FROM {MEMO} WHERE label_version = '{label_version}'
                      GROUP BY ALL HAVING count_if(ok) > 0 OR count_if(NOT ok) >= {MAX_FAILS}) m
        ON m.work_id = s.id AND m.input_sha = s.input_sha
      WHERE {extra_where}
      ORDER BY xxhash64(s.id, {OXJOB})""")


client = sd.JevClient(dbutils.secrets.get(scope="typesafe", key="api_key"), concurrency=JEV_THREADS, rps=100,
                      broker_token=sd.broker_token(dbutils), job="publisher_review_labels")
# each question has its own budget, so a backlog of short asks never starves the whole-abstract re-asks
for lv, full, where in (("review-v1", False, "TRUE"),
                        ("review-v1-full", True,
                         f"""length(s.abs) > {ABS_CHARS} AND EXISTS (SELECT 1 FROM {MEMO} v WHERE v.work_id = s.id
                             AND v.input_sha = s.input_sha AND v.label_version = 'review-v1' AND v.ok AND v.p_review >= {TAU})""")):
    todo = [r.asDict() for r in unasked(lv, where).limit(MAX_JEV_CALLS).collect()]
    for i in range(0, len(todo), 2000):
        rows = ask(todo[i:i + 2000], lv, full, client)
        record(rows)
        failed = sum(not r[3] for r in rows)
        print(f"{lv}: {i + len(rows):,} of {len(todo):,} asked, {failed} failed in this batch, ${client.usd:.2f}", flush=True)
        if client.out_of_credit:
            raise RuntimeError(f"Jev out of credit: {client.out_of_credit}. Answers so far are recorded; top up at console.typesafe.ai.")
        if failed > max(2, 0.10 * len(rows)):
            raise RuntimeError(f"{failed} of {len(rows)} Jev calls failed ({next(r[9] for r in rows if not r[3])}); "
                               "answers so far are recorded, no rows written. Check Jev before the next run.")

# COMMAND ----------

# MAGIC %md ## 3. Rows for keys that have none yet (one per DOI record; every article-typed work it leads must be kept)

# COMMAND ----------

NEW_SQL = r"""
CREATE OR REPLACE TABLE __NEW__ AS
WITH m AS (
  SELECT work_id, input_sha, label_version, max_by(p_review, asked_at) p FROM __MEMO__ WHERE ok GROUP BY ALL),
kept AS (
  SELECT s.* FROM __SCRATCH__ s
  JOIN m v ON v.work_id = s.id AND v.input_sha = s.input_sha AND v.label_version = 'review-v1' AND v.p >= __TAU__
  LEFT JOIN m f ON f.work_id = s.id AND f.input_sha = s.input_sha AND f.label_version = 'review-v1-full'
  WHERE length(s.abs) <= __ABS_CHARS__ OR f.p >= __TAU__),
rec AS (
  SELECT prov, nid, min(d) record_key,
         substr(concat('label (gated: #1976 model review >= 0.95, >= 20 refs, abstract checks; Jev review-v1 >= 0.98): ', min(labs)), 1, 300) declared_code
  FROM kept GROUP BY prov, nid),
led AS (
  SELECT rec.prov, rec.nid,
         count_if(w.type = 'article' AND k.id IS NULL) unmatched_articles,
         count_if(w.type = 'article' AND k.id IS NOT NULL) matched_articles,
         count_if(w.created_date > date_sub(current_date(), 7)) young,
         count_if(c.work_id IS NOT NULL) curated
  FROM rec
  JOIN __WORKS__ w ON w.primary_location.provenance = rec.prov AND w.primary_location.native_id = rec.nid
  LEFT JOIN kept k ON k.id = w.id
  LEFT JOIN (SELECT DISTINCT work_id FROM openalex.works.work_curated_fields WHERE type IS NOT NULL) c ON c.work_id = w.id
  GROUP BY ALL)
SELECT k.prov AS provenance, k.nid AS native_id, 'review' AS type, '__PLATFORM__' AS platform, k.record_key, k.declared_code,
       __OXJOB__ AS oxjob, timestamp'__RUN_TS__' AS harvested_at
FROM rec k JOIN led USING (prov, nid)
LEFT ANTI JOIN __RDT__ l ON l.provenance = k.prov AND l.native_id = k.nid
WHERE led.unmatched_articles = 0 AND led.matched_articles > 0 AND led.young = 0 AND led.curated = 0
"""

# the works the rows will type tonight (CreateWorksBase's generic rdt WHEN skips journal-copy primary picks)
FORECAST_SQL = r"""
CREATE OR REPLACE TABLE __FORECAST__ AS
SELECT w.id, (s.id IS NOT NULL) kept
FROM __WORKS__ w
JOIN __NEW__ n ON n.provenance = w.primary_location.provenance AND n.native_id = w.primary_location.native_id
LEFT JOIN __SCRATCH__ s ON s.id = w.id
LEFT ANTI JOIN openalex.works.journal_copy_primary_picks jcp ON jcp.work_id = w.id
WHERE w.type = 'article'
"""

spark.sql(render(NEW_SQL))
spark.sql(render(FORECAST_SQL))
new_rows, new_keys = spark.sql(f"SELECT count(*) n, count(DISTINCT provenance, native_id) k FROM {NEW}").first()
works, outside = spark.sql(f"SELECT count(*) n, count_if(NOT kept) o FROM {FORECAST}").first()
print(f"{RDT}: {new_rows:,} new {PLATFORM} review rows typing {works:,} works; Jev ${client.usd:.2f}")
display(spark.sql(f"""
  SELECT n.declared_code, s.id, s.fam, s.title, s.sname, s.nref
  FROM {NEW} n JOIN {SCRATCH} s ON s.prov = n.provenance AND s.nid = n.native_id
  ORDER BY xxhash64(n.native_id, {OXJOB}) LIMIT 30"""))

assert new_rows == new_keys, f"{new_rows - new_keys} repeated keys in this run's rows"
assert outside == 0, f"{outside} works the rows would type are not kept works: the record rule is broken"
assert new_rows <= MAX_NEW_ROWS, f"{new_rows:,} new rows > {MAX_NEW_ROWS:,}: read a sample before raising the cap"
assert works <= MAX_NEW_WORKS, f"{works:,} works > {MAX_NEW_WORKS:,}: read a sample before raising the cap"
overlap = spark.sql(f"""SELECT count(*) n FROM {NEW} n JOIN {RDT} l
                        ON l.provenance = n.provenance AND l.native_id = n.native_id""").first()["n"]
assert overlap == 0, f"{overlap} keys already have a row"

# COMMAND ----------

# MAGIC %md ## 4. Append (never while the End 2 End runs or after 02:30 UTC), then check no key repeats

# COMMAND ----------

if DRY_RUN or not new_rows:
    drop_scratch()
    dbutils.notebook.exit(f"{'dry run' if DRY_RUN else 'nothing to add'}: {new_rows:,} new rows, {works:,} works")

write(f"""
INSERT INTO {RDT} (provenance, native_id, type, platform, record_key, declared_code, oxjob, harvested_at)
SELECT n.provenance, n.native_id, n.type, n.platform, n.record_key, n.declared_code, n.oxjob, n.harvested_at
FROM {NEW} n
LEFT ANTI JOIN {RDT} l ON l.provenance = n.provenance AND l.native_id = n.native_id
""")
# a concurrent writer could have added the same key between the anti-join and the commit: this run's copy goes
repeated = spark.sql(f"""
  SELECT count(*) n FROM (
    SELECT r.provenance, r.native_id FROM {RDT} r JOIN {NEW} n ON n.provenance = r.provenance AND n.native_id = r.native_id
    GROUP BY ALL HAVING count(*) > 1)""").first()["n"]
if repeated:
    spark.sql(f"""
      DELETE FROM {RDT} WHERE oxjob = {OXJOB} AND platform = '{PLATFORM}' AND harvested_at = timestamp'{RUN_TS}'
        AND (provenance, native_id) IN (
          SELECT provenance, native_id FROM {RDT} GROUP BY ALL HAVING count(*) > 1)""")
added = spark.sql(f"""SELECT count(*) AS n FROM {RDT}
  WHERE oxjob = {OXJOB} AND platform = '{PLATFORM}' AND harvested_at = timestamp'{RUN_TS}'""").first()["n"]
drop_scratch()
print(f"added {added:,} rows (harvested_at {RUN_TS} UTC); revert: DELETE FROM {RDT} WHERE oxjob = {OXJOB} "
      f"AND platform = '{PLATFORM}' AND harvested_at = timestamp'{RUN_TS}+00:00'")
if repeated:
    raise RuntimeError(f"{repeated} keys repeated by a concurrent writer; this run's copies deleted, {added:,} rows stay")
dbutils.notebook.exit(f"added {added:,} rows ({works:,} works) at {RUN_TS} UTC")
