"""Step 5p's answers (oxjob #2952): file the held numbers the model gives to their funder, log every answer, keep the rest held.

The tagger's step 5p holds the new (paper, funder, number) pairs its clause rule cannot place (award_pairing_held) and stages
one question per text in model_asks (step '5p', Haiku 5.5); Answer Model Asks answers them per token into model_replies. This
step, after it (run_if ALL_DONE), reads the answers:
- a line "n: O<k>[, O<j>]" names the issuer of number n among the organisations the text names; the pair is filed when one of
  them is its funder or the funder's parent or child (step 5a's rule), and not filed when they are others;
- "other", "none" (not a grant number) and "unclear" file nothing; an error, "not asked", or a line that names no listed
  organisation is no answer. Only lines of exactly that form count (a model may explain first, in any words);
- routing (blind-1215's arm 4): a J or R-named pair takes Haiku's answer. An R-orphan pair Haiku leaves unfiled is decided by
  Sonnet 5.5, asked the same question (`second`, called here so only those texts are asked);
- the filed pairs go through step 5b's own statement (STEP_5B, that cell token for token: a test pins it), so its cut-short
  rule and its anti-join on pairs already filed hold for them. The rule sees what it would have seen in the tagger: every longer
  number offered to that funder in that text (`longer`, kept with the held pair) and the links filed before the questions were staged.
  Steps 5c and 5d's logs get the pairs only a landing page or a PDF's sentences gave;
- every answer is logged (award_pairing_answers) and its pairs leave the held table;
- the rest stay held and are asked again every night until they are answered. A night when most questions got no usable answer
  (an outage, an expired token, a reply format this file cannot read) fails this task, after filing what was answered, so
  someone looks.
Every statement can run twice for the same questions (a retry) without filing or logging anything twice. A night that stopped
halfway is finished first: a decision logged for a pair that is still held is carried out, not asked again.
All tables are in one schema (`schema`, default openalex.pdf), so a dev run points every table at copies.
Undo: the pairs it filed are award_pairing_answers rows with verdict 'yes', matched in grobid_award_matches by (paper, funder,
number) and a batch_time at or after answered_at.
"""
import re

# "3: O2", "3: O1, O4", "**3**: other", "- 3. unclear"; "O1, other" reads as O1 (8 of 5,858 real lines, 15 Dec check)
LINE = re.compile(r"^[\s*_#>`-]*(\d+)[\s*_]*[:.)\-][\s*_]*"
                  r"(O\s*\d+(?:\s*(?:,|and|&)\s*O\s*\d+)*(?:\s*(?:,|and|&)\s*other)?|other|none|unclear)[\s*_.`]*$", re.I)
ORG = re.compile(r"\bO\s*(\d+)\b", re.I)
FIRST, SECOND = "databricks-claude-haiku-5-5", "databricks-claude-sonnet-5-5"
R_ORPHAN = ("orphan_unbacked",)  # blind-1215's R-orphan class: the pairs Sonnet decides when Haiku leaves them unfiled (arm 4)
# a reply that was produced (or refused for its own content) is Haiku's turn taken, so Sonnet is asked; a stop, an outage or a
# refused token is not
ASKED_ERRORS = re.compile(r"^(cut at max_tokens|finish_reason|empty reply|HTTP (400|413|422)\b)")
ALARM_MIN_QUESTIONS, ALARM_SHARE = 20, 0.5
SCHEMA = "openalex.pdf"
ANSWER_SCHEMA = ("work_id BIGINT, funder_id BIGINT, funder_award_id STRING, all_sections STRING, pick STRING, verdict STRING, "
                 "answer STRING, endpoint STRING, first_pick STRING, staged_at TIMESTAMP")


def tables(schema=SCHEMA):
    names = ("award_pairing_answers", "award_pairing_held", "award_pairing_asks_run", "model_asks", "model_replies",
             "grobid_award_matches", "landing_page_funder_rows", "pdf_sentence_funder_rows")
    return {n: f"{schema}.{n}" for n in names}


# Step 5b of TagPdfAwardsIncremental, token for token (tests/test_pair_award_numbers.py pins it); run over the pairs the
# answers file, in place of the staging table.
STEP_5B = r"""INSERT INTO openalex.pdf.grobid_award_matches
WITH nested_awards AS (
  -- Longest number wins. \b breaks at ".", "-" and "/", so a cut-short number ("016.Veni", "DE-AC02") matches inside
  -- every full number ("016.Veni.173.076", "DE-AC02-05CH11231"). Drop a matched number when EVERY place it occurs in the
  -- text is the start of a longer matched number of the same funder; the paper keeps that longer number. Never dropped:
  -- a number from a funder's own feed, and a number whose longer form only adds a label, a word or a code ("/AEI/...",
  -- "-EUROfusion", "-Im2Pact", "-5GSMART", "/H0903") or a funder DOI: the short one is then the real number. One
  -- occurrence that is not explained keeps the number.
  SELECT s.work_id, s.funder_id, s.funder_award_id, s.all_sections, s.award_match_pattern
  FROM openalex.pdf.award_matches_staging s
  JOIN openalex.pdf.award_pairing_run l
    ON l.work_id = s.work_id AND l.funder_id = s.funder_id AND l.all_sections = s.all_sections
    AND startswith(l.funder_award_id, s.funder_award_id)
    AND substr(l.funder_award_id, LENGTH(s.funder_award_id) + 1) RLIKE '^(?!/[A-Za-z ]+(/|$))(?!/[A-Za-z]{2,}-)(?!.*10\\.13039)(?!.*/[A-Z][0-9]{4}$)(?!.*[a-z].*[a-z])(?!.*[A-Z]{4}$)[.\\-/]?(?=[0-9A-Za-z]).*[0-9]'
  GROUP BY s.work_id, s.funder_id, s.funder_award_id, s.all_sections, s.award_match_pattern
  HAVING NOT bool_or(s.from_funder_feed)
    AND NOT s.all_sections RLIKE CONCAT(s.award_match_pattern, '(?!(?:',
      array_join(collect_set(regexp_replace(substr(l.funder_award_id, LENGTH(s.funder_award_id) + 1), '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1')), '|'),
      ')\\b)')
),
standalone_awards AS (
  -- A number that papers cite on its own at least as often as inside a longer number is a real number, and the longer
  -- form is that number plus a code ("81171037/H0903", "639088/ERC-2014-STG"). Counted per paper over the match table:
  -- the number's own rows and every number that starts with it, so dropping a nested row never changes the count.
  SELECT funder_id, funder_award_id
  FROM (
    SELECT /*+ BROADCAST(n) */ n.funder_id, n.funder_award_id, g.paper_id,
      bool_or(g.funder_award_id = n.funder_award_id
        AND g.funding_sections RLIKE CONCAT(n.award_match_pattern, '(?![.\\-/]?[0-9A-Za-z])')) AS alone
    FROM (SELECT DISTINCT funder_id, funder_award_id, award_match_pattern FROM nested_awards) n
    JOIN openalex.pdf.grobid_award_matches g
      ON g.funder_id = n.funder_id AND startswith(g.funder_award_id, n.funder_award_id)
    GROUP BY n.funder_id, n.funder_award_id, g.paper_id
  )
  GROUP BY funder_id, funder_award_id
  HAVING count_if(alone) >= count_if(NOT alone)
),
cut_short_awards AS (
  SELECT n.work_id, n.funder_id, n.funder_award_id, n.all_sections
  FROM nested_awards n
  LEFT ANTI JOIN standalone_awards k
    ON n.funder_id = k.funder_id AND n.funder_award_id = k.funder_award_id
)
SELECT
  m.work_id AS paper_id,
  m.funder_id,
  m.funder_award_id,
  m.all_sections AS funding_sections,
  now() AS batch_time
FROM openalex.pdf.award_matches_staging m
LEFT ANTI JOIN cut_short_awards x
  ON m.work_id = x.work_id AND m.funder_id = x.funder_id
  AND m.funder_award_id = x.funder_award_id AND m.all_sections = x.all_sections
LEFT ANTI JOIN openalex.pdf.grobid_award_matches g
  ON m.work_id = g.paper_id
  AND m.funder_id = g.funder_id
  AND m.funder_award_id = g.funder_award_id"""


def parse_answer(result, n_numbers):
    """{n: ('orgs', [k, ...]) | ('other', []) | ('none', []) | ('unclear', [])} for the answer lines 1..n_numbers. Only a line
    that is an answer and nothing else counts. Answer lines next to each other (blank lines allowed) form a block. The last
    block that answers every number is the answer: a note after it ("- 1: O2") does not change it. With no complete block,
    the last line for each number wins."""
    blocks, cur = [], {}
    for line in (result or "").splitlines():
        if not line.strip():
            continue
        m = LINE.match(line.strip())
        if not m:
            if cur:
                blocks.append(cur)
            cur = {}
            continue
        n, v = int(m.group(1)), m.group(2)
        if n < 1 or n > n_numbers:
            continue
        if n in cur:   # a number again: a new block, so a lone repeat ("- 1: O2") cannot change a full one
            blocks.append(cur)
            cur = {}
        ks = [int(k) for k in ORG.findall(v)]
        cur[n] = ("orgs", ks) if ks else (v.strip().lower(), [])
    if cur:
        blocks.append(cur)
    complete = [b for b in blocks if len(b) == n_numbers]
    if complete:
        return complete[-1]
    out = {}
    for b in blocks:
        out.update(b)
    return out


def verdict(pick, org_ids, funder_id, lineage):
    """'yes' when the pick names this funder or its parent or child, 'no' when it names only others, or says 'other', 'none'
    or 'unclear'; None (no answer) when there is no pick or it names no listed organisation."""
    if not pick:
        return None
    kind, ks = pick
    if kind != "orgs":
        return "no"
    ids = {org_ids[k - 1] for k in ks if 1 <= k <= len(org_ids)}
    if not ids:
        return None
    related = lambda i: i == funder_id or (i, funder_id) in lineage or (funder_id, i) in lineage
    return "yes" if any(related(i) for i in ids) else "no"


def pick_text(pick):
    if not pick:
        return None
    kind, ks = pick
    return ",".join(f"O{k}" for k in ks) if kind == "orgs" else kind


def was_asked(result, error):
    return error is None and result is not None or bool(error and ASKED_ERRORS.match(error))


def decide(pairs, first, second, lineage, prior=None):
    """Arm 4 over one night's pairs. pairs: dicts of key, n, n_numbers, org_ids, funder_id, why, pair (its 4 keys); first:
    {key: (result, error, endpoint)} from Haiku; second: the same from Sonnet, for the texts it was asked; prior: {pair:
    (pick, verdict, answer, endpoint, first_pick)} already logged since the pair was held (a run that stopped before filing
    it). Returns per pair (pick, verdict, answer, endpoint, first_pick). An R-orphan pair Haiku leaves unfiled has no verdict
    until Sonnet answers: a Sonnet cap or outage leaves it for the next night."""
    prior = prior or {}
    out = []
    for p in pairs:
        if p.get("pair") in prior:
            out.append(tuple(prior[p["pair"]]))
            continue
        res, err, ep = first.get(p["key"], (None, "no reply", None))
        pick = None if err else parse_answer(res, p["n_numbers"]).get(p["n"])
        v = verdict(pick, p["org_ids"], p["funder_id"], lineage)
        row = (pick_text(pick), v, res, ep, None)
        if p["why"] in R_ORPHAN and v != "yes" and was_asked(res, err):
            res2, err2, ep2 = second.get(p["key"], (None, "not asked: Sonnet was not asked", None))
            pick2 = None if err2 else parse_answer(res2, p["n_numbers"]).get(p["n"])
            row = (pick_text(pick2), verdict(pick2, p["org_ids"], p["funder_id"], lineage), res2, ep2, pick_text(pick))
        out.append(row)
    return out


def needs_second(pairs, first, lineage, prior=None):
    """The texts Sonnet is asked (arm 4): Haiku was asked, and left one of the text's R-orphan pairs unfiled (not already
    decided on an earlier try of the same questions)."""
    keys = set()
    prior = prior or {}
    for p, (_, v, *_) in zip(pairs, decide(pairs, first, {}, lineage, prior)):
        if p.get("pair") not in prior and p["why"] in R_ORPHAN and v != "yes" and p["key"] in first \
                and was_asked(*first[p["key"]][:2]):
            keys.add(p["key"])
    return keys


def run(spark, schema=SCHEMA, second=None, not_before_ms=None):
    """Read tonight's answers, ask Sonnet about the R-orphan pairs Haiku left unfiled (second: rows of {key, endpoint, prompt,
    max_tokens} -> {key: (result, error, endpoint)}), log, file the 'yes' pairs through step 5b, release the answered pairs.
    not_before_ms (the job's start): questions staged before it are an earlier run's, and are left alone (the tagger failed
    before staging tonight's). A night when most questions (or most of Sonnet's) got no usable answer fails the task, after
    filing what was answered."""
    T = tables(schema)
    spark.sql(_answers_table(T))
    since = f"AND a.staged_at >= timestamp_millis({int(not_before_ms)})" if not_before_ms else ""
    rows = spark.sql(f"""
      SELECT a.key, a.n, a.work_id, a.funder_id, a.funder_award_id, a.all_sections, size(a.numbers) AS n_numbers, a.why,
        transform(a.orgs, o -> o.funder_id) AS org_ids, a.staged_at, r.out.result AS result, r.out.errorMessage AS error,
        r.endpoint, h.work_id IS NOT NULL AS held
      FROM {T['award_pairing_asks_run']} a
      LEFT JOIN {T['award_pairing_held']} h ON h.work_id = a.work_id AND h.funder_id = a.funder_id
        AND h.funder_award_id = a.funder_award_id AND h.all_sections = a.all_sections
      LEFT JOIN {T['model_replies']} r ON r.step = '5p' AND r.key = a.key AND r.asked_at >= a.staged_at
      WHERE true {since}""").collect()
    if not rows:
        return {"questions": 0}
    ids = sorted({i for r in rows for i in (r.org_ids or []) if i is not None})
    lineage = set()
    if ids:
        inl = ",".join(str(i) for i in ids)
        lineage = {(x.funder_id, x.ancestor_id) for x in spark.sql(
            f"SELECT funder_id, ancestor_id FROM openalex.funders.funder_resolver_lineage "
            f"WHERE funder_id IN ({inl}) AND ancestor_id IN ({inl})").collect()}
    # decisions logged for pairs that are still held: a run stopped between logging them and filing them. The first one stands.
    prior, logged_at = {}, {}
    for x in spark.sql(f"""SELECT x.* FROM {T['award_pairing_answers']} x
            JOIN {T['award_pairing_held']} h ON h.work_id = x.work_id AND h.funder_id = x.funder_id
              AND h.funder_award_id = x.funder_award_id AND h.all_sections = x.all_sections AND x.answered_at >= h.first_held
            WHERE x.verdict IN ('yes', 'no') ORDER BY x.answered_at DESC""").collect():
        k = (x.work_id, x.funder_id, x.funder_award_id, x.all_sections)
        prior[k], logged_at[k] = (x.pick, x.verdict, x.answer, x.endpoint, x.first_pick), x.staged_at
    all_rows, rows = rows, [r for r in rows if r.held]   # a rerun decides only what is still held
    pairs = [dict(key=r.key, n=r.n, n_numbers=r.n_numbers, org_ids=list(r.org_ids or []), funder_id=r.funder_id, why=r.why,
                  pair=(r.work_id, r.funder_id, r.funder_award_id, r.all_sections)) for r in rows]
    first = {r.key: (r.result, r.error, r.endpoint) for r in all_rows if r.result is not None or r.error is not None}
    ask2 = needs_second(pairs, first, lineage, prior)
    got2 = {}
    if ask2 and second is not None:
        keys = ",".join("'" + k.replace("'", "") + "'" for k in sorted(ask2))
        asks = [dict(x.asDict(), endpoint=SECOND) for x in spark.sql(
            f"SELECT key, prompt, max_tokens FROM {T['model_asks']} WHERE step = '5p' AND key IN ({keys})").collect()]
        got2 = second(asks)
    # a question is replied to when its reply answers at least one of its numbers: a reply format this file cannot read is an
    # outage, not an answer
    size = {r.key: (r.n_numbers, len(r.org_ids or [])) for r in all_rows}

    def usable(got):
        return {k for k, (res, err, _) in got.items() if k in size and err is None and any(
            kind != "orgs" or any(1 <= o <= size[k][1] for o in ks) for kind, ks in parse_answer(res, size[k][0]).values())}
    decided = decide(pairs, first, got2, lineage, prior)
    # a Sonnet reply counts when it decides a pair it was asked about, not a line Haiku had settled
    replied2 = {p["key"] for p, d in zip(pairs, decided) if d[1] and p["pair"] not in prior and p["why"] in R_ORPHAN
                and p["key"] in got2 and tuple(d[2:4]) == (got2[p["key"]][0], got2[p["key"]][2])}
    questions, replied = set(size), usable(first)
    outage = (len(questions) >= ALARM_MIN_QUESTIONS and len(replied) < ALARM_SHARE * len(questions)) or \
        (len(ask2) >= ALARM_MIN_QUESTIONS and len(replied2) < ALARM_SHARE * len(ask2))
    answers = [p["pair"] + tuple(d) + (logged_at.get(p["pair"], r.staged_at),) for r, p, d in zip(rows, pairs, decided)]
    spark.createDataFrame(answers, ANSWER_SCHEMA).createOrReplaceTempView("pairing_answers")
    for q in statements(schema):
        spark.sql(q)
    counts = {"questions": len(questions), "replied": len(replied), "sonnet_wanted": len(ask2), "sonnet_replied": len(replied2),
              "reused": sum(1 for p in pairs if p["pair"] in prior),
              **{v or "no answer": sum(1 for a in answers if a[5] == v) for v in ("yes", "no", None)}}
    if outage:
        raise RuntimeError(f"oxjob #2952 step 5p: most questions got no usable answer (Haiku {len(replied):,} of {len(questions):,}, "
                           f"Sonnet {len(replied2):,} of {len(ask2):,}); their pairs stay held and are asked again the next night. {counts}")
    return counts


def _answers_table(T):
    return f"""CREATE TABLE IF NOT EXISTS {T['award_pairing_answers']} (work_id BIGINT, funder_id BIGINT, funder_award_id STRING,
          all_sections STRING, pick STRING, verdict STRING, answer STRING, endpoint STRING, first_pick STRING,
          staged_at TIMESTAMP, answered_at TIMESTAMP)"""


def statements(schema=SCHEMA):
    """The SQL run after the answers are in the temp view pairing_answers, in order. Each is safe to run twice."""
    T = tables(schema)
    keys = ("h.work_id = a.work_id AND h.funder_id = a.funder_id AND h.funder_award_id = a.funder_award_id "
            "AND h.all_sections = a.all_sections")
    history = "JOIN openalex.pdf.grobid_award_matches g\n      ON g.funder_id = n.funder_id"
    step5b = (STEP_5B.replace("openalex.pdf.award_pairing_run", "pairing_nest").replace(history, history.replace("openalex.pdf.grobid_award_matches", "pairing_history"))
              .replace("openalex.pdf.grobid_award_matches", T["grobid_award_matches"])
              .replace("openalex.pdf.award_matches_staging", "pairing_yes"))
    # the rows this step filed: at or after each pair's own logged answer, so a retry finds them too; a pair's sources over all
    # its texts, as steps 5c and 5d read staging
    filed = (f"""FROM {T['grobid_award_matches']} g
          JOIN (SELECT y.work_id, y.funder_id, y.funder_award_id, flatten(collect_list(y.sources)) AS sources,
                  collect_set(y.all_sections) AS texts, min(x.answered_at) AS answered_at
                FROM pairing_yes y JOIN {T['award_pairing_answers']} x ON x.work_id = y.work_id AND x.funder_id = y.funder_id
                  AND x.funder_award_id = y.funder_award_id AND x.all_sections = y.all_sections AND x.staged_at = y.staged_at
                  AND x.verdict = 'yes'
                GROUP BY y.work_id, y.funder_id, y.funder_award_id) y
            ON g.paper_id = y.work_id AND g.funder_id = y.funder_id AND g.funder_award_id = y.funder_award_id
          WHERE g.batch_time >= y.answered_at AND array_contains(y.texts, g.funding_sections)""")
    log = lambda table, only: f"""INSERT INTO {T[table]}
          SELECT DISTINCT 'award' AS kind, g.paper_id, CAST(g.funder_id AS STRING), g.funder_award_id, now() AS logged_at
          {filed} AND size(y.sources) > 0 AND forall(y.sources, s -> s IN ({only}))
          AND NOT EXISTS (SELECT 1 FROM {T[table]} d WHERE d.kind = 'award' AND d.work_id = g.paper_id
            AND d.funder_id = CAST(g.funder_id AS STRING) AND d.funder_award_id = g.funder_award_id)"""
    return [
        _answers_table(T),
        f"""MERGE INTO {T['award_pairing_answers']} x USING (SELECT * FROM pairing_answers WHERE verdict IS NOT NULL) a
          ON x.work_id = a.work_id AND x.funder_id = a.funder_id AND x.funder_award_id = a.funder_award_id
          AND x.all_sections = a.all_sections AND x.staged_at = a.staged_at
          WHEN NOT MATCHED THEN INSERT (work_id, funder_id, funder_award_id, all_sections, pick, verdict, answer, endpoint,
            first_pick, staged_at, answered_at)
          VALUES (a.work_id, a.funder_id, a.funder_award_id, a.all_sections, a.pick, a.verdict, a.answer, a.endpoint,
            a.first_pick, a.staged_at, current_timestamp())""",
        f"""CREATE OR REPLACE TEMP VIEW pairing_yes AS
          SELECT h.work_id, h.funder_id, h.funder_award_id, h.all_sections, h.award_match_pattern, h.from_funder_feed, h.sources,
            h.longer, a.staged_at
          FROM {T['award_pairing_held']} h JOIN pairing_answers a ON {keys} WHERE a.verdict = 'yes'""",
        # what step 5b's cut-short rule reads: the longer numbers offered to the same funder in the same text when the pair was
        # held, and the number's links filed before its question was staged (tonight's own would count as history, and differ in a
        # second try or after a crash)
        """CREATE OR REPLACE TEMP VIEW pairing_nest AS
          SELECT work_id, funder_id, explode(longer) AS funder_award_id, all_sections FROM pairing_yes""",
        f"""CREATE OR REPLACE TEMP VIEW pairing_history AS
          SELECT g.* FROM {T['grobid_award_matches']} g
          JOIN (SELECT funder_id, funder_award_id, min(staged_at) AS staged_at FROM pairing_yes GROUP BY funder_id, funder_award_id) y
            ON y.funder_id = g.funder_id AND startswith(g.funder_award_id, y.funder_award_id) AND g.batch_time < y.staged_at""",
        step5b,
        log("landing_page_funder_rows", "'landing_page'"),
        log("pdf_sentence_funder_rows", "'pdf_sentence', 'pdf_tag'"),
        f"""MERGE INTO {T['award_pairing_held']} h USING (SELECT * FROM pairing_answers WHERE verdict IS NOT NULL) a ON {keys}
          WHEN MATCHED THEN DELETE""",
    ]
