"""Links between clinical trials and works (oxjob #3259; the schema is oxjob #3244's SCHEMA.md § 5 and § 9).

Every builder returns Spark SQL over named relations, so the notebook, the scratch runs and the DuckDB tests run the
same text. One row per link in `trial_work_links`, keyed (registry, registration_number, work_id, link_type, held_by);
OpenAlex `R` ids are joined only where a served field needs them (the works field and the trial counts), so a re-mint
of trial ids rebuilds nothing upstream.

The link types (SCHEMA § 5.1, contract v3) are internal: a work's served field lists each trial once, with
`reports_results` true when any of its links is `results`. One work can hold several links to one trial:
- `citation` held by the work: the work names the trial's number (#3258's mentions; ClinicalTrials.gov `DERIVED`
  references, which it copies from PubMed's registry field), whatever else the work is; or its reference list cites
  a registry copy of the trial (below).
- `citation` held by the trial: the registry lists the work as a `BACKGROUND` reference (`referenced_works`).
  `RESULT` or `DERIVED` references that turn out not to be results give no trial-held link (case 6).
- `results` (held by the work): typed per pair by the rules below where they decide, else by the model verdicts (Jev,
  `TypeTrialWorkLinks`), which sit append-only in the verdicts table. `results` means data measured after the
  participants enrolled: a paper of baseline data only (who enrolled, screening or recruitment flow, a
  cross-sectional read of baseline measurements) is not results; it keeps its `citation` when it names the number.

A trial's protocol, analysis plan or design paper is a `citation` like any other work that names the trial (contract v3
has no `protocol` link type). The rules and the model still tell it apart, because it is not results; its pair is kept
in `trial_work_links` as link_type `protocol`, which is never served.

Registry copies (SCHEMA § 1, contract v2): works whose DOI is a registry record's copy (~65K: ISRCTN's own DOIs and
Case Medical Research's ClinicalTrials.gov copies) are trials, not works, and leave works (#3317 runs the removal).
There is no `registration` link type. A copy holds no link of any kind, and a work whose references cite a copy
(its DOI, or a reference that resolved to the copy and prints the copy's number) gets a work-held `citation` to the
copy's trial, kept after the copy leaves works, so no citation is lost.

A name match published before the trial's registration year is dropped (SCHEMA § 5.3). Each type ships only above
its measured bar (results 95%, citation 98%; #3259 EXPLORE.md); a type under its bar is off in `config.json` and its
rows are kept with served = false. How a link was found (`ways`, `decided_by`) is kept for measurement and never
served (the 10 Nov ruling).
"""

import datetime as dt

LINK_TYPES = ("results", "citation")  # the served types (contract v3); `protocol` rows are kept, never served
QUESTION_VERSION = "jev-q2"  # the model question whose verdicts count; a new question re-queues every model pair
# Rules whose `results` the model also reads: a pair counts only once the model has read it, and not when the model
# says the paper is one of CHECK_REJECTS (trial-typed papers are often baseline, screening or recruitment reports, or
# design papers: 93-97% results by the rule alone on held-out cards). `unrelated` and `cannot_tell` don't reject: there
# the model mostly lacks trial facts (a number from a registry not loaded), and the paper names this one trial.
CHECKED_RULES = ("R6_trial_report_type",)
CHECK_REJECTS = ("baseline_only", "protocol", "other_reference")
# A paper naming several trials often quotes another trial's results, and a registry-listed paper that never names the trial is
# often a sister study's: `results` there needs the model to find it more likely than everything else together,
# p(results) >= 0.5 (held out 95.6% and 96.2%; a higher cut drops links that are mostly real). Below it, decided_by ends ':low'
# and the link is kept unserved. A paper that prints the number only in its full text is as often another trial's: 0.8 there.
RESULTS_FLOOR = {"M2_names_several_trials": 0.5, "M3_listed_result": 0.5, "M6_printed_in_fulltext": 0.8}
# The rule whose card carries the paper's text around the number (EXCERPT_CHARS each side, up to EXCERPT_PLACES places) and
# how many trial numbers the paper prints: title and abstract alone can't say which of them is the paper's own trial.
FULLTEXT_RULE = "M6_printed_in_fulltext"
EXCERPT_CHARS, EXCERPT_PLACES = 1000, 3

# Registry reference types (as ways, 'ref_' + lower(type)) by what they say. `derived`: the registry copied the number
# from the paper's own record (PubMed's registry field), so the paper names it. `result` / `protocol`: the registry
# (or its submitter) filed the paper as the trial's output: a hint only (ClinicalTrials.gov RESULT lists were 62.6%
# precise, Huser and Cimino 2012), so the model decides. `background`: the registry cites the paper (trial-held
# citation). Anything else (preprints, abstracts) is a candidate pair the model types like a listed result.
REF_KINDS = {
    "derived": ("ref_derived",),
    "result": ("ref_result", "ref_resultsarticle", "ref_interimresults", "ref_preprint", "ref_abstract"),
    "protocol": ("ref_protocolarticle",),
    "background": ("ref_background", "ref_otherpublications"),
}

# #3258's full-text mentions: the model reads the text around the number (rule M6).
FULLTEXT_WAY = "mention_fulltext"
# The work's reference list cites a registry copy of the trial: a citation that types nothing (rule R7).
COPY_CITE_WAY = "cites_registry_copy"

# DOI prefixes of registry copies (SCHEMA § 1: ~65K works), by registry. The one list of copies for links and for
# #3317's removal: a new copy family is added here.
COPY_DOI_PREFIXES = {"nct": "10.31525/ct1-nct", "isrctn": "10.1186/isrctn"}
_COPY_DOI_RE = "^(" + "|".join(p.replace(".", "[.]") for p in COPY_DOI_PREFIXES.values()) + ")"
_NUMBER_RE = "(isrctn[0-9]+|nct[0-9]+)"

# MEDLINE publication types that mark a work as something other than a report of a study's own data.
NOT_PRIMARY_PUB_TYPES = (
    "Letter", "Comment", "Editorial", "News", "Newspaper Article", "Published Erratum", "Retraction of Publication",
    "Review", "Systematic Review", "Meta-Analysis", "Practice Guideline", "Guideline", "Biography", "Interview",
    "Patient Education Handout", "Consensus Development Conference")
# MEDLINE publication types that mark a report of a trial or study's own data.
TRIAL_REPORT_PUB_TYPES = (
    "Randomized Controlled Trial", "Clinical Trial", "Clinical Trial, Phase I", "Clinical Trial, Phase II",
    "Clinical Trial, Phase III", "Clinical Trial, Phase IV", "Controlled Clinical Trial", "Pragmatic Clinical Trial",
    "Equivalence Trial", "Multicenter Study", "Observational Study", "Adaptive Clinical Trial",
    "Clinical Trial, Veterinary")
PROTOCOL_PUB_TYPE = "Clinical Trial Protocol"
TRIAL_REPORT_DESIGNS = ("randomized-controlled-trial", "clinical-trial", "observational-study")
# OpenAlex work types that are never a trial's results or protocol.
NOT_PRIMARY_WORK_TYPES = (
    "letter", "editorial", "erratum", "retraction", "paratext", "peer-review", "reference-entry", "review",
    "book-review", "supplementary-materials", "dataset", "grant")
# Of those, types that are never results or protocol whatever MEDLINE tags the paper as.
HARD_NOT_PRIMARY_WORK_TYPES = ("erratum", "retraction", "paratext", "peer-review")
# Titles that name a protocol, analysis plan or design paper (SCHEMA § 5.1: "whenever it was published").
PROTOCOL_TITLE = (r"(?i)(study protocol|trial protocol|protocol (for|of) (a|an|the)|: (a |the )?protocol|"
                  r"statistical analysis plan|rationale,? (and )?design|design,? (and )?rationale|design and methods|"
                  r"methods and design|study design and|design of (a|an|the) .*(trial|study))")

# Rules v1 (10 Dec 2026), tuned on the dev split, measured on the held-out split (#3259 EXPLORE.md). The first rule
# that fires decides. The signal that carries most of it: how many trial numbers the work itself names (n_named;
# registry BACKGROUND lists don't count, since fifty trials citing one landmark paper don't make it name fifty).
# (rule_id, rule_type, condition); rule_type `model` sends the pair to the verdicts. `named` means a valid name outside
# the full text: a name match published before the trial's registration year is not one (SCHEMA § 5.3), even on a
# registry-listed pair; `named_fulltext` is a valid name found only in the full text, or only through a reference to
# a registry copy. Registry copies themselves never reach the rules (pairs_sql). Every pair a paper names is settled by
# a rule here or read by the model: none is left unchecked.
RULES = (
    ("G1_named_before_registration", "dropped", "named_any AND NOT named AND NOT named_fulltext AND NOT listed_any"),
    ("R3_not_primary_type", "citation_only",
     "hard_not_primary OR ((type_not_primary OR pt_not_primary) AND NOT pt_trial_report)"),
    ("R1_pubtype_protocol", "protocol", "named AND n_named = 1 AND pt_protocol"),
    ("R2_title_protocol", "model", "named AND n_named = 1 AND title_protocol AND NOT pt_trial_report"),
    # before R5: about 1 in 40 papers dated before the trial's start still reports its results (a date can be a year only, or
    # the registry's start moved), and the card tells the model how far before it came out
    ("M6_printed_in_fulltext", "model", f"named_fulltext AND NOT listed_result AND array_contains(ways, '{FULLTEXT_WAY}')"),
    # only its reference list cites a registry copy of the trial: about 2% of these papers report its results
    ("R7_cites_registry_copy", "citation_only", "named_fulltext AND NOT listed_result"),
    ("R5_before_start", "not_results",
     "start_date IS NOT NULL AND publication_date < start_date AND NOT (pt_protocol OR title_protocol OR listed_protocol)"),
    # a design paper MEDLINE also tags as a trial ("Rationale, design, and baseline characteristics of ... EMPA-REG
    # OUTCOME") is the trial's protocol (boundary case 1): a protocol title with a trial type goes to the model
    ("M5_protocol_title_trial_type", "model", "named AND n_named = 1 AND title_protocol"),
    ("R6_trial_report_type", "results", "named AND n_named = 1 AND (pt_trial_report OR sd_trial_report)"),
    ("M1_names_one_trial", "model", "named AND n_named = 1"),
    ("M2_names_several_trials", "model", "named"),
    ("M3_listed_result", "model", "listed_result"),
    ("M4_listed_background_trial_type", "model", "pt_trial_report OR sd_trial_report OR pt_protocol OR title_protocol"),
    ("B1_listed_background", "citation_only", "TRUE"),
)


def _list(xs):
    return "(" + ", ".join("'" + x.replace("'", "''") + "'" for x in xs) + ")"


def _any_in(col, xs):
    """True when the array `col` holds any of `xs` (exists() with a lambda, which Spark and DuckDB both read)."""
    return f"coalesce(exists({col}, x -> x IN {_list(xs)}), FALSE)"


def ref_pairs_sql(refs, pmid_work, doi_work):
    """Registry-listed references -> works. `refs`: registry, registration_number, pmid (BIGINT), doi, ref_type (the
    registry's own type: ClinicalTrials.gov BACKGROUND | RESULT | DERIVED; ISRCTN resultsarticle | protocolarticle |
    interimresults | otherpublications ...; REF_KINDS maps them). A reference resolves by its PMID, else by its DOI
    (both sides as bare lower-case DOIs)."""
    return f"""
SELECT r.registry, r.registration_number, coalesce(p.work_id, d.work_id) AS work_id,
  concat('ref_', lower(r.ref_type)) AS way
FROM {refs} r
LEFT JOIN {pmid_work} p ON r.pmid IS NOT NULL AND p.pmid = r.pmid
LEFT JOIN {doi_work} d ON d.doi = regexp_replace(lower(trim(r.doi)), '^https?://(dx[.])?doi[.]org/', '')
WHERE coalesce(p.work_id, d.work_id) IS NOT NULL"""


def mention_pairs_sql(mentions):
    """#3258's mentions: the work names the number (one way per place it was found)."""
    return f"""
SELECT registry, registration_number, work_id, concat('mention_', found) AS way
FROM (SELECT registry, registration_number, work_id, explode(found_in) AS found FROM {mentions})"""


def _copy_registry(doi_col):
    return "CASE " + " ".join(f"WHEN {doi_col} LIKE '{p}%' THEN '{r}'" for r, p in COPY_DOI_PREFIXES.items()) + " END"


def copy_works_sql(works):
    """Works that are registry copies (SCHEMA § 1), by DOI: work_id, registry, registration_number, doi (bare, lower
    case). A copy whose DOI carries no number is still a copy (it holds no link) with registration_number ''. A work
    that holds the copy and other records too (a paper merged with it: more than one location, ~180 works) is not a
    copy: only its copy record leaves works (#3317), and it keeps its links."""
    d = "lower(regexp_replace(doi, '^https?://(dx[.])?doi[.]org/', ''))"
    return f"""
SELECT id AS work_id, {_copy_registry('d')} AS registry, upper(regexp_extract(d, '{_NUMBER_RE}', 1)) AS registration_number, d AS doi
FROM (SELECT id, {d} AS d, coalesce(size(locations), 0) AS n_loc FROM {works} WHERE doi IS NOT NULL)
WHERE d RLIKE '{_COPY_DOI_RE}' AND n_loc <= 1"""


def copy_citations_sql(work_refs, copies, works, previous=None, gone=None):
    """Works whose references cite a registry copy -> the copy's (registry, number): work_id (citing), registry,
    registration_number, copy_work_id, how. `work_refs`: openalex.works.work_references (citing_work_id, cited_work_id,
    doi, parsed_doi, raw, title). A reference counts only when it prints the copy's number itself: in its text, or, for
    a reference that is a bare DOI (no text), in that DOI. A DOI beside reference text that names another work is often
    a matcher's guess, not the author's (an ISRCTN DOI on a guideline reference), and a match by title alone can be a
    paper that shares the trial's title; neither counts. Two ways: the reference's DOI is a copy DOI ('doi', resolved
    or not), or the reference resolved to a copy work ('resolved'). `gone`: copies whose whole work has left works
    (#3317's registry_copy_tombstones, its active 'retire_work' rows: work_id, registry, registration_number), whose
    references still carry the old work id until the reference matcher re-matches them. `previous`: last run's table:
    its 'resolved' rows for copies that are no longer works at all (deleted or merged away; their references since
    re-matched) are kept, so a citation outlives the copy. A copy that stays a work (a mixed work whose copy record
    left) is recomputed live, so its citations never stay pinned to a trial."""
    rd = "lower(regexp_replace(coalesce(r.doi, r.parsed_doi), '^https?://(dx[.])?doi[.]org/', ''))"
    prints = ("(upper(concat_ws(' ', r.raw, r.title)) LIKE concat('%', {n}, '%') OR "
              "(r.raw IS NULL AND upper(coalesce(r.doi, r.parsed_doi, '')) LIKE concat('%', {n}, '%')))")
    keep = f"""
  UNION
  SELECT p.work_id, p.registry, p.registration_number, p.copy_work_id, p.how FROM {previous} p
  LEFT ANTI JOIN (SELECT id FROM {works}) w ON w.id = p.copy_work_id
  WHERE p.how = 'resolved'""" if previous else ""
    known = copies if not gone else f"""(SELECT work_id, registry, registration_number FROM {copies}
    UNION SELECT work_id, registry, registration_number FROM {gone})"""
    return f"""
SELECT * FROM (
  SELECT r.citing_work_id AS work_id, r.registry, r.registration_number, r.cited_work_id AS copy_work_id, 'doi' AS how
  FROM (SELECT r.*, {_copy_registry('d')} AS registry, upper(regexp_extract(d, '{_NUMBER_RE}', 1)) AS registration_number
        FROM (SELECT r.*, {rd} AS d FROM {work_refs} r) r WHERE d RLIKE '{_COPY_DOI_RE}') r
  WHERE r.registration_number <> '' AND {prints.format(n='r.registration_number')}
  UNION
  SELECT r.citing_work_id, c.registry, c.registration_number, c.work_id, 'resolved'
  FROM {work_refs} r JOIN {known} c ON c.work_id = r.cited_work_id
  WHERE c.registration_number <> '' AND {prints.format(n='c.registration_number')}{keep})
WHERE work_id IS NOT NULL AND registration_number <> '' AND work_id <> coalesce(copy_work_id, -1)"""


def copy_citation_pairs_sql(copy_citations):
    """Candidate pairs from works whose references cite a registry copy."""
    return f"""
SELECT DISTINCT registry, registration_number, work_id, '{COPY_CITE_WAY}' AS way FROM {copy_citations}"""


def survivors_sql(merged_map, works):
    """loser work -> surviving work, from openalex.works.merged_work_ids_map (id, merge_into_id; the map End 2 End and
    the API's redirects use). As in awards (work_awards.work_survivors): a link moves only to a served survivor, and
    never off a work that is itself served."""
    return f"""
SELECT DISTINCT m.id AS loser_work_id, m.merge_into_id AS survivor_work_id FROM {merged_map} m
JOIN (SELECT id FROM {works}) s ON s.id = m.merge_into_id
LEFT ANTI JOIN (SELECT id FROM {works}) l ON l.id = m.id
WHERE m.id <> m.merge_into_id"""


def pairs_sql(pairs_raw, survivors, copies):
    """One row per (registry, registration_number, work_id), merged works moved to their survivor, with the flags
    the rules read (named_outside_fulltext: the work names the number somewhere other than its full text or its
    references to a registry copy). `survivors`: loser_work_id -> survivor_work_id (lib work_awards.work_survivors).
    `copies`: copy_works_sql's work_id; a registry copy holds no link of any kind (SCHEMA § 1)."""
    return f"""
WITH r AS (
  SELECT p.registry, p.registration_number, coalesce(s.survivor_work_id, p.work_id) AS work_id, p.way
  FROM {pairs_raw} p LEFT JOIN {survivors} s ON s.loser_work_id = p.work_id
  WHERE p.registration_number IS NOT NULL AND p.registration_number <> '' AND p.work_id IS NOT NULL),
rc AS (SELECT r.* FROM r LEFT ANTI JOIN {copies} c ON c.work_id = r.work_id),
g AS (
  SELECT registry, registration_number, work_id, array_sort(collect_set(way)) AS ways,
    max(CASE WHEN way IN {_list(REF_KINDS['derived'])} OR way LIKE 'mention_%' OR way = '{COPY_CITE_WAY}' THEN 1 ELSE 0 END)
      = 1 AS named_any,
    max(CASE WHEN way IN {_list(REF_KINDS['derived'])} OR (way LIKE 'mention_%' AND way <> '{FULLTEXT_WAY}') THEN 1 ELSE 0 END)
      = 1 AS named_outside_fulltext,
    max(CASE WHEN way IN {_list(REF_KINDS['result'] + REF_KINDS['protocol'])} THEN 1 ELSE 0 END) = 1 AS listed_result,
    max(CASE WHEN way IN {_list(REF_KINDS['protocol'])} THEN 1 ELSE 0 END) = 1 AS listed_protocol,
    max(CASE WHEN way IN {_list(REF_KINDS['background'])} THEN 1 ELSE 0 END) = 1 AS listed_background
  FROM rc GROUP BY registry, registration_number, work_id)
SELECT g.*, (listed_result OR listed_background) AS listed_any FROM g"""


def features_sql(pairs, work_facts, pub_types, trial_facts):
    """The facts the rules read. `named`: a valid name (not printed before the trial's registration year, SCHEMA § 5.3)
    outside the work's full text; `named_fulltext`: a valid name found only in the full text or only through a
    reference to a registry copy; n_named counts `named` only, n_printed every valid name. `work_facts`: work_id, work_type, publication_date (DATE),
    title, study_designs (slugs), pmid. `pub_types`: pmid, pub_types (MEDLINE, latest version). `trial_facts`: registry,
    registration_number, start_date (DATE), registration_date (DATE)."""
    return f"""
WITH x AS (
  SELECT p.*, w.work_type, w.publication_date, w.title, coalesce(w.study_designs, array()) AS study_designs,
    coalesce(t.pub_types, array()) AS pub_types, f.start_date, year(f.registration_date) AS reg_year,
    NOT coalesce(year(w.publication_date) < year(f.registration_date), FALSE) AS name_valid
  FROM {pairs} p
  JOIN {work_facts} w ON w.work_id = p.work_id
  LEFT JOIN {pub_types} t ON t.pmid = w.pmid
  LEFT JOIN {trial_facts} f ON f.registry = p.registry AND f.registration_number = p.registration_number),
y AS (
  SELECT x.*, named_outside_fulltext AND name_valid AS named,
    named_any AND NOT named_outside_fulltext AND name_valid AS named_fulltext
  FROM x)
SELECT y.*, size(collect_set(CASE WHEN named THEN concat(registry, ':', registration_number) END)
  OVER (PARTITION BY work_id)) AS n_named,
  size(collect_set(CASE WHEN named_any AND name_valid THEN concat(registry, ':', registration_number) END)
  OVER (PARTITION BY work_id)) AS n_printed
FROM y"""


def excerpts_sql(pairs, survivors, mention_sources, candidates, fulltext):
    """The paper's text around each number it prints, for `pairs` (registry, registration_number, work_id): one row per
    pair with a full-text mention, `excerpts` in reading order. `mention_sources` and `candidates` are #3258's tables
    (which printed string is which number, and where it sits); `fulltext`: work_id, fulltext. All three stay keyed by the
    work the text came with, so a pair moved to a merged work's survivor reads the merged works' texts too."""
    n = EXCERPT_CHARS
    return f"""
WITH p AS (
  SELECT registry, registration_number, work_id, work_id AS text_work_id FROM {pairs}
  UNION ALL
  SELECT q.registry, q.registration_number, q.work_id, s.loser_work_id FROM {pairs} q JOIN {survivors} s ON s.survivor_work_id = q.work_id),
c AS (
  SELECT DISTINCT p.registry, p.registration_number, p.work_id, p.text_work_id, c.char_offset AS o, length(c.token) AS len
  FROM p
  JOIN {mention_sources} m ON m.registry = p.registry AND m.registration_number = p.registration_number
    AND m.work_id = p.text_work_id AND m.found_in = 'fulltext'
  JOIN {candidates} c ON c.work_id = p.text_work_id AND c.found_in = 'fulltext' AND c.token = m.raw),
k AS (SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY registry, registration_number, work_id
    ORDER BY text_work_id = work_id DESC, text_work_id, o) AS nth FROM c)
  WHERE nth <= {EXCERPT_PLACES})
SELECT k.registry, k.registration_number, k.work_id, transform(array_sort(collect_list(struct(k.nth AS nth,
    substring(f.fulltext, greatest(1, k.o + 1 - {n}), least(k.o, {n}) + k.len + {n}) AS t))), x -> x.t) AS excerpts
FROM k JOIN {fulltext} f ON f.work_id = k.text_work_id GROUP BY k.registry, k.registration_number, k.work_id"""


def rule_sql(features):
    """Adds rule_id and rule_type (RULES, first match) to every pair."""
    flags = f"""
  {_any_in('pub_types', NOT_PRIMARY_PUB_TYPES)} AS pt_not_primary,
  {_any_in('pub_types', TRIAL_REPORT_PUB_TYPES)} AS pt_trial_report,
  ({_any_in('pub_types', (PROTOCOL_PUB_TYPE,))} OR {_any_in('study_designs', ('study-protocol',))}) AS pt_protocol,
  {_any_in('study_designs', TRIAL_REPORT_DESIGNS)} AS sd_trial_report,
  coalesce(title RLIKE '{PROTOCOL_TITLE.replace("'", "''")}', FALSE) AS title_protocol,
  coalesce(work_type IN {_list(NOT_PRIMARY_WORK_TYPES)}, FALSE) AS type_not_primary,
  coalesce(work_type IN {_list(HARD_NOT_PRIMARY_WORK_TYPES)}, FALSE) AS hard_not_primary"""
    rid = "CASE " + " ".join(f"WHEN {c} THEN '{r}'" for r, _, c in RULES) + " END"
    rtype = "CASE rule_id " + " ".join(f"WHEN '{r}' THEN '{t}'" for r, t, _ in RULES) + " END"
    return f"""
WITH f AS (SELECT *, {flags} FROM {features}),
r AS (SELECT *, {rid} AS rule_id FROM f)
SELECT *, {rtype} AS rule_type FROM r"""


def links_sql(typed, verdicts, served_paths, question_version=QUESTION_VERSION):
    """One row per link. `verdicts`: registry, registration_number, work_id, relation, question_version, decided_at
    probabilities (append-only; the latest for this question counts). `served_paths`: the pathways whose held-out bar passed, as
    'link_type|held_by|decided_by' (decided_by names the rule, or the model question and class), so a pathway nobody
    measured, or a new question version, is never served until it is measured and listed (config.json). A pair that
    needs the model and has not been read gives no served link at all, its citation included (decided_by ends
    ':unread'): what a paper is to a trial is checked before the link is shown. A checked rule's pair (CHECKED_RULES) is decided_by 'rule:<rule>+<question>' once the model has read it, 'rule:<rule>' until
    then, and gives no results link when the model rejects it."""
    served = _list(served_paths) if served_paths else "(NULL)"
    low = "CASE " + " ".join(f"WHEN rule_id = '{k}' AND coalesce(p_results, 0) < {v} THEN ':low'"
                             for k, v in RESULTS_FLOOR.items()) + " ELSE '' END"
    return f"""
WITH v AS (
  SELECT registry, registration_number, work_id, relation, probabilities['results'] AS p_results FROM (
    SELECT *, row_number() OVER (PARTITION BY registry, registration_number, work_id ORDER BY decided_at DESC) AS k
    FROM {verdicts} WHERE question_version = '{question_version}') WHERE k = 1),
t AS (
  SELECT t.*, v.relation, v.p_results,
    CASE WHEN v.relation IS NULL AND (t.rule_type = 'model' OR t.rule_id IN {_list(CHECKED_RULES)}) THEN ':unread' ELSE '' END AS unread
  FROM {typed} t
  LEFT JOIN v ON v.registry = t.registry AND v.registration_number = t.registration_number AND v.work_id = t.work_id),
l AS (
  SELECT registry, registration_number, work_id, 'results' AS link_type, 'work' AS held_by,
    CASE WHEN rule_type = 'results' AND rule_id IN {_list(CHECKED_RULES)} AND relation IS NOT NULL
           THEN 'rule:' || rule_id || '+{question_version}'
         WHEN rule_type = 'results' THEN 'rule:' || rule_id
         ELSE 'model:{question_version}:' || rule_id || {low} END AS decided_by, ways
  FROM t WHERE (rule_type = 'results' AND NOT (rule_id IN {_list(CHECKED_RULES)}
      AND coalesce(relation, '') IN {_list(CHECK_REJECTS)}))
    OR (rule_type = 'model' AND relation = 'results')
  UNION ALL
  SELECT registry, registration_number, work_id, 'protocol', 'work',
    CASE WHEN rule_type = 'protocol' THEN 'rule:' || rule_id ELSE 'model:{question_version}:' || rule_id END, ways
  FROM t WHERE rule_type = 'protocol' OR (rule_type = 'model' AND relation = 'protocol')
  UNION ALL
  SELECT registry, registration_number, work_id, 'citation', 'work', 'names_number' || unread, ways
  FROM t WHERE (named OR named_fulltext) AND rule_type <> 'dropped'
  UNION ALL
  SELECT registry, registration_number, work_id, 'citation', 'trial', 'listed_background', ways
  FROM t WHERE listed_background)
SELECT l.*, coalesce(concat(link_type, '|', held_by, '|', decided_by) IN {served}, FALSE) AS served FROM l"""


def _served_resolved(links, trial_lookup):
    """CTE s: served links with their trial_id (registry copies hold none: pairs_sql drops them)."""
    return f"""s AS (
  SELECT l.*, k.trial_id FROM {links} l
  LEFT JOIN {trial_lookup} k ON k.registry = l.registry AND k.number = l.registration_number
  WHERE l.served)"""


def work_field_sql(links, trial_lookup, previous=None):
    """The works field (SCHEMA § 5.1, § 9): exactly one row per work that has or had a work-held link.
    clinical_trials: one entry per trial the work is linked to, as referenced_works lists the works it cites:
    registration_numbers = the numbers its links rest on, reports_results = whether any of them is a results link (never
    null: a pair is judged before it is served). A number with no single trial is its own entry (id null) until it
    resolves. Ordered by trial id; unresolved entries last, by number. cited_by_clinical_trial_count: trials whose
    registry records cite the work. `previous`: last build's table, so a work whose links all went away keeps a row with
    [] and 0."""
    prev_ids = f"UNION SELECT work_id FROM {previous}" if previous else ""
    return f"""
WITH {_served_resolved(links, trial_lookup)},
e AS (
  SELECT work_id, trial_id, array_sort(collect_set(registration_number)) AS numbers, max(link_type = 'results') AS reports_results
  FROM s WHERE held_by = 'work' AND trial_id IS NOT NULL GROUP BY work_id, trial_id
  UNION ALL
  SELECT work_id, CAST(NULL AS BIGINT), array(registration_number), max(link_type = 'results')
  FROM s WHERE held_by = 'work' AND trial_id IS NULL GROUP BY work_id, registration_number),
w AS (
  SELECT work_id, transform(array_sort(collect_list(struct(
      trial_id IS NULL AS unresolved, coalesce(trial_id, 0) AS tid,
      CASE WHEN trial_id IS NULL THEN numbers[0] ELSE '' END AS first_number,
      struct(CASE WHEN trial_id IS NOT NULL THEN concat('https://openalex.org/R', CAST(trial_id AS STRING)) END AS id,
             numbers AS registration_numbers, reports_results) AS entry))), x -> x.entry) AS clinical_trials
  FROM e GROUP BY work_id),
c AS (
  SELECT work_id, count(DISTINCT coalesce(CAST(trial_id AS STRING), registry || ':' || registration_number)) AS n
  FROM s WHERE held_by = 'trial' GROUP BY work_id),
ids AS (SELECT work_id FROM w UNION SELECT work_id FROM c {prev_ids})
SELECT ids.work_id, coalesce(w.clinical_trials, array()) AS clinical_trials,
  CAST(coalesce(c.n, 0) AS INT) AS cited_by_clinical_trial_count
FROM ids LEFT JOIN w ON w.work_id = ids.work_id LEFT JOIN c ON c.work_id = ids.work_id"""


def trial_counts_sql(links, trial_lookup, work_years):
    """The trial side (SCHEMA § 3.6), keyed by trial_id, served links only. Lists are work ids ordered by id.
    cited_by_count: distinct works linked as citation (work-held) or results;
    counts_by_year (year of the linked work, newest first) sums to it, with results_works_count beside."""
    return f"""
WITH {_served_resolved(links, trial_lookup)},
sy AS (
  SELECT s.trial_id, s.work_id, s.link_type, s.held_by, y.year FROM s
  LEFT JOIN {work_years} y ON y.work_id = s.work_id WHERE s.trial_id IS NOT NULL),
lists AS (
  SELECT trial_id,
    array_sort(collect_set(CASE WHEN link_type = 'results' THEN work_id END)) AS results_works,
    array_sort(collect_set(CASE WHEN link_type = 'citation' AND held_by = 'trial' THEN work_id END)) AS referenced_works,
    count(DISTINCT CASE WHEN (link_type = 'citation' AND held_by = 'work') OR link_type = 'results' THEN work_id END) AS cited_by_count
  FROM sy GROUP BY trial_id),
yr AS (
  SELECT trial_id, year,
    count(DISTINCT CASE WHEN (link_type = 'citation' AND held_by = 'work') OR link_type = 'results' THEN work_id END) AS cited_by_count,
    count(DISTINCT CASE WHEN link_type = 'results' THEN work_id END) AS results_works_count
  FROM sy WHERE year IS NOT NULL GROUP BY trial_id, year),
cby AS (
  SELECT trial_id, transform(array_sort(collect_list(struct(-year AS k, struct(year, cited_by_count, results_works_count) AS v))),
    x -> x.v) AS counts_by_year
  FROM yr WHERE cited_by_count > 0 OR results_works_count > 0 GROUP BY trial_id)
SELECT lists.*, size(results_works) AS results_works_count, size(referenced_works) AS referenced_works_count,
  coalesce(cby.counts_by_year, array()) AS counts_by_year
FROM lists LEFT JOIN cby ON cby.trial_id = lists.trial_id"""


# ---------------------------------------------------------------------------------------------------------------------
# The model question (Jev). Options follow SCHEMA § 5.1 through #3259's gold rubric, condensed; dates are precomputed
# here because Jev reads dates-as-text badly; Jev always has an abstain option. Changing QUESTION or state() is a new
# QUESTION_VERSION (it re-queues every model pair) and needs a dev read and a held-out bar check first.
# ---------------------------------------------------------------------------------------------------------------------

QUESTION = {"relation": {
    "type": "choice",
    "instructions": (
        "How does this work relate to this clinical trial? Read what the work reports, not just whether it names the "
        "trial. A work published before the trial started cannot report its results. A paper that also names other "
        "trials can still be this trial's results paper if its participants are this trial's. If the paper uses a "
        "trial's baseline data only, before any outcome, answer baseline_only."),
    "criteria": {
        "results": "reports what was measured in this trial's own participants after they enrolled (outcomes, safety, "
                   "follow-up): main, secondary, follow-up, subgroup, post hoc, ancillary, cost-effectiveness or "
                   "pooled individual-participant analyses, or a conference abstract of them; also the findings of a "
                   "registered study that measures its participants only once",
        "baseline_only": "uses this trial's participants or applicants but reports only how they were at the start: "
                         "baseline characteristics, recruitment or screening flow, or a cross-sectional analysis of "
                         "baseline measurements, with nothing measured later",
        "protocol": "this trial's protocol, statistical analysis plan, or design / rationale / methods paper, "
                    "including 'rationale, design and baseline characteristics' papers and protocol amendments",
        "other_reference": "refers to this trial but reports none of its participants' results and is not its "
                           "protocol: commentary, letter, review, meta-analysis of published results, guideline, "
                           "another study's paper that cites it",
        "unrelated": "about a different trial or study, not this one",
        "cannot_tell": "the information shown is not enough to decide"}}}


def _d(s):
    if not s:
        return None
    s = str(s)
    try:
        return dt.date.fromisoformat(s[:10] if len(s) >= 10 else (s + "-01" if len(s) == 7 else s + "-01-01"))
    except ValueError:
        return None


def _rel(pub, d, what):
    if not pub or not d:
        return None
    m = (pub.year - d.year) * 12 + pub.month - d.month
    if abs(m) < 2:
        return f"published around the trial's {what}"
    span = f"{abs(m) // 12} years" if abs(m) >= 24 else f"{abs(m)} months"
    return f"published {span} {'after' if m > 0 else 'before'} the trial's {what}"


def state(card):
    t, w = card["trial"], card["work"]
    pub = _d(w.get("publication_date"))
    timing = [x for x in (_rel(pub, _d(t.get("start_date")), "start"),
                          _rel(pub, _d(t.get("primary_completion_date")), "primary completion")) if x]
    st = {
        "trial": {k: t.get(k) for k in ("registration_number", "acronym", "brief_title", "official_title", "sponsor",
                                         "study_type", "phases", "status") if t.get(k)},
        "work": {"title": w.get("title"), "type": w.get("type"), "journal": w.get("journal"),
                 "publication_types": w.get("publication_types") or None,
                 "first_authors": (w.get("first_authors") or [])[:4] or None,
                 "abstract": (w.get("abstract") or "")[:1800] or None},
        "timing": "; ".join(timing) or "dates unknown",
    }
    if card.get("n_printed") is not None:   # FULLTEXT_RULE
        if card.get("excerpts"):
            st["where_the_paper_prints_this_trials_number"] = card["excerpts"]
        st["trial_numbers_the_paper_prints_in_its_full_text"] = int(card["n_printed"])
    elif card.get("n_named") is not None:
        st["registry_numbers_the_work_names"] = int(card["n_named"])
    return st
