"""Proposal links on awards (oxjob #2933): proposals/award_proposals.csv, the reviewed crosswalk, as each award's `proposals` list.

The CSV is versioned with the code. Each row is one funded proposal's public text, keyed by the funder and the funder's own award
number as served, so a row survives award merges and new G ids. Columns: funder_id (the digits of F...), funder_award_id, url,
work_id (W..., the proposal's work when it has a DOI, else empty), source (ogrants | datacite_proposal | curated), source_id (the
OGrants file name, the deposit DOI or a curation id) and asserted_by (reviewer | curator). Rows reviewed 7 Dec 2026, re-checked 8-9 Dec: 112 OGrants
records, #2933's 39 accepted DataCite "Proposal" deposits and one curated Wellcome application; fellowships with no per-person
award (NSF GRFP, DOE CSGF) are never listed. work/build_crosswalk.py in the oxjob folder rebuilds the file and says why each row is in.

Since the 19 Dec 2026 release a daily job (ProposalLinks.py, lib/proposal_links.py) links new Open Grants records with no person in
the loop; its answers are in openalex.awards.award_proposal_links (config extra_inputs `proposal_links`). Each record's latest
answer, when it is a link, is served with asserted_by `matcher` (Kyle's word, PLAN.md section 2), unless a person has decided the
record (decided.csv or this CSV lists it) or this CSV serves its document or any document on its award: a person wins, the same
night.

Served: proposals [{url, work_id, source, asserted_by}] (work_id as https://openalex.org/W..., or null), sorted by url; [] on every
other award. A key that names no award tonight, or names two, attaches to none and is counted (award_proposals_unresolved,
award_proposals_ambiguous). Config `award_proposals` (top-level boolean, default false) is the switch: off, the field is [] on every
award and no award's content hash moves.
"""
import csv
import json
import re
from pathlib import Path

import proposal_review

FIELD = "proposals"
COLUMNS = ("funder_id", "funder_award_id", "url", "work_id", "source", "source_id", "asserted_by")
SOURCES = {"ogrants", "datacite_proposal", "curated"}
ASSERTED_BY = {"reviewer", "curator"}          # in this CSV; the daily matcher's links come from its table as "matcher"
MATCHER = "matcher"
STEM = re.compile(r"[^'\\\r\n$]+")              # a decided OGrants file stem, written into the SQL text: no quote, backslash, line break or $
STRUCT = "STRUCT<url:STRING,work_id:STRING,source:STRING,asserted_by:STRING>"
EMPTY = f"(SELECT CAST(NULL AS BIGINT) id,CAST(NULL AS ARRAY<{STRUCT}>) {FIELD} WHERE false)"
URL = re.compile(r"https?://[^\s'\"\\|]+")


def read_rows(package_root):
    """Rows of the crosswalk, validated: every column present, no line break or ${, ASCII digits for funder_id, a trimmed number, an http(s) url with no quote, backslash, bar or
    space, W + digits or empty for work_id, a known source and asserter, and each (funder, number, url) once."""
    with open(Path(package_root) / "proposals" / "award_proposals.csv", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    seen = set()
    for row in rows:
        key = (row.get("funder_id"), (row.get("funder_award_id") or "").lower(), row.get("url"))
        # a short row reads None; a line break or ${ (Spark variable substitution) never reaches the SQL text
        whole = list(row) == list(COLUMNS) and all(isinstance(row[c], str) and not re.search(r"[\r\n]|\$\{", row[c]) for c in COLUMNS)
        ok = (whole and re.fullmatch(r"[0-9]+", row["funder_id"]) and row["funder_award_id"]
              and row["funder_award_id"] == row["funder_award_id"].strip() and not re.search(r"['\\|]", row["funder_award_id"])
              and URL.fullmatch(row["url"]) and re.fullmatch(r"(W[0-9]+)?", row["work_id"]) and row["source"] in SOURCES
              and row["source_id"] and not re.search(r"['\\]", row["source_id"]) and row["asserted_by"] in ASSERTED_BY)
        if not ok:
            raise RuntimeError("PROPOSALS_ROW_INVALID: " + repr(row))
        if key in seen:
            raise RuntimeError("PROPOSALS_ROW_TWICE: " + repr(row))
        seen.add(key)
    if not rows:
        raise RuntimeError("PROPOSALS_EMPTY")
    return rows


def values_sql(package_root):
    """The crosswalk as an inline VALUES relation (the values were validated above: no quote or backslash can reach SQL)."""
    def lit(v):
        return "'" + v + "'"
    values = ",".join("(" + ",".join(lit(row[c]) for c in COLUMNS) + ")" for row in read_rows(package_root))
    return f"(SELECT * FROM VALUES {values} AS award_proposals_csv({','.join(COLUMNS)}))"


def on(c):
    """config award_proposals, top-level: one switch for the field and the sync's mapping requirement."""
    v = c.config.get("award_proposals", False)
    c.require(isinstance(v, bool), "AWARD_PROPOSALS_SETTING: " + json.dumps(v))
    return v


def matcher_sql(c, crosswalk):
    """The daily matcher's standing links (proposal_links_v, lib/proposal_links.py) in the crosswalk's columns: each OGrants
    record's latest answer (ties on asked_at broken as proposal_links.answered breaks them) when it is a link, unless a person
    decided the record (decided.csv or the crosswalk) or the crosswalk serves its document or a document on its award key
    (funder, number trimmed and case-blind): people's rows win. One row per document (the earliest answer)."""
    people = sorted(s for src, s in proposal_review.decided(c.config["package_root"]) if src == "ogrants")
    c.require(people and all(STEM.fullmatch(s) for s in people), "PROPOSALS_DECIDED_STEM: an OGrants id the SQL cannot carry")
    return f"""SELECT funder_id,funder_award_id,url,'' work_id,source,source_id,'{MATCHER}' asserted_by FROM (
        SELECT CAST(m.funder_id AS STRING) funder_id,trim(m.funder_award_id) funder_award_id,m.url,m.source,m.source_id,
          row_number() OVER (PARTITION BY lower(m.url) ORDER BY m.asked_at,m.source_id) u
        FROM (SELECT *,row_number() OVER (PARTITION BY source,source_id ORDER BY asked_at DESC,content_hash DESC,url DESC) n
              FROM proposal_links_v) m
        WHERE m.n=1 AND m.verdict='link' AND m.source='ogrants' AND m.funder_id IS NOT NULL AND trim(m.funder_award_id)<>''
          AND m.source_id NOT IN ({",".join("'" + s + "'" for s in people)})
          AND lower(m.url) NOT IN (SELECT lower(url) FROM {crosswalk} x)
          AND NOT EXISTS (SELECT 1 FROM {crosswalk} k WHERE k.funder_id=CAST(m.funder_id AS STRING)
                          AND lower(trim(k.funder_award_id))=lower(trim(m.funder_award_id)))) y WHERE u=1"""


def relation(c):
    """(id, proposals) for create_api: tonight's lists while the switch is on, else an empty relation (the field is [])."""
    if not on(c):
        return EMPTY
    r = c.r
    rows = f"SELECT * FROM {values_sql(c.config['package_root'])} x"
    if c.has_extra("proposal_links"):                  # the daily matcher's links, oxjob #2933
        rows += " UNION ALL " + matcher_sql(c, values_sql(c.config["package_root"]))
    # each row with the awards its key names tonight: a funder's number is matched trimmed and case-blind, as the API filter reads it
    c.artifact("award_proposals_resolved", f"""SELECT p.*,a.id,count(a.id) OVER (PARTITION BY p.funder_id,lower(p.funder_award_id),p.url) awards
      FROM ({rows}) p
      LEFT JOIN {r}awards_candidate a ON a.funder_id=CAST(p.funder_id AS BIGINT) AND lower(trim(a.funder_award_id))=lower(p.funder_award_id)""")
    c.artifact("award_proposals", f"""SELECT id,sort_array(collect_list(named_struct('url',url,
        'work_id',CASE WHEN work_id<>'' THEN concat('https://openalex.org/',work_id) END,'source',source,'asserted_by',asserted_by))) {FIELD}
      FROM {r}award_proposals_resolved WHERE awards=1 GROUP BY id""")
    c.zero("AWARD_PROPOSALS_ONE_URL_EACH", f"""SELECT id FROM {r}award_proposals
      WHERE size({FIELD})<>size(array_distinct(transform({FIELD},x -> x.url)))""")
    c.count("award_proposals_rows", f"(SELECT DISTINCT funder_id,funder_award_id,url FROM {r}award_proposals_resolved) x")
    c.count("award_proposals_unresolved", f"(SELECT * FROM {r}award_proposals_resolved WHERE awards=0) x")
    c.count("award_proposals_ambiguous", f"(SELECT DISTINCT funder_id,funder_award_id,url FROM {r}award_proposals_resolved WHERE awards>1) x")
    c.count("award_proposals_awards", r + "award_proposals")
    c.count("award_proposals_matcher_rows",
            f"(SELECT DISTINCT url FROM {r}award_proposals_resolved WHERE asserted_by='{MATCHER}' AND awards=1) x")   # served
    return r + "award_proposals"


def attach(payload, rel):
    """The payload with each award's proposals ([] for every award not in the crosswalk)."""
    return f"SELECT a.*,COALESCE(pr.{FIELD},ARRAY()) {FIELD} FROM ({payload}) a LEFT JOIN {rel} pr ON pr.id=a.id"
