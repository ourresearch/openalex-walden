# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

# COMMAND ----------

# oxjob #2989: Hexagon (https://hexagonmath.org), the repository for mathematics and theoretical computer science that takes
# papers an AI helped write or wrote (opened 28 Sep 2026, Hexagon Mathematics Foundation). It mints no DOIs yet, so none of its
# papers reach us through Crossref or DataCite. This notebook reads Hexagon's whole public catalogue from its open read API
# (GET /api/v1/works, cursor-paged, 100 a page; 26 calls on 5 Dec 2026) and writes openalex.repo.hexagon_parsed (irdb_parsed's
# columns plus Hexagon's own fields, change feed on), which Repo.py streams into repo_works through its own CDC flow
# (repo_works_hexagon). Daily, before the Repo pipeline and the End 2 End (jobs/hexagon.yaml).
#
# One row per Hexagon identifier (2611.00953), its latest version: native_id 'hexagon:<identifier>', a preprint, open, its
# location on the repository source 'Hexagon' (endpoint 'hexagon' in the registry), landing page https://hexagonmath.org/<id>
# and PDF https://hexagonmath.org/pdf/<id> (both unversioned: they serve the latest version). A record carrying an arXiv id
# binds to that arXiv paper's work (merge key arxiv, the 'arXiv:<id>' form arXiv's own records carry); a later Hexagon DOI
# becomes the record's doi id on the same native_id, so it never mints a second work. Titles and abstracts keep Hexagon's TeX,
# as arXiv's records do. The byline is Hexagon's (people, or a verified lab account): Hexagon bars AI contributors and states
# the AI's part in its own fields.
#
# Not published: Hexagon's AI-disclosure fields (authorshipMode, humanUnderstanding, tools) and its subject classes are kept
# here in hx_* columns, which Repo.py leaves behind (apply_walden_schema). Serving them would be a new works field, a schema
# change of its own (oxjob #2788).
#
# Withdrawn papers (status 'withdrawn': Hexagon keeps the page up with a notice) stay, as withdrawn arXiv papers do (oxjob
# #2102): open at the landing page, no PDF link.
#
# Fails before writing anything when the API's shape changes (a required field missing, an unknown status, an identifier of
# another form), when the walk ends short of the catalogue's total, or when more than DELETE_CAP loaded papers vanish from
# Hexagon at once. A paper Hexagon no longer lists at all (removed, not withdrawn) is deleted here; CDC carries the delete.
# Revert: DELETE FROM openalex.repo.hexagon_parsed (the Repo pipeline carries the deletes into repo_works; the next End 2 End
# drops the locations and the works minted for them), pause jobs/hexagon.yaml, then revert the walden commits; registry:
# delete endpoint 'hexagon', then its source.

import json
import time

import pyspark.sql.functions as F
import requests

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("target", "openalex.repo.hexagon_parsed")  # a rehearsal can write a copy (e.g. openalex.oxlane.*)
dbutils.widgets.dropdown("dry_run", "false", ["false", "true"])  # true: harvest and shape, write nothing
TARGET = dbutils.widgets.get("target")
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
DELETE_CAP = 25  # more vanished papers than this in one day reads as an API fault, not removals: fail, write nothing

# COMMAND ----------

# --- hexagon rows block (oxjob #2989): start. Plain Python, no Spark: tests/test_hexagon_rows.py runs it.
import re as _re

API = "https://hexagonmath.org/api/v1/works"
SITE = "https://hexagonmath.org"
USER_AGENT = "OpenAlex (https://openalex.org; daily harvest of Hexagon's public works API; team@ourresearch.org)"
REQUIRED = ("identifier", "title", "abstract", "status", "createdAt", "publishedAt", "versionNumber", "license", "authors",
            "authorshipMode", "humanUnderstanding", "tools", "arxivId", "doi", "subject", "mscCodes")
STATUSES = ("published", "withdrawn")
IDENTIFIER = _re.compile(r"^\d{4}\.\d{4,6}$")
ORCID = _re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")
# arXiv's two id forms; a version suffix is dropped (arXiv's own records carry the bare id)
ARXIV = _re.compile(r"^(?:arxiv:)?((?:\d{4}\.\d{4,5})|(?:[a-z][a-z.-]*/\d{7}))(?:v\d+)?$", _re.I)
DATE = _re.compile(r"^(\d{4}-\d{2}-\d{2})[ T]")


class ShapeError(Exception):
    """Hexagon's API answered in a shape this notebook does not know: stop before writing anything."""


def licence(value):
    """Hexagon's licence label ('CC BY 4.0', 'CC BY-SA 4.0', 'CC0 1.0') -> the repository vocabulary
    (cc-by, cc-by-sa, public-domain: Repo.py's cc_licence_from_text maps CC0 to public-domain), else None."""
    t = _re.sub(r"\s+", " ", (value or "").strip().upper())
    if not t:
        return None
    if t.startswith("CC0") or t.startswith("CC ZERO"):
        return "public-domain"
    m = _re.match(r"^CC[ -]BY((?:[ -](?:NC|ND|SA))*)\b", t)
    if not m:
        return None
    parts = set(_re.findall(r"NC|ND|SA", m.group(1)))
    return "-".join(["cc", "by"] + [p.lower() for p in ("NC", "ND", "SA") if p in parts])


def day(value):
    """'2026-11-23T22:24:42.181Z' or '2026-12-05 18:16:42' (UTC) -> '2026-11-23'."""
    m = DATE.match(value or "")
    return m.group(1) if m else None


def author(a):
    name = " ".join((a.get("name") or "").split())
    if not name:
        return None
    orcid = (a.get("orcid") or "").strip().upper().replace("HTTPS://ORCID.ORG/", "")
    aff = " ".join((a.get("affiliation") or "").split())
    return {"given": None, "family": None, "name": name, "orcid": orcid if ORCID.match(orcid) else None,
            "affiliations": [{"name": aff, "department": None, "ror_id": None}] if aff else [],
            "is_corresponding": None}


def hexagon_row(r):
    """One record of GET /api/v1/works -> one hexagon_parsed row (without normalized_title, updated_date, ingested_at).
    Raises ShapeError on a shape change."""
    missing = [k for k in REQUIRED if k not in r]
    if missing:
        raise ShapeError(f"{r.get('identifier')}: no {missing}")
    ident = (r["identifier"] or "").strip()
    if not IDENTIFIER.match(ident):
        raise ShapeError(f"identifier {ident!r} is not of the form 2611.00953")
    if r["status"] not in STATUSES:
        raise ShapeError(f"{ident}: unknown status {r['status']!r}")
    title = " ".join((r["title"] or "").split())
    if not title:
        raise ShapeError(f"{ident}: empty title")
    if not isinstance(r["authors"], list) or not isinstance(r["tools"] or [], list):
        raise ShapeError(f"{ident}: authors or tools is not a list")
    withdrawn = r["status"] == "withdrawn"
    ids = [{"id": ident, "namespace": "hexagon", "relationship": "self"}]
    m = ARXIV.match((r["arxivId"] or "").strip())
    if m:
        ids.append({"id": f"arXiv:{m.group(1)}", "namespace": "arxiv", "relationship": None})
    doi = (r["doi"] or "").strip().lower()
    doi = _re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:)", "", doi)
    if doi.startswith("10."):
        ids.append({"id": doi, "namespace": "doi", "relationship": None})
    urls = [{"url": f"{SITE}/{ident}", "content_type": "html"}]
    if not withdrawn:
        urls.append({"url": f"{SITE}/pdf/{ident}", "content_type": "pdf"})
    abstract = (r["abstract"] or "").strip() or None
    return {
        "native_id": f"hexagon:{ident}",
        "native_id_namespace": "hexagon",
        "title": title,
        "authors": [x for x in (author(a) for a in r["authors"]) if x],
        "ids": ids,
        "raw_native_type": "preprint",  # CreateLocationsWithTypes' repo dictionary: preprint -> preprint
        "type": None,
        "version": "submittedVersion",
        "license": licence(r["license"]),
        "language": None,
        "published_date": day(r["publishedAt"]) or day(r["createdAt"]),
        "created_date": day(r["createdAt"]),
        "issue": None, "volume": None, "first_page": None, "last_page": None,
        "is_retracted": False,
        "abstract": abstract,
        "source_name": None,
        "publisher": None,
        "funders": [],
        "references": [],
        "urls": urls,
        "mesh": None,
        "is_oa": True,  # free to read on Hexagon, withdrawn papers too (the page stays up)
        "endpoint_id": "hexagon",
        # Hexagon's own fields: kept, not published (Repo.py leaves hx_* behind)
        "hx_identifier": ident,
        "hx_version": int(r["versionNumber"]) if r["versionNumber"] is not None else None,
        "hx_status": r["status"],
        "hx_license": r["license"],
        "hx_subject": r["subject"],
        "hx_cross_list_subjects": list(r.get("crossListSubjects") or []),
        "hx_msc_codes": list(r["mscCodes"] or []),
        "hx_tags": list(r.get("tags") or []),
        "hx_authorship_mode": r["authorshipMode"],
        "hx_human_understanding": r["humanUnderstanding"],
        "hx_tools": [{"provider": t.get("provider"), "name": t.get("name"), "version": t.get("version")}
                     for t in (r["tools"] or [])],
        "hx_contributor_kinds": [a.get("contributorKind") for a in r["authors"]],
        "hx_published_at": r["publishedAt"],
        "hx_created_at": r["createdAt"],
        "hx_version_created_at": r.get("versionCreatedAt"),
        "hx_comments": r.get("comments"),
        "hx_page_count": r.get("pageCount"),
        "hx_arxiv_id": r["arxivId"],
        "hx_doi": r["doi"],
    }


def title_key(t):
    """A title reduced for comparison: TeX commands and everything but ASCII letters and digits dropped."""
    return _re.sub(r"[^a-z0-9]", "", _re.sub(r"\\[a-zA-Z]+", "", (t or "").lower()))


def same_paper_title(a, b):
    """Two titles of one paper (Hexagon's and arXiv's), allowing TeX against Unicode ('3\u00d73' / '3x3', '\\omega' / 'ω')
    and a subtitle one side drops. Measured on the 39 Hexagon records with an arXiv id (5 Dec 2026): 37 agree, and the
    2 that don't name another paper (hexagon 2610.00612 'Equality of the Jellium and the Uniform Electron Gas Energies'
    against arXiv 2603.21200 'The non-uniform electron gas')."""
    import difflib
    ka, kb = title_key(a), title_key(b)
    if not ka or not kb:
        return False
    if min(len(ka), len(kb)) >= 20 and (ka in kb or kb in ka):
        return True
    return difflib.SequenceMatcher(None, ka, kb).ratio() >= 0.85


def fetch_all(get, pause=0.5, limit=100, max_pages=5000):
    """Walk GET /api/v1/works newest first. get(url, params) -> parsed JSON. Returns (records, total). Raises ShapeError
    when a page has no works list or page block, or when the walk ends short of the total."""
    records, cursor, total = [], None, None
    for _ in range(max_pages):
        params = {"limit": limit}
        if cursor:
            params["cursor"] = cursor
        page = get(API, params)
        if not isinstance(page.get("works"), list) or not isinstance(page.get("page"), dict):
            raise ShapeError(f"a works page without 'works' / 'page': keys {sorted(page)}")
        records.extend(page["works"])
        total = page["page"].get("total", total)
        cursor = page["page"].get("next_cursor")
        if not page["page"].get("has_more") or not cursor:
            break
        time.sleep(pause)
    else:
        raise ShapeError(f"still more pages after {max_pages}")
    distinct = len({r.get("identifier") for r in records})
    if total is None or distinct < total:
        raise ShapeError(f"the walk read {distinct:,} distinct works of a catalogue of {total}: stopping, nothing written")
    return records, total
SCHEMA = """
  native_id STRING, native_id_namespace STRING, title STRING,
  authors ARRAY<STRUCT<given:STRING,family:STRING,name:STRING,orcid:STRING,affiliations:ARRAY<STRUCT<name:STRING,department:STRING,ror_id:STRING>>,is_corresponding:STRING>>,
  ids ARRAY<STRUCT<id:STRING,namespace:STRING,relationship:STRING>>, raw_native_type STRING, type STRING, version STRING,
  license STRING, language STRING, published_date STRING, created_date STRING, issue STRING, volume STRING,
  first_page STRING, last_page STRING, is_retracted BOOLEAN, abstract STRING, source_name STRING, publisher STRING,
  funders ARRAY<STRUCT<doi:STRING,ror:STRING,name:STRING,awards:ARRAY<STRING>>>,
  references ARRAY<STRUCT<doi:STRING,pmid:STRING,arxiv:STRING,title:STRING,authors:STRING,year:STRING,raw:STRING>>,
  urls ARRAY<STRUCT<url:STRING,content_type:STRING>>, mesh STRING, is_oa BOOLEAN, endpoint_id STRING,
  hx_identifier STRING, hx_version INT, hx_status STRING, hx_license STRING, hx_subject STRING,
  hx_cross_list_subjects ARRAY<STRING>, hx_msc_codes ARRAY<STRING>, hx_tags ARRAY<STRING>, hx_authorship_mode STRING,
  hx_human_understanding STRING, hx_tools ARRAY<STRUCT<provider:STRING,name:STRING,version:STRING>>,
  hx_contributor_kinds ARRAY<STRING>, hx_published_at STRING, hx_created_at STRING, hx_version_created_at STRING,
  hx_comments STRING, hx_page_count INT, hx_arxiv_id STRING, hx_doi STRING
"""


def ddl_columns(ddl):
    """Column names of a DDL list, in order: a comma inside <...> is not a column break."""
    names, depth, start = [], 0, 0
    for i, ch in enumerate(ddl + ","):
        depth += (ch == "<") - (ch == ">")
        if ch == "," and depth == 0:
            names.append(ddl[start:i].split()[0])
            start = i + 1
    return names


COLUMNS = ddl_columns(SCHEMA)
# --- hexagon rows block (oxjob #2989): end ---

# COMMAND ----------

session = requests.Session()
session.headers["User-Agent"] = USER_AGENT


def get(url, params):
    for attempt in range(4):
        try:
            resp = session.get(url, params=params, timeout=60)
            if resp.status_code == 200:
                return resp.json()
            print(f"HTTP {resp.status_code} on {url} {params}")
        except (requests.RequestException, ValueError) as e:
            print(f"{type(e).__name__}: {e}")
        time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"Hexagon's API did not answer after 4 tries: {url} {params}")


records, total = fetch_all(get)
rows = {}
for r in records:
    row = hexagon_row(r)
    rows[row["native_id"]] = row  # one row per identifier (the walk lists each once; a repeat keeps the later read)
print(f"read {len(records):,} records, {len(rows):,} papers; Hexagon says {total:,}")

# An arXiv id binds the record to that arXiv paper's work, so it is kept only when arXiv's own record (repo_works,
# native_id 'oai:arXiv.org:<id>') carries the same title: a depositor sometimes gives the arXiv id of a related paper (2 of
# 39 on 5 Dec 2026). Not yet harvested from arXiv: left out today, and taken on a later day's read once arXiv's record is in.
claimed = {row["native_id"]: i["id"].split(":", 1)[1] for row in rows.values() for i in row["ids"] if i["namespace"] == "arxiv"}
arxiv_titles = {}
if claimed:
    _in = ", ".join(f"'oai:arXiv.org:{a}'" for a in sorted(set(claimed.values())))
    arxiv_titles = {r.native_id.split(":", 2)[2]: r.title for r in spark.sql(
        f"SELECT native_id, max_by(title, updated_date) AS title FROM openalex.repo.repo_works WHERE native_id IN ({_in}) GROUP BY 1").collect()}
dropped = []
for nid, a in claimed.items():
    if not same_paper_title(rows[nid]["title"], arxiv_titles.get(a)):
        rows[nid]["ids"] = [i for i in rows[nid]["ids"] if i["namespace"] != "arxiv"]
        dropped.append((nid, a, "not harvested" if a not in arxiv_titles else arxiv_titles[a][:80]))
print(f"{len(claimed)} papers name an arXiv id; kept {len(claimed) - len(dropped)}; left out {len(dropped)}: {dropped}")

# COMMAND ----------

df = spark.createDataFrame([tuple(row[c] for c in COLUMNS) for row in rows.values()], SCHEMA)
parsed = df.select(
    "native_id", "native_id_namespace", "title", normalize_title_udf(F.col("title")).alias("normalized_title"), "authors",
    "ids", "raw_native_type", "type", "version", "license", "language",
    F.to_date("published_date").alias("published_date"), F.to_date("created_date").alias("created_date"),
    F.current_date().alias("updated_date"),  # the harvest's day: the CDC sequence's first term
    "issue", "volume", "first_page", "last_page", "is_retracted", "abstract", "source_name", "publisher", "funders",
    "references", "urls", "mesh", "is_oa", "endpoint_id", F.current_timestamp().alias("ingested_at"),
    *[c for c in COLUMNS if c.startswith("hx_")],
)
parsed.createOrReplaceTempView("hexagon_new")
display(spark.sql("""SELECT hx_status, count(*) n, count_if(exists(ids, x -> x.namespace = 'arxiv')) with_arxiv,
  count(license) with_licence, count(abstract) with_abstract, min(published_date) first, max(published_date) last
  FROM hexagon_new GROUP BY 1"""))

# COMMAND ----------

if DRY_RUN:
    dbutils.notebook.exit(f"dry run: {len(rows):,} papers shaped, nothing written")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2989: Hexagon (hexagonmath.org) papers from its public works API, one row per identifier (latest version). Written daily by notebooks/ingest/Hexagon.py; streamed into repo_works by Repo.py (repo_works_hexagon). hx_* columns are Hexagon''s own fields (AI disclosure, subjects), kept and not published.'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM hexagon_new WHERE FALSE
""")
gone = spark.sql(f"SELECT native_id FROM {TARGET} WHERE native_id NOT IN (SELECT native_id FROM hexagon_new)").collect()
print(f"{len(gone):,} loaded papers Hexagon no longer lists: {[g.native_id for g in gone][:50]}")
assert len(gone) <= DELETE_CAP, f"{len(gone)} papers vanished at once (cap {DELETE_CAP}): an API fault? Nothing written"

CONTENT = [c for c in spark.table("hexagon_new").columns if c not in ("updated_date", "ingested_at")]
_t = ", ".join(f"t.`{c}`" for c in CONTENT)
_s = ", ".join(f"s.`{c}`" for c in CONTENT)
spark.sql(f"""
MERGE INTO {TARGET} t
USING hexagon_new s ON t.native_id = s.native_id
-- every content column (all but the two timestamps), so a new version, a withdrawal or a corrected byline is taken; an
-- unchanged row is left as it is, so a daily re-read streams nothing
WHEN MATCHED AND to_json(struct({_t})) <> to_json(struct({_s})) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
""")
display(spark.sql(f"""SELECT hx_status, count(*) n, max(updated_date) last_change, count(abstract) with_abstract,
  count_if(exists(ids, x -> x.namespace = 'arxiv')) with_arxiv FROM {TARGET} GROUP BY 1"""))
display(spark.sql(f"DESCRIBE HISTORY {TARGET} LIMIT 1").select("version", "timestamp", "operationMetrics"))
