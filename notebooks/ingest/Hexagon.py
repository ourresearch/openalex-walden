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
# #2102): open at the landing page, no PDF link. Hexagon's doi field (empty so far) is kept in hx_doi, not used as an id,
# until we know a depositor cannot set it: a DOI binds on its own, with no title check.
#
# One odd paper never stops the run (oxjob #2989, 31 Dec 2026: one 410 had stopped the whole harvest). A record we can't
# shape (a required field missing, an unknown status, an identifier of another form, a date that does not parse) is set
# aside, and its stored row, if any, stays; the result line names it ('FLAG').
# Fails before writing anything when the API's shape changes (more than 25 records set aside, a licence changed on more
# than 5% of the stored papers that carry it), when the walk reads fewer papers than the catalogue's total, when none of
# three papers has both its landing page and its PDF answering, when more than max_new papers a day since the last write
# are new, when more than delete_cap stored papers are missing from the list, or when Hexagon gives no clear answer on
# more than 5 of those. A paper missing from the list is deleted only when Hexagon's own per-paper endpoint
# (GET /api/v1/works/<id>) answers 404 or 410 (410 Gone: a removed record; oxjob #2989, 31 Dec 2026); CDC carries the
# delete. With no clear answer its row stays, the result line names it, and the next run asks again.
# New papers with a licence label we don't know never stop the run (oxjob #3837: 'HEX 1.0' stopped four nights): they are
# stored with no licence and the run's result line names the label ('FLAG').
#
# Revert, in this order: pause jobs/hexagon.yaml and let a running harvest finish; DELETE FROM openalex.repo.hexagon_parsed;
# let a Repo pipeline update carry the deletes into repo_works (repo_works_hexagon must still be deployed); let the next
# End 2 End drop the locations and the works minted only for them, and check them on the API; only then revert the walden
# commits (Repo.py flow, this job) and delete the registry endpoint 'hexagon', then its source.

import json
import time

import pyspark.sql.functions as F
import requests

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("target", "openalex.repo.hexagon_parsed")  # a rehearsal can write a copy (e.g. openalex.oxlane.*)
dbutils.widgets.dropdown("dry_run", "false", ["false", "true"])  # true: harvest and shape, write nothing
TARGET = dbutils.widgets.get("target")
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
dbutils.widgets.text("delete_cap", "25")  # more papers gone from the list than this in one run reads as an API fault
dbutils.widgets.text("max_new", "2000")  # more new papers a day since the last write (about 1,000 in Dec 2026): stop
DELETE_CAP = int(dbutils.widgets.get("delete_cap"))
MAX_NEW = int(dbutils.widgets.get("max_new"))

# COMMAND ----------

# --- hexagon rows block (oxjob #2989): start. Plain Python, no Spark: tests/test_hexagon_rows.py runs it.
import re as _re

API = "https://hexagonmath.org/api/v1/works"
SITE = "https://hexagonmath.org"
USER_AGENT = "OpenAlex (https://openalex.org; daily harvest of Hexagon's public works API; team@ourresearch.org)"
REQUIRED = ("identifier", "title", "status", "createdAt", "publishedAt", "versionNumber", "license", "authors")
STATUSES = ("published", "withdrawn")
IDENTIFIER = _re.compile(r"^\d{4}\.\d{4,6}$")
ORCID = _re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")
# arXiv's two id forms; a version suffix is dropped (arXiv's own records carry the bare id)
ARXIV = _re.compile(r"^(?:arxiv:)?((?:\d{4}\.\d{4,5})|(?:[a-z][a-z.-]*/\d{7}))(?:v\d+)?$", _re.I)


# Hexagon's own licences: the author lets Hexagon distribute the paper, and readers get no right to reuse it. As for arXiv's
# default licence (oxjob #2066), no licence is served; hx_license keeps the label. Read 21 Dec 2026 at
# https://hexagonmath.org/licenses/nonexclusive-distrib/1.0/ and .../nonexclusive-distrib-no-ai-training/1.0/ (the second
# also refuses anyone the use of the paper to train AI models).
NO_OPEN_LICENCE = ("HEX 1.0", "HEX NOAI 1.0")


MAX_SET_ASIDE = 25  # more records than this that we can't shape: the API changed, not a few odd papers
MAX_UNCLEAR = 5  # more missing papers than this with no clear answer: an outage


class ShapeError(Exception):
    """Hexagon's API answered in a shape this notebook does not know: stop before writing anything (from
    hexagon_row, for one record: shape_rows sets that record aside)."""


def licence(value):
    """Hexagon's licence label ('CC BY 4.0', 'CC BY-SA 4.0', 'CC0 1.0') -> the repository vocabulary
    (cc-by, cc-by-sa, public-domain: Repo.py's cc_licence_from_text maps CC0 to public-domain), else None. The whole label
    must read as a Creative Commons one: a part we can't read could be a restriction ('CC BY–NC 4.0' is not cc-by)."""
    t = _re.sub(r"\s+", " ", (value or "").strip().upper())
    if not t:
        return None
    if _re.match(r"^CC(?:0|[ -]ZERO)(?: \d\.\d)?$", t):
        return "public-domain"
    m = _re.match(r"^CC[ -]BY((?:[ -](?:NC|ND|SA))*)(?: \d\.\d)?$", t)
    if not m:
        return None
    parts = set(_re.findall(r"NC|ND|SA", m.group(1)))
    return "-".join(["cc", "by"] + [p.lower() for p in ("NC", "ND", "SA") if p in parts])


def unknown_licences(rows):
    """{label: papers} for the licence labels we have no rule for."""
    out = {}
    for row in rows:
        label = " ".join((row["hx_license"] or "").upper().split())
        if label and not row["license"] and label not in NO_OPEN_LICENCE:
            out[label] = out.get(label, 0) + 1
    return out


def check_licences_kept(rows, stored):
    """stored: {native_id: licence} for the stored papers that have one. Raises ShapeError when a licence would change on
    more than 5% of the papers that carry it (and more than 10): Hexagon changed how it writes its licences, or lost them.
    Counted per licence, so a new form of a rare label shows too."""
    papers, changed = {}, {}
    for old in stored.values():
        papers[old] = papers.get(old, 0) + 1
    for r in rows:
        old = stored.get(r["native_id"])
        if old and r["license"] != old:
            changed.setdefault(old, []).append((r["native_id"], r["hx_license"]))
    for old, ids in changed.items():
        if len(ids) > max(10, 0.05 * papers[old]):
            raise ShapeError(f"the licence of {len(ids):,} of {papers[old]:,} {old} papers would change, e.g. {ids[:5]}: did "
                             "Hexagon change its licence labels? Nothing written")


def day(value):
    """Hexagon's timestamp ('2026-11-23T22:24:42.181Z', or '2026-12-05 18:16:42' with no zone: UTC) -> its UTC day."""
    import datetime as _dt
    v = (value or "").strip()
    if not v:
        return None
    try:
        t = _dt.datetime.fromisoformat(v.replace("Z", "+00:00").replace(" ", "T", 1))
    except ValueError:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=_dt.timezone.utc)
    return t.astimezone(_dt.timezone.utc).date().isoformat()


def author(a):
    name = " ".join((a.get("name") or "").split())
    if not name:
        return None
    orcid = _re.sub(r"^HTTPS?://(?:WWW\.)?ORCID\.ORG/", "", (a.get("orcid") or "").strip().upper()).rstrip("/")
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
    if not isinstance(r["authors"], list) or not isinstance(r.get("tools") or [], list):
        raise ShapeError(f"{ident}: authors or tools is not a list")
    withdrawn = r["status"] == "withdrawn"
    ids = [{"id": ident, "namespace": "hexagon", "relationship": "self"}]
    m = ARXIV.match((r.get("arxivId") or "").strip())
    if m:  # checked against arXiv's own record before it is kept (the cell after this block)
        ids.append({"id": f"arXiv:{m.group(1).lower()}", "namespace": "arxiv", "relationship": None})
    # Hexagon's doi (none yet; it plans to mint them) stays in hx_doi until we know its prefix and that the depositor cannot
    # set it: a DOI binds by itself, with no title check. The record keys on native_id, so a DOI added later joins this work.
    published = day(r["publishedAt"])
    if not published:
        raise ShapeError(f"{ident}: publishedAt {r['publishedAt']!r} is not a timestamp")
    urls = [{"url": f"{SITE}/{ident}", "content_type": "html"}]
    if not withdrawn:
        urls.append({"url": f"{SITE}/pdf/{ident}", "content_type": "pdf"})
    abstract = (r.get("abstract") or "").strip() or None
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
        "published_date": published,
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
        "is_oa": True,  # free to read on Hexagon; a withdrawn paper's page stays up and /pdf/<id> still serves it
        "endpoint_id": "hexagon",
        # Hexagon's own fields: kept, not published (Repo.py leaves hx_* behind)
        "hx_identifier": ident,
        "hx_version": int(r["versionNumber"]) if isinstance(r["versionNumber"], (int, float)) else None,
        "hx_status": r["status"],
        "hx_license": r["license"],
        "hx_subject": r.get("subject"),
        "hx_cross_list_subjects": list(r.get("crossListSubjects") or []),
        "hx_msc_codes": list(r.get("mscCodes") or []),
        "hx_tags": list(r.get("tags") or []),
        "hx_authorship_mode": r.get("authorshipMode"),
        "hx_human_understanding": r.get("humanUnderstanding"),
        "hx_tools": [{k: (None if t.get(k) is None else str(t.get(k))) for k in ("provider", "name", "version")}
                     for t in (r.get("tools") or [])],
        "hx_contributor_kinds": [a.get("contributorKind") for a in r["authors"]],
        "hx_published_at": r["publishedAt"],
        "hx_created_at": r["createdAt"],
        "hx_version_created_at": r.get("versionCreatedAt"),
        "hx_comments": r.get("comments"),
        "hx_page_count": int(r["pageCount"]) if isinstance(r.get("pageCount"), (int, float)) else None,
        "hx_arxiv_id": r.get("arxivId"),
        "hx_doi": r.get("doi"),
    }


def _fold(t):
    """Lower case, accents folded, a Greek letter spelled out as TeX names it ('\u03c9' and '\\omega' both give 'omega', so
    a title on \\alpha and one on \\beta still differ), '\u00d7' as 'x'; other non-ASCII characters dropped."""
    import unicodedata
    out = []
    for ch in unicodedata.normalize("NFKD", (t or "").lower()):
        if ch.isascii():
            out.append(ch)
        elif ch == "\u00d7":
            out.append("x")
        elif unicodedata.name(ch, "").startswith("GREEK"):
            out.append(" " + unicodedata.name(ch).split()[-1].lower() + " ")
    return "".join(out)


def title_key(t):
    """A title reduced for comparison: _fold, then only ASCII letters and digits."""
    return _re.sub(r"[^a-z0-9]", "", _fold(t))


def part_marks(t):
    """What tells a sequel or another edition from the paper itself: 'part <n>', a roman numeral that ends the title, a
    year. Not every number: TeX and Unicode write exponents and bounds differently ('RP$^2$' / 'RP2', '$d\\ge2$' / 'd \u2265 2')."""
    f = _re.sub(r"[^a-z0-9]+", " ", _fold(t)).strip()
    marks = {"part " + m for m in _re.findall(r"\bpart ([ivx]+|\d+)\b", f)}
    marks |= {"end " + m for m in _re.findall(r"\b([ivx]{1,4})$", f)}
    return marks | set(_re.findall(r"\b(1[5-9]\d\d|20\d\d)\b", f))


def name_words(names):
    """Name words of 3+ letters across a byline, accents folded: ['Kominers, Scott D.'] -> {'kominers', 'scott'}."""
    import unicodedata
    out = set()
    for n in names or []:
        n = unicodedata.normalize("NFKD", n or "").encode("ascii", "ignore").decode().lower()
        out |= {w for w in _re.split(r"[^a-z]+", n) if len(w) >= 3}
    return out


def same_paper(title_a, names_a, title_b, names_b):
    """Hexagon's record and arXiv's record are one paper: near-identical titles (TeX against Unicode, '3\u00d73' / '3x3')
    AND a shared author name. On the 39 Hexagon records naming an arXiv id (5 Dec 2026), 37 pass; the 2 that name another
    paper fail (hexagon 2610.00612 'Equality of the Jellium and the Uniform Electron Gas Energies' against arXiv 2603.21200
    'The non-uniform electron gas'). A sequel, note or formalization of the arXiv paper ('... II', 'A note on ...') fails
    the title tests and goes to the location matcher instead of binding by id."""
    import difflib
    ka, kb = title_key(title_a), title_key(title_b)
    if not ka or not kb or not (name_words(names_a) & name_words(names_b)):
        return False
    if ka != kb and (ka in kb or kb in ka):
        return False  # one title is the other plus words: 'A note on ...', '... II', or a dropped subtitle (matcher's call)
    if part_marks(title_a) != part_marks(title_b):
        return False  # 'Part I' against 'Part II', '... I' against '... II', '2024' against '2025'
    return difflib.SequenceMatcher(None, ka, kb).ratio() >= 0.9


def latest(records):
    """One record per identifier, the highest versionNumber (a repeat at the same version keeps the first read)."""
    best = {}
    for r in records:
        k = r.get("identifier")
        if k not in best or (r.get("versionNumber") or 0) > (best[k].get("versionNumber") or 0):
            best[k] = r
    return list(best.values())


def shape_rows(records):
    """The walk's records -> ({native_id: row}, {identifier: reason}): a record hexagon_row can't shape is set aside, so
    one odd paper never stops the harvest. Raises ShapeError on more than MAX_SET_ASIDE of them, or no rows."""
    rows, set_aside = {}, {}
    for r in latest(records):
        try:
            row = hexagon_row(r)
            rows[row["native_id"]] = row
        except Exception as e:
            reason = str(e) if isinstance(e, ShapeError) else f"{type(e).__name__}: {e}"
            set_aside[str(r.get("identifier")).strip()] = reason[:200]
    if len(set_aside) > MAX_SET_ASIDE or not rows:
        raise ShapeError(f"{len(set_aside):,} records could not be shaped and {len(rows):,} could, e.g. "
                         f"{list(set_aside.values())[:5]}: did Hexagon change its API? Nothing written")
    return rows, set_aside


def check_pages(ask, identifiers):
    """The landing page and PDF are built from the identifier, not read from the record: raises ShapeError unless one of
    these papers has both answering. ask(url) -> (HTTP status, content type); an exception counts as a bad answer."""
    bad = []
    for ident in identifiers:
        for url, kind in ((f"{SITE}/{ident}", "text/html"), (f"{SITE}/pdf/{ident}", "application/pdf")):
            try:
                status, content_type = ask(url)
            except Exception as e:
                status, content_type = type(e).__name__, e
            if status != 200 or kind not in (content_type or ""):
                bad.append(f"{url} answered {status} {content_type}")
                break
        else:
            return
    raise ShapeError(f"{'; '.join(bad) or 'no published paper to check'}: did Hexagon move its pages?")


def new_cap(max_new, seconds):
    """(cap on new papers, days): max_new for each day since the last write, to the nearest day (a nightly run is a few
    minutes over or under 24 hours), so missed nights don't make every later one fail."""
    days = max(1, round((seconds or 0) / 86400))
    return max_new * days, days


def confirm_removed(ask, gone, tries=3, pause=10):
    """Missing from the list is not proof of removal (a paging fault looks the same): ask Hexagon for each paper.
    ask(identifier) -> HTTP status, may raise. Returns (removed, unclear): 404 or 410 = removed; 200 = still there, in
    neither; anything else is tried again, then unclear as {native_id: last answer}: its row stays and the next run asks
    again. Raises ShapeError on more than MAX_UNCLEAR unclear papers."""
    removed, unclear = [], {}
    for nid in gone:
        for attempt in range(tries):
            if attempt:
                time.sleep(pause)
            try:
                answer = ask(nid.split(":", 1)[1])
            except Exception as e:
                answer = f"{type(e).__name__}: {e}"[:200]
            if answer in (200, 404, 410):
                break
        if answer in (404, 410):
            removed.append(nid)
        elif answer != 200:
            unclear[nid] = answer
        if len(unclear) > MAX_UNCLEAR:  # at once: in an outage every further paper costs its timeouts
            raise ShapeError(f"no clear answer on whether {len(unclear)} papers were removed ({unclear}): an outage? "
                             "Nothing written")
    return removed, unclear


def fetch_all(get, pause=0.5, limit=100, max_pages=5000, slack=5):
    """Walk GET /api/v1/works newest first. get(url, params) -> parsed JSON. Returns (records, total), total as page 1
    gave it: a paper published mid-walk lands above the cursor and raises later pages' totals, not what the walk can
    read. Raises ShapeError on a page without its works list or page block, a cursor seen before, has_more with no
    cursor, or a walk that reads more than `slack` fewer distinct papers than page 1's total."""
    records, cursor, total, seen = [], None, None, set()
    for _ in range(max_pages):
        params = {"limit": limit}
        if cursor:
            params["cursor"] = cursor
        page = get(API, params)
        if not isinstance(page.get("works"), list) or not isinstance(page.get("page"), dict):
            raise ShapeError(f"a works page without 'works' / 'page': keys {sorted(page)}")
        records.extend(page["works"])
        if total is None:
            total = page["page"].get("total")
        if not page["page"].get("has_more"):
            break
        cursor = page["page"].get("next_cursor")
        if not cursor or cursor in seen:
            raise ShapeError(f"has_more with no new cursor ({cursor!r}) after {len(records):,} records")
        seen.add(cursor)
        time.sleep(pause)
    else:
        raise ShapeError(f"still more pages after {max_pages}")
    distinct = len({r.get("identifier") for r in records})
    if not isinstance(total, int) or distinct < total - slack:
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
rows, set_aside = shape_rows(records)
print(f"read {len(records):,} records, {len(rows):,} papers; Hexagon says {total:,}")
print(f"{len(set_aside):,} records set aside, not shaped: {set_aside}")
unknown = unknown_licences(rows.values())
print(f"licence labels we have no rule for (stored without a licence): {unknown}")
if spark.catalog.tableExists(TARGET):
    check_licences_kept(rows.values(), {r.native_id: r.license for r in spark.sql(
        f"SELECT native_id, license FROM {TARGET} WHERE license IS NOT NULL").collect()})


def ask_page(url):
    with session.get(url, timeout=60, stream=True) as resp:
        return resp.status_code, resp.headers.get("content-type")


check_pages(ask_page, [row["hx_identifier"] for row in rows.values() if row["hx_status"] == "published"][:3])

# An arXiv id binds the record to that arXiv paper's work, so it is kept only when arXiv's own record (repo_works,
# native_id 'oai:arXiv.org:<id>') has the same title and shares an author: a depositor sometimes gives the arXiv id of a
# related paper (2 of 39 on 5 Dec 2026). Not yet harvested from arXiv: left out today, and taken on a later day's read once
# arXiv's record is in (until then the location matcher can still bind the two). The id list is short (39 in Dec 2026);
# past a few thousand, join a DataFrame of ids instead of an IN list.
claimed = {row["native_id"]: i["id"].split(":", 1)[1] for row in rows.values() for i in row["ids"] if i["namespace"] == "arxiv"}
arxiv_titles = {}
if claimed:
    _in = ", ".join(f"'oai:arXiv.org:{a}'" for a in sorted(set(claimed.values())))
    arxiv_titles = {r.native_id.split(":", 2)[2]: (r.title, r.names) for r in spark.sql(f"""
        SELECT native_id, max_by(title, updated_date) AS title,
               max_by(transform(authors, a -> concat_ws(' ', a.given, a.family, a.name)), updated_date) AS names
        FROM openalex.repo.repo_works WHERE native_id IN ({_in}) GROUP BY 1""").collect()}
dropped = []
for nid, a in claimed.items():
    arx_title, arx_names = arxiv_titles.get(a, (None, []))
    if not same_paper(rows[nid]["title"], [x["name"] for x in rows[nid]["authors"]], arx_title, arx_names):
        rows[nid]["ids"] = [i for i in rows[nid]["ids"] if i["namespace"] != "arxiv"]
        dropped.append((nid, a, "not harvested" if a not in arxiv_titles else arx_title[:80]))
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
stored = spark.table(TARGET).count()
new = spark.sql(f"SELECT count(*) FROM hexagon_new WHERE native_id NOT IN (SELECT native_id FROM {TARGET})").first()[0]
print(f"{new:,} new papers (stored before this run: {stored:,})")
cap, days = new_cap(MAX_NEW, spark.sql(
    f"SELECT unix_timestamp(current_timestamp()) - unix_timestamp(max(ingested_at)) FROM {TARGET}").first()[0])
if stored and new > cap:
    raise ShapeError(f"{new:,} new papers in one run (cap {cap:,}: max_new {MAX_NEW} x {days} days since the last "
                     "write): a flood or an API fault? Nothing written")
gone = [g.native_id for g in spark.sql(
    f"SELECT native_id FROM {TARGET} WHERE native_id NOT IN (SELECT native_id FROM hexagon_new)").collect()
    if g.native_id.split(":", 1)[1] not in set_aside]  # set aside = still listed: its stored row stays
print(f"{len(gone):,} stored papers missing from Hexagon's list: {gone[:50]}")
if len(gone) > DELETE_CAP:
    raise ShapeError(f"{len(gone)} papers missing from the list at once (delete_cap {DELETE_CAP}): an API fault? Nothing written")
removed, unclear = confirm_removed(lambda ident: session.get(f"{API}/{ident}", timeout=60).status_code, gone)
print(f"{len(removed):,} confirmed removed (404 or 410), to delete: {removed}; no clear answer, kept: {unclear}")
_removed_sql = ", ".join(f"'{n}'" for n in removed) or "NULL"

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
WHEN NOT MATCHED BY SOURCE AND t.native_id IN ({_removed_sql}) THEN DELETE
""")
display(spark.sql(f"""SELECT hx_status, count(*) n, max(updated_date) last_change, count(abstract) with_abstract,
  count_if(exists(ids, x -> x.namespace = 'arxiv')) with_arxiv FROM {TARGET} GROUP BY 1"""))
display(spark.sql(f"DESCRIBE HISTORY {TARGET} LIMIT 1").select("version", "timestamp", "operationMetrics"))

# COMMAND ----------

# The run's result, one line: `databricks jobs get-run-output` shows it, prints are not kept there.
flags = [f"; FLAG: {what}: {found}" for what, found in (
    ("licence labels we have no rule for, stored without a licence", unknown),
    ("records we could not shape, set aside", set_aside),
    ("papers missing from the list with no clear answer on removal, kept", unclear)) if found]
dbutils.notebook.exit(f"{len(rows):,} papers read, {new:,} new, {len(removed):,} removed" + "".join(flags))
