"""The one rank table for grant sources (Kyle + Rohan, 19 Nov 2026). Rank 1 is the highest. A higher rank overwrites a lower one.

  1  funder's own data   a loader that reads the funder's own grant list, for that funder's grants only
  2  grant DOI           a grant registered with a DOI, Crossref and DataCite equal
  3  aggregator          somebody else's collection of many funders' grants (USAspending, IATI, ...)
  4  mention-only grant  a grant we know only from a paper's funding note (was "shell")

Before this file the rule was spread over magic numbers in `openalex_awards_raw.priority` (0 to 703 on 19 Nov 2026):
0 = mention-only, 1 = grant DOI, 3 and up = a loader, and among loaders the HIGHER number won (flipped from lower-wins on
2026-06-20, #500), so an aggregator at 703 beat a funder's own feed at 3. The number said nothing about whose data it was.

The old number stays in the `priority` column and is used only as the order inside one rank (higher first), so no election
inside a rank changes with this file. Do not read meaning into it; do not add new numbers. New sources get a rank here.
This file is the only place in the grant builder that reads the old number: every other file asks it (rank_sql, is_grant_doi_sql,
is_loader_sql, is_direct_sql, namespace_sql). test_award_source_rank.py fails if a `priority>=3` or `priority=1` comes back elsewhere.

Legacy Gateway to Research publication records (`gtr_awards`, not in raw) are given rank 3 with old number -1 in
build_awards.py. That keeps them exactly where they were: below every loader, grant DOI and aggregator, above mention-only.

Own-funder rule (on from 4 Dec 2026; Kyle 19 Nov, cos-1203): rank 1 is "the funder's own data for that funder". Every source in
the Awards job's sources.csv is registered, with the funders it OWNS: its one funder when sources.csv lists one, else what
owners/source_owners.csv declares for it ('all', 'none', or a list): a portal that only gathers other funders' grants owns none
(GrantConnect, SweCRIS). A registered source's row for a funder it doesn't own is rank 3, an aggregator's. A multi-funder source
missing from the declarations owns all its funders (as before) and is counted (source_owners_undeclared); a test fails on it.
Sources outside sources.csv (36 hand-run loaders, 691,608 rows on 4 Dec) and the UNDECIDED ones stay unregistered: rank 1, as
before. A run's extra input `source_owners` (provenance, funder_id) replaces the files' relation, for a dev run.

What a higher rank wins, and what the merged grant keeps (the funder's own record against its own grant DOIs): registry_twin.py.
"""
import csv
import re
from pathlib import Path

NAMES = {1: "funder's own data", 2: "grant DOI", 3: "aggregator", 4: "mention-only grant"}
HIGHEST, LOWEST = 1, 4

GRANT_DOI = {"crossref_work": "crossref_grant", "datacite": "datacite_award"}   # grant-DOI provenance -> its NATIVE key namespace
# A loader whose own grant reference names the grant whatever funder it is filed under: (provenance, old number) -> NATIVE key
# namespace; the record id is the reference, trimmed and lower case. A funder correction then keeps the grant's id instead of
# opening a new grant. GtR projects (2 Dec 2026, oxjob #2014: UKRI-wide programmes move from a council to UKRI, GCRF or the
# Newton Fund): 162,679 references, one award each. Not GtR's paper-built slice (old number 3): 21 of its references sit on
# another award. 'gtr' is the legacy GtR adapter's namespace.
NATIVE_LOADERS = {("gateway_to_research", 30): "gtr_project"}
# Somebody else's collection: (how to match the provenance, text, why). Reviewed list: add a row, with the reason, to add one.
AGGREGATORS = (
    ("prefix", "usaspending", "USAspending bulk downloads, all agencies"),
    ("prefix", "iati_", "IATI registry, generic ingester"),
    ("suffix", "_iati", "IATI registry, one publisher"),
    ("exact", "hhs_taggs", "HHS TAGGS, department-wide"),
    ("prefix", "openaire_", "OpenAIRE copy of a funder's grants"),
    ("prefix", "dimensions_", "Dimensions copy of a funder's grants"),
    # 360Giving files (Kyle, 15 Dec 2026): a grant registered at Europe PMC, Crossref or DataCite comes first, because funders
    # keep those current and correct them there.
    ("suffix", "_360giving", "a 360Giving file"),
    ("exact", "garfield_weston_foundation", "a 360Giving file"),
    ("exact", "lloyds_register_foundation", "a 360Giving file"),
    ("exact", "potter_foundation_grants", "a 360Giving file"),
    ("exact", "wolfson_foundation", "a 360Giving file"),
)
# A source that, for one funder, gives way to a fuller list of the same grants (rank 3 for that funder only): another
# funder's copy, or the funder's own shorter list. (how to match the provenance, text, funder_id, why).
COPIES_FOR_FUNDER = (
    ("exact", "gateway_to_research", 4320335087,
     "Innovate UK's grants: GtR holds a copy, Innovate UK's own list (innovate_uk) wins (Rohan 23 Nov: 32,283 grants)"),
    ("exact", "ncn_ranking_lists", 4320322511,
     "NCN's ranking lists (call results: title, lead, amount, made-up ids): where a project is also in Poland's POLON registry "
     "(polon_ncn: number, summary, dates) and the two are one grant (title_lead_twin.py), the registry record wins (oxjob #2014)"),
    ("exact", "bdns_aei", 4320335598,
     "AEI's grants in Spain's subsidy database (payment codes, the call's legal name as title): where one is also in AEI's own list "
     "(aei_finder) and the two are one grant (feed_twin.py), AEI's record wins (oxjob #3301)"),
    # FRQ's lists by sector, each under the funder id its loader writes (all FRQ since Nov 2026): a programme name as title, no
    # dates, and the largest yearly payment as amount. FRQ's own grant DOIs carry the title, the dates and the whole amount
    # (15 Dec 2026, against FRQ's directory: the DOI's amount right on 168 of 176 grants, the list's on 43; oxjob #2488).
    ("exact", "frqs", 4320334618, "FRQ's health list: where FRQ registered a DOI for the grant, the DOI's record wins"),
    ("exact", "frqsc", 4320332645, "FRQ's society and culture list: where FRQ registered a DOI for the grant, the DOI's record wins"),
    ("exact", "frqnt", 4320334841, "FRQ's nature and technology list: where FRQ registered a DOI for the grant, the DOI's record wins"),
    ("exact", "europepmc_grants", 4320334629,
     "BBSRC's list at Europe PMC reaches back before 2006, where Gateway to Research starts; UKRI's own record (gateway_to_research) "
     "has the dates and wins where both hold the grant (oxjob #3524: 4,169 of 12,349)"),
    ("exact", "europepmc_grants", 4320334626,
     "the MRC's list at Europe PMC, the same way: 7,771 of its 13,422 grants are also in Gateway to Research, whose record wins"),
    ("exact", "europepmc_grants", 4320319990,
     "NIHR's list at Europe PMC keeps the dates and amounts a grant was registered with; NIHR's open data (nihr) is updated and wins. "
     "Where the two differ, NIHR's site agreed with our copy every time (16 Dec 2026: 1,024 end dates, 1,897 amounts; oxjob #3524)"),
)
# Rows of a funder's own list whose number a spreadsheet read as a date: copies of the grant with the right number, which feed_twin.py
# pairs. From the night after the redirect both rows sit on one grant, and this one must not give it its number back.
# (provenance, funder_id, SQL LIKE pattern of the number, why).
DATE_NUMBERS = (
    ("nihr", 4320319990, "__/__/____", "15/01/2019 is the trial 15/01/19: 131 of 10,763 rows, none of another kind (oxjob #3524)"),
)
# europepmc_grants (the grant lists funders register with Europe PMC) is rank 1 for every other funder: it puts its own list there and
# corrects it there (Kyle, 15 Dec 2026).
# Not decided (19 Nov), left at rank 1 until Rohan or Kyle says otherwise; the dev run measures what moving each to rank 3 changes:
UNDECIDED = (
    ("exact", "agaur_raisc_socrata", "the RAISC portal"),
)


def _old(x):
    return f"{x}.priority" if x else "priority"


def _prov(x):
    return f"{x}.provenance" if x else "provenance"


def is_grant_doi_sql(x="x"):
    """A grant-DOI record: the Crossref grant and DataCite award slices of raw (old number 1)."""
    return f"({_old(x)}=1 AND {_prov(x)} IN ({','.join(repr(p) for p in GRANT_DOI)}))"


def is_loader_sql(x="x"):
    """A row a grant loader wrote (old numbers 3 and up): the funder's own data, or an aggregator's."""
    return f"{_old(x)}>=3"


def is_direct_sql(x="x"):
    """Ranks 1 to 3: a record of the grant itself, not a mention of it in a paper."""
    return f"({is_loader_sql(x)} OR {is_grant_doi_sql(x)})"


def _ref(x):
    return f"{x}.funder_award_id" if x else "funder_award_id"


def _native_loader_sql(x, p, n):
    return f"({_prov(x)}='{p}' AND {_old(x)}={n} AND nullif(trim({_ref(x)}),'') IS NOT NULL)"


def namespace_sql(x="x"):
    """The NATIVE key namespace: a grant-DOI record's (its DOI is the key), a native loader's (its reference is), else NULL."""
    whens = " ".join(f"WHEN {_prov(x)}='{p}' THEN '{ns}'" for p, ns in GRANT_DOI.items())
    loaders = " ".join(f"WHEN {_native_loader_sql(x, p, n)} THEN '{ns}'" for (p, n), ns in NATIVE_LOADERS.items())
    return f"CASE WHEN {is_grant_doi_sql(x)} THEN CASE {whens} END {loaders} END"


def native_id_sql(x, doi_sql):
    """The NATIVE key's record id, beside namespace_sql: a grant-DOI record's normalized DOI (doi_sql), a native loader's
    reference (trimmed, lower case), else NULL."""
    loaders = " ".join(f"WHEN {_native_loader_sql(x, p, n)} THEN lower(trim({_ref(x)}))" for (p, n) in NATIVE_LOADERS)
    return f"CASE WHEN {is_grant_doi_sql(x)} THEN {doi_sql} {loaders} END"


def rank(provenance, legacy_priority, funder_id=None, owners=None, number=None):
    """Python twin of rank_sql, for tests and for reading. owners: {provenance: set(funder_id)} or None."""
    if legacy_priority is None:
        return None
    if legacy_priority == 1 and provenance in GRANT_DOI:
        return 2
    if legacy_priority < 3:
        return 4
    if any(_is(provenance or "", kind, text) for kind, text, _ in AGGREGATORS):
        return 3
    if any(_is(provenance or "", kind, text) and funder_id == fid for kind, text, fid, _ in COPIES_FOR_FUNDER):
        return 3
    if any(provenance == p and funder_id == fid and re.fullmatch(like.replace("_", "."), (number or "").strip()) for p, fid, like, _ in DATE_NUMBERS):
        return 3
    if owners and provenance in owners and funder_id not in owners[provenance]:
        return 3
    return 1


def _is(value, kind, text):
    return {"prefix": value.startswith(text), "suffix": value.endswith(text), "exact": value == text}[kind]


def _is_sql(col, kind, text):
    n = len(text)
    return {"prefix": f"substr({col},1,{n})='{text}'", "suffix": f"right({col},{n})='{text}'", "exact": f"{col}='{text}'"}[kind]


def matches_sql(col, rows):
    """SQL that is true when `col` matches one of (kind, text, why) rows, e.g. AGGREGATORS or UNDECIDED."""
    return "(" + " OR ".join(_is_sql(col, kind, text) for kind, text, _ in rows) + ")"


def rank_sql(x="x", not_own=None):
    """SQL for the rank of a raw awards row aliased `x`. not_own: a boolean SQL expression that is true when the row's
    source is registered for other funders only (see owner_join_sql); leave None when there is no owner list."""
    own = f" WHEN {not_own} THEN 3" if not_own else ""
    # a row with no number has no rank (NULL): its observation then fails INVALID_OBSERVATION (is_direct NULL), as on main
    return (f"CASE WHEN {_old(x)} IS NULL THEN NULL WHEN {is_grant_doi_sql(x)} THEN 2"
            f" WHEN NOT {is_loader_sql(x)} THEN 4"
            f" WHEN {matches_sql(_prov(x), AGGREGATORS)} OR {copies_sql(x)} THEN 3{own} ELSE 1 END")


def copies_sql(x="x"):
    """True for a row of a COPIES_FOR_FUNDER source written for that funder, or one with a DATE_NUMBERS number."""
    return "(" + " OR ".join([f"({_is_sql(_prov(x), kind, text)} AND {x}.funder_id={int(fid)})" for kind, text, fid, _ in COPIES_FOR_FUNDER]
                             + [f"({_prov(x)}='{p}' AND {x}.funder_id={int(fid)} AND trim({_ref(x)}) LIKE '{like}')" for p, fid, like, _ in DATE_NUMBERS]) + ")"


def misread_sql(prov, number):
    """True for a row of a funder's own list whose number a spreadsheet read as a date (DATE_NUMBERS): the rest of the row is right."""
    return "(" + " OR ".join(f"({prov}='{p}' AND trim({number}) LIKE '{like}')" for p, _, like, _ in DATE_NUMBERS) + ")"


def owner_join_sql(x="x", owners="source_owners_v"):
    """(joins, not_own) for the own-funder rule: a source with registered funders that writes a row for another funder."""
    joins = (f" LEFT JOIN (SELECT DISTINCT provenance own_source FROM {owners}) so ON so.own_source={x}.provenance"
             f" LEFT JOIN (SELECT DISTINCT provenance own_source,funder_id own_funder FROM {owners}) sf"
             f" ON sf.own_source={x}.provenance AND sf.own_funder={x}.funder_id")
    return joins, "so.own_source IS NOT NULL AND sf.own_funder IS NULL"


PACKAGE = Path(__file__).resolve().parents[1]          # nightly_grants/, beside the Awards job's sources.csv
SOURCES_CSV = PACKAGE.parent / "sources.csv"
OWNERS_CSV = PACKAGE / "owners" / "source_owners.csv"


def _funder_ids(cell):
    return [int(f.strip().lstrip("F")) for f in (cell or "").split("|") if f.strip()]


def owner_declarations(path=OWNERS_CSV):
    """{source: 'all' | 'none' | [funder_id, ...]} from owners/source_owners.csv."""
    out = {}
    for row in csv.DictReader(open(path, newline="", encoding="utf-8")):
        v = row["owners"].strip()
        out[row["source"].strip()] = v if v in ("all", "none") else _funder_ids(v)
    return out


def source_owners(package_root=None):
    """({provenance: set(owned funder_id)}, [undeclared multi-funder sources]) for every registered source (see the docstring).
    package_root: the run's nightly_grants folder (config["package_root"]); default this file's package."""
    root = Path(package_root) if package_root else PACKAGE
    declared, owners, undeclared = owner_declarations(root / "owners" / "source_owners.csv"), {}, []
    for row in csv.DictReader(open(root.parent / "sources.csv", newline="", encoding="utf-8")):
        source, listed = row["source"].strip(), _funder_ids(row["funder_ids"])
        if any(_is(source, kind, text) for kind, text, _ in UNDECIDED):
            continue
        d = declared.get(source, "all")
        if source not in declared and len(listed) > 1:
            undeclared.append(source)
        owners[source] = set(listed) if d == "all" else set() if d == "none" else set(d) & set(listed)
    return owners, undeclared


def owners_relation_sql(owners):
    """An inline relation (provenance, funder_id) for owner_join_sql: one row per owned funder, and (source, NULL) for a
    registered source that owns none."""
    rows = [f"('{s}',CAST({f} AS BIGINT))" for s, fs in sorted(owners.items()) for f in sorted(fs)]
    rows += [f"('{s}',CAST(NULL AS BIGINT))" for s, fs in sorted(owners.items()) if not fs]
    return f"(SELECT * FROM VALUES {','.join(rows)} AS t(provenance,funder_id)) source_owners"


def order_sql(a=""):
    """ORDER BY head for every election: best rank first, then the old number inside the rank."""
    a = a + "." if a else ""
    return f"{a}source_rank,{a}priority DESC"
