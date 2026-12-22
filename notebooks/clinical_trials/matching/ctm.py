"""Clinical trials matching (oxjob #3260): the job's helpers.

Matches what a trial registration prints to OpenAlex entities: sponsors, collaborators and sites to institutions,
officials to authors (authorship-shaped), grant numbers to awards, and who paid to funders. Copied from Awards:
`notebooks/awards/investigator_authors/` (people -> routes -> decide -> tripwires -> one MERGE) and Nightly Grants'
recipient matcher (`nightly_grants/lib/award_recipient_orgs.py`: stored matcher answers, unique match, country guard).

run_sql_file fills __KEY__ pins from the job's parameters and runs one statement at a time (split on a line holding
only `;`); a pin left unfilled stops the run.

Every object the served tables carry is shaped by the schema contract (contract_fields.json, a copy of #3244's
contract/fields.json): `struct_type` and `struct_expr` read the children of a contract path and fail loudly when the
contract names a field this job has no source for, so a schema change is a new copy of the contract plus, at most, one
line in a SOURCES map below.
"""
import datetime as dt
import json
import re
import time
import unicodedata
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONTRACT = HERE / "contract_fields.json"

# The job's parameters (YAML). prefix: every work table is <prefix><name>; out: the served tables are <out><type>;
# source: the silver registrations table; types_on: the match types served (each its own switch, #3255 release design);
# since_date: an incremental run re-matches only registrations updated on or after it (empty = all).
NAMES = ("prefix", "out", "source", "run_date", "max_change", "types_on", "since_date")
TYPES = ("sponsors", "sites", "affiliations", "authorships", "awards", "funders", "trial_matcher")
# trial_matcher is not a type but a source: the affiliation matcher's answers to strings it had never seen, asked by this
# job (institutions.sql). Only answers the matcher's student decided count (Jev-decided ones judged 69-82%), and a slot
# takes one only for a form the switch names (trial_matcher_on): the same string printed in another form stays
# unanswered there. Its bar (PREREG_bars.md, trial matcher full queue): sites asked as "facility, city, country" 96.0% and
# investigator affiliations 97.5% pass, sponsor names 91.9% do not: trial_matcher:facility_city_country+affiliation.
# A type may serve only some of its methods: "sites:facility+facility_city" (the forms a site was matched on),
# "authorships:linked_paper" (a route among the official's routes). The rest of the type serves nothing.
METHOD_FILTERS = {"sites": "split(d.method, ':')[1] IN ({})", "authorships": "exists(d.methods, m -> m IN ({}))"}
TM_FORMS = ("name", "facility_city_country", "facility_city", "facility", "affiliation")   # the forms institutions.sql asks
# Officials' routes to authors: authors.sql's two, then the works author matcher's binds (works_cascade.sql): by ORCID, by
# name with a shared institution (the official's own, else the trial's sponsor's or site's), by name without one; and where
# it binds nobody, the only profile that fits at the institution or one far bigger than the others; last, the profile the
# official's contact details name on works' bylines (works_contact; the details are internal and never served).
AUTHOR_METHODS = ("linked_paper", "name_institution", "works_orcid", "works_name_institution",
                  "works_name_trial_institution", "works_name_no_institution", "works_name_main_profile", "works_contact")


# A type, or some of its methods, may serve only some registries: a route that misses its bar on a registry stays off there.
# "sponsors!renis" = every registry but RENIS; "trial_matcher:name@drks+humres" = only those two. A type may be listed
# twice ("trial_matcher:affiliation,trial_matcher:name@drks"): a row is served when one of its tokens serves it.
# REGISTRIES: the ones matched at all (inputs.sql reads no other): add one here once its links are judged.
REGISTRIES = ("nct", "isrctn", "drks", "eclaire", "healthcanada", "humres", "renis", "tfda")


def tokens(types_on):
    """types_on -> [(type, [methods], "" | "@" | "!", [registries])], each type and registry known, each list well formed."""
    out = []
    for tok in (t.strip() for t in types_on.split(",") if t.strip()):
        m = re.fullmatch(r"([a-z_]+)(?::([a-z_]+(?:\+[a-z_]+)*))?(?:([@!])([a-z_]+(?:\+[a-z_]+)*))?", tok)
        assert m, f"types_on: {tok}"
        t, methods, sign, regs = m.group(1), (m.group(2) or "").split("+"), m.group(3) or "", (m.group(4) or "").split("+")
        assert t in TYPES, f"types_on: {t} (known: {TYPES})"
        assert not sign or set(regs) <= set(REGISTRIES), f"types_on: {tok} (known: {REGISTRIES})"
        out.append((t, [x for x in methods if x], sign, [r for r in regs if r]))
    return out


def served(types_on, kind, method_sql, alias, known=()):
    """The SQL boolean "types_on serves this row": one of kind's tokens names its method (method_sql, {} = the list; a
    token without methods takes every one) and its registry ({alias}.registry). false when the type is not listed."""
    ors = []
    for t, methods, sign, regs in tokens(types_on):
        if t != kind:
            continue
        assert set(methods) <= set(known), f"types_on: {kind} {methods} (known: {known})"
        ands = [method_sql.format(", ".join(f"'{m}'" for m in methods))] if methods else []
        if sign:
            ands.append(f"{alias}.registry {'IN' if sign == '@' else 'NOT IN'} ({', '.join(repr(r) for r in regs)})")
        ors.append(f"({' AND '.join(ands)})" if len(ands) > 1 else ands[0] if ands else "true")
    return "false" if not ors else "true" if "true" in ors else ors[0] if len(ors) == 1 else f"({' OR '.join(ors)})"


def author_methods(types_on):
    """The routes official decisions weigh (off: every one, since publish.sql then serves no author anyway)."""
    toks = [(methods, sign) for t, methods, sign, _ in tokens(types_on) if t == "authorships"]
    assert all(not sign for _, sign in toks) and len(toks) < 2, "types_on: authorships takes no registries yet (authors_decide.sql)"
    methods = toks[0][0] if toks and toks[0][0] else AUTHOR_METHODS
    assert set(methods) <= set(AUTHOR_METHODS), f"types_on: authorships {methods} (known: {AUTHOR_METHODS})"
    return ", ".join(f"'{m}'" for m in methods)


def contact_on(types_on):
    """SQL boolean: does the contact route run? Only when authorships are on and their list names works_contact (or is
    empty: every route). Off, no contact detail is read (authors_decide.sql, inputs.sql)."""
    toks = [methods for t, methods, _, _ in tokens(types_on) if t == "authorships"]
    return "true" if toks and (not toks[0] or "works_contact" in toks[0]) else "false"


def switches(types_on):
    """types_on -> {TYPE: SQL boolean} on the decision row d. trial_matcher is not here: it gates each slot's answer
    (trial_matcher_on)."""
    out = {}
    for t in TYPES:
        if t == "trial_matcher":
            continue
        assert t in METHOD_FILTERS or not any(m for k, m, _, _ in tokens(types_on) if k == t), f"types_on: {t} takes no methods"
        out[t] = served(types_on, t, METHOD_FILTERS.get(t, ""), "d", {"sites": TM_FORMS, "authorships": AUTHOR_METHODS}.get(t, ()))
    return out


def trial_matcher_on(types_on, form, alias):
    """May a slot of this form and registry take a trial matcher answer? form: an SQL expression."""
    return served(types_on, "trial_matcher", form + " IN ({})", alias, TM_FORMS)


NF = "openalex.awards.award_investigator_"   # the awards job's name functions and profile name keys, shared on purpose


def log(msg):
    print(f"{dt.datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  {msg}", flush=True)


def types_on_key(types_on):
    """types_on as the run log keeps it (sorted tokens): a run whose switches differ from the last run's is a full run."""
    return ",".join(sorted(t.strip() for t in types_on.split(",") if t.strip()))


def check_params(p):
    for k in ("prefix", "out"):
        assert re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+_", p[k]), f"{k} must be catalog.schema.name_: {p[k]}"
    assert re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+", p["source"]), p["source"]
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", p["run_date"]), p["run_date"]
    assert 0 < float(p["max_change"]) <= 1, p["max_change"]
    switches(p["types_on"])
    trial_matcher_on(p["types_on"], "f.form", "f")
    author_methods(p["types_on"])
    assert p["since_date"] in ("", "auto") or re.fullmatch(r"\d{4}-\d{2}-\d{2}", p["since_date"]), p["since_date"]
    return p


FULL_EVERY_DAYS = 7   # an incremental run sees only changed registrations; a weekly full run takes up new matcher
OVERLAP_DAYS = 2      # answers, awards and profiles for every trial. Incremental runs re-take two days before the last.


def resolve_since(spark, p):
    """since_date "auto" (the nightly): a full run when no full run finished in the last FULL_EVERY_DAYS days or the
    switches (types_on) differ from the last finished run's (a switch turned off must reach every served row), else
    incremental from the last finished run's date minus OVERLAP_DAYS. Reads the run log <prefix>runs (merge.sql)."""
    if p["since_date"] != "auto":
        return p
    since = ""
    if spark.catalog.tableExists(f"{p['prefix']}runs"):
        r = spark.sql(f"""SELECT max(run_date) AS last_run, max(CASE WHEN since_date = '' THEN run_date END) AS last_full,
                                 max_by(types_on, finished_at) AS last_types_on FROM {p['prefix']}runs""").first()
        run = dt.date.fromisoformat(p["run_date"])
        if (r.last_full is not None and (run - r.last_full).days < FULL_EVERY_DAYS
                and r.last_types_on == types_on_key(p["types_on"])):
            since = (r.last_run - dt.timedelta(days=OVERLAP_DAYS)).isoformat()
    log(f"since_date auto -> {since or 'full run'}")
    return dict(p, since_date=since)


def params(dbutils, spark=None):
    p = check_params({k: dbutils.widgets.get(k).strip() for k in NAMES})
    return resolve_since(spark, p) if spark is not None else p


# ---------- the contract: struct types and expressions from fields.json ----------
SQL_TYPE = {"string": "STRING", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN"}


def contract_fields(path=CONTRACT):
    return json.loads(Path(path).read_text(encoding="utf-8"))["fields"]


def children(parent, fields=None):
    """[(name, type)] of the direct children of a contract path, in contract order ("sponsors[].institution" ->
    id, display_name, ror, ...; a list's items are "<path>[]")."""
    fields = contract_fields() if fields is None else fields
    pre, out = parent + ".", []
    for f in fields:
        rest = f["path"][len(pre):] if f["path"].startswith(pre) else None
        if rest and "." not in rest and not rest.endswith("[]"):
            out.append((rest, f["type"]))
    assert out, f"the contract has no fields under {parent}"
    return out


def sql_type(path, typ, fields=None):
    if typ in SQL_TYPE:
        return SQL_TYPE[typ]
    m = re.fullmatch(r"list<(\w+)>", typ)
    if m and m.group(1) in SQL_TYPE:
        return f"ARRAY<{SQL_TYPE[m.group(1)]}>"
    if typ == "object":
        return struct_type(path, fields)
    if typ == "list<object>":
        return f"ARRAY<{struct_type(path + '[]', fields)}>"
    raise AssertionError(f"contract type {typ!r} at {path}: add it to ctm.sql_type")


def struct_type(parent, fields=None):
    """STRUCT<...> DDL for a contract object path."""
    return "STRUCT<" + ", ".join(f"{n}: {sql_type(f'{parent}.{n}', t, fields)}" for n, t in children(parent, fields)) + ">"


def struct_expr(parent, sources, alias, fields=None):
    """named_struct(...) for a contract object path, each child from sources[name] (a SQL template with {a} for the
    alias), cast to its contract type. A contract field with no source fails the run: add it to the SOURCES map."""
    kids = children(parent, fields)
    missing = [n for n, _ in kids if n not in sources]
    assert not missing, f"contract fields under {parent} with no source in ctm: {missing}"
    return "named_struct(" + ", ".join(
        f"'{n}', CAST({sources[n].format(a=alias)} AS {sql_type(f'{parent}.{n}', t, fields)})" for n, t in kids) + ")"


# Sources, one entry per contract field name. {a} is the joined entity table's alias.
INSTITUTION = {   # openalex.institutions.institutions_api (id BIGINT)
    "id": "concat('https://openalex.org/I', {a}.id)", "display_name": "{a}.display_name", "ror": "{a}.ror",
    "country_code": "{a}.country_code", "type": "{a}.type", "lineage": "coalesce({a}.lineage, array())"}
AUTHOR = {        # openalex.authors.openalex_authors (id BIGINT), as CreateWorkAuthorships builds a seat's author: observed
    # ORCIDs primary first; type stays null (works type a seat only when the seat typer stated it, and officials who are
    # organizations are dropped before matching)
    "id": "concat('https://openalex.org/A', {a}.id)", "display_name": "{a}.display_name", "type": "CAST(NULL AS STRING)",
    "orcid": "{a}.orcid",
    "observed_orcids": "CASE WHEN {a}.orcid IS NULL THEN coalesce({a}.observed_orcids, array()) ELSE concat(array({a}.orcid), "
                       "filter(coalesce({a}.observed_orcids, array()), x -> x <> {a}.orcid)) END"}
AWARD = {         # openalex.awards.awards_api (id BIGINT), as works' awards[]
    "id": "concat('https://openalex.org/G', {a}.id)", "display_name": "{a}.display_name",
    "funder_award_id": "{a}.funder_award_id", "funder_id": "concat('https://openalex.org/F', {a}.funder_id)",
    "funder_display_name": "{a}.funder.display_name"}
FUNDER = {        # openalex.funders.funders_api (id BIGINT), as works' funders[]
    "id": "concat('https://openalex.org/F', {a}.id)", "display_name": "{a}.display_name", "ror": "{a}.ids.ror"}

# The contract paths each served table carries (the object shapes gold copies as they are)
INSTITUTION_PATH = "sponsors[].institution"           # sites[].institution is the same (contract v2: one sponsors list)
INV_AUTHOR_PATH = "investigators[].author"
INV_INSTITUTIONS_PATH = "investigators[].institutions"
INV_AFFILIATIONS_PATH = "investigators[].affiliations"
AWARDS_PATH = "awards"
FUNDERS_PATH = "funders"


def contract_pins(fields=None):
    """The struct pins every SQL file may use."""
    for same in ("sites[].institution",):
        assert children(same, fields) == children(INSTITUTION_PATH, fields), f"{same} differs from {INSTITUTION_PATH}"
    return {
        "INST_T": struct_type(INSTITUTION_PATH, fields),
        "INST_X": struct_expr(INSTITUTION_PATH, INSTITUTION, "i", fields),
        "AUTHOR_T": struct_type(INV_AUTHOR_PATH, fields),
        "AUTHOR_X": struct_expr(INV_AUTHOR_PATH, AUTHOR, "au", fields),
        "INVINST_T": struct_type(INV_INSTITUTIONS_PATH + "[]", fields),
        "INVINST_X": struct_expr(INV_INSTITUTIONS_PATH + "[]", INSTITUTION, "i", fields),
        "AFF_T": struct_type(INV_AFFILIATIONS_PATH + "[]", fields),
        "AWARD_T": struct_type(AWARDS_PATH + "[]", fields),
        "AWARD_X": struct_expr(AWARDS_PATH + "[]", AWARD, "aw", fields),
        "FUNDER_T": struct_type(FUNDERS_PATH + "[]", fields),
        "FUNDER_X": struct_expr(FUNDERS_PATH + "[]", FUNDER, "fu", fields),
    }


# ---------- institutions: reviewed wrong pairs and coded site names ----------
EXCLUSION_COLUMNS = ["name", "institution_id", "reason", "evidence"]
# A site name an industry sponsor codes or leaves generic: never matched, the printed name stays (SCHEMA § 3.4).
# "1245.25.10043 Boehringer Ingelheim Investigational Site", "Novartis Investigative Site", "Research Site",
# "Local Institution", "Site 0012", "For additional information regarding investigative sites ...".
CODED_SITE_RE = (r"(?i)(^[0-9][0-9.\\-/ ]*[ ,]|investigat(ional|ive|or|ors)'?s? (site|center|centre)"
                 r"|\\b(research|clinical|study|trial|local|medical) (site|institution)\\b|^site *$"
                 r"|\\bsite (no\\.?|number|#)? ?[0-9]|for additional information)")


# Officials: degrees, honours and credentials printed after a name ("Daniel F Martin, MD", "Jane Doe MD MPH"), dots removed
DEGREES = ("MD", "PHD", "MPH", "MS", "MSC", "MBA", "MBBS", "MBCHB", "MBBCH", "FRCP", "FRCPC", "FRCS", "FRCSC", "FACS", "FACP",
           "FACC", "FAAP", "FAHA", "FESC", "FRACP", "FRANZCP", "MRCP", "MRCPSYCH", "FRCOG", "FRCPATH", "RN", "NP", "BSN", "MSN",
           "DNP", "PHARMD", "DO", "DDS", "DMD", "DVM", "MA", "BA", "BS", "BSC", "MHS", "MSCE", "MSCR", "MCR", "MMED", "MMSC",
           "PSYD", "EDD", "OTD", "DPT", "PT", "CCRP", "CCRC", "CRC", "MPA", "MHSC", "DRPH", "DSC", "SCD", "MD-PHD", "MDPHD",
           "PROF", "DR", "JR", "SR", "II", "III", "IV", "MSW", "LCSW", "LMSW", "CNM", "PA-C", "PAC", "RD", "LD", "CDE", "FNP",
           "APRN", "ANP", "CRNP", "MPHIL", "DPHIL", "MRCS", "FRCR", "FFPM", "MFPM", "BPHARM", "MPHARM", "DMSC", "MSPH")
# The same, as printed after a name with no comma: case-sensitive, so a short family name (Ma, Do) is never taken for one
DEGREES_PRINTED = tuple(d for d in DEGREES if d not in ("MA", "DO", "MS", "PT", "PA-C", "MD-PHD")) + (
    "PhD", "MSc", "PharmD", "DrPH", "ScD", "MPhil", "DPhil", "BSc", "MBChB", "MBBCh", "EdD", "PsyD", "DSc", "MMed", "MHSc",
    "BPharm", "MPharm", "Dr", "Prof", "Jr", "Sr", "MD-PhD", "MD PhD", "PA-C")
# Not a person: an organisation, office or role printed as an official
NOT_A_PERSON_RE = (r"(?i)(\\b(inc|ltd|llc|gmbh|corp|corporation|company|pharma|pharmaceuticals?|therapeutics|biotech|"
                   r"university|hospital|institute|clinic|center|centre|foundation|group|department|dept|sponsor|"
                   r"director|clinical trials?|medical monitor|call center|transparency|disclosure|study team|"
                   r"information|contact)\\b|@|\\[redacted\\])")


SITE_MAX_KM = 50   # institutions.sql: a site's match must lie within this distance of the site (tuned on the dev half)
# inputs.sql's place_key: accented letters and what they fold to, one for one
ACCENTED = "àâäáãåāăąçćčďđéèêëěęēėğíîïìīıñńňóôöòõøōőřŕśšşșťţțúûüùūůűýÿžźżł"
PLAIN = "".join({"đ": "d", "ø": "o", "ı": "i", "ł": "l"}.get(c, unicodedata.normalize("NFD", c)[0]) for c in ACCENTED)
COMPANY_MIN_TRIALS = 10   # inputs.sql: an industry sponsor of this many trials is a company, not a person


def nih_institutes_sql(path=HERE / "nih_institute_funders.csv"):
    """nih_institute_funders.csv: NIH institute code (an NIH number's 4th-5th letters) -> funder, each pair judged
    (PREREG_bars.md, funders). A fixed list: a code not in it names no funder until it is judged and added."""
    import csv
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert rows and all(re.fullmatch(r"[A-Z]{2}", r["ic"]) and r["funder_id"].isdigit() and r["evidence"].strip()
                        for r in rows), "NIH_INSTITUTE_ROW_INVALID"
    assert len({r["ic"] for r in rows}) == len(rows), "NIH_INSTITUTE_DUPLICATE_CODE"
    return "SELECT * FROM VALUES " + ", ".join(f"('{r['ic']}', {int(r['funder_id'])})" for r in rows) + " AS ic(ic, funder_id)"


def site_cities_sql(path=HERE / "site_cities.csv"):
    """site_cities.csv: cities, by inputs.sql's place key, that stand where ROR puts the city named in place: local names ROR
    spells in English, and cities ClinicalTrials.gov's own coordinates misplace. As a relation (country_code, city, place)."""
    import csv
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert rows and all(re.fullmatch(r"[A-Z]{2}", r["country_code"]) and re.fullmatch(r"[a-z0-9 ]+", r["city"])
                        and re.fullmatch(r"[a-z0-9 ]+", r["place"]) and r["why"].strip() for r in rows), "SITE_CITY_ROW_INVALID"
    assert len({(r["country_code"], r["city"]) for r in rows}) == len(rows), "SITE_CITY_TWICE"
    return "SELECT * FROM VALUES " + ", ".join(f"('{r['country_code']}', '{r['city']}', '{r['place']}')" for r in rows) + \
        " AS c(country_code, city, place)"


def sql_string(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def reviewed_sql(path, columns, key):
    """A reviewed name list as a relation: the CSV's columns, ids as BIGINT (empty = null). One JSON literal, not VALUES: Spark
    parses thousands of rows of it at once. key: the columns no two rows may share, names compared by letters and digits."""
    import csv
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == columns, f"REVIEWED_COLUMNS {path.name}: {reader.fieldnames}"
        rows = list(reader)
    letters = lambda s: "".join(c for c in s.lower() if c in "0123456789" or unicodedata.category(c)[0] == "L")  # noqa: E731
    seen = set()
    for r in rows:
        k = tuple(letters(r[c]) if c == "name" else r[c] for c in key)
        assert k[0] and k not in seen, f"REVIEWED_NAME_TWICE_OR_EMPTY {path.name}: {r}"
        assert None not in r and None not in r.values(), f"REVIEWED_ROW {path.name}: {r}"
        assert re.fullmatch(r"[1-9][0-9]{0,17}|" if "institution_id" in r else r"[1-9][0-9]{0,17}", r[columns[1]]), f"REVIEWED_ID {path.name}: {r}"
        assert r.get("printed_as", "funder") in ("funder", "sponsor"), f"REVIEWED_PRINTED_AS {path.name}: {r}"
        seen.add(k)
    assert rows, f"REVIEWED_EMPTY {path.name}"
    data = [{c: (int(r[c]) if r[c] else None) if c.endswith("_id") else r[c] for c in columns} for r in rows]
    fields = ", ".join(f"{c}: {'BIGINT' if c.endswith('_id') else 'STRING'}" for c in columns)
    # "--" is escaped so that no tool that strips SQL comments cuts the literal
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("--", "-\\u002d")
    return f"SELECT inline(from_json({sql_string(text)}, 'ARRAY<STRUCT<{fields}>>', map('mode', 'FAILFAST')))"


def reviewed_institutions_sql(path=HERE / "sponsor_institutions.csv"):
    """sponsor_institutions.csv: printed sponsor names a strong model read one by one, where its reading differs from the
    affiliation matcher's answer -> the institution each means (empty = none of ours). Judged by two other models
    (PREREG_bars.md, Reviewed names). Trials only: works keep the matcher's answers."""
    return reviewed_sql(path, ["name", "institution_id"], ["name"])


def reviewed_funders_sql(path=HERE / "trial_funders.csv"):
    """trial_funders.csv: printed names -> funders. printed_as "funder": the registry's funding field (a name may state
    several funders); "sponsor": a sponsor or collaborator that is itself a public or charity funder."""
    return reviewed_sql(path, ["name", "funder_id", "printed_as"], ["name", "funder_id", "printed_as"])


def exclusions_sql(path=HERE / "institution_exclusions.csv"):
    """institution_exclusions.csv: reviewed wrong (printed name, institution) pairs, each with a reason and evidence;
    never changes the shared matcher. As a relation (name lower-cased, institution_id)."""
    import csv
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == EXCLUSION_COLUMNS, f"EXCLUSION_COLUMNS: {reader.fieldnames}"
        rows, seen = [], set()
        for r in reader:
            key = (r["name"].strip().lower(), r["institution_id"].strip())
            assert key[0] and key[1].isdigit() and key not in seen and r["reason"].strip() and r["evidence"].strip(), \
                f"EXCLUSION_ROW_INVALID: {r}"
            seen.add(key)
            rows.append(f"({sql_string(key[0])}, {int(key[1])})")
    if not rows:
        return "SELECT CAST(NULL AS STRING) AS name, CAST(NULL AS BIGINT) AS institution_id WHERE false"
    return "SELECT * FROM VALUES " + ", ".join(rows) + " AS ex(name, institution_id)"


# ---------- running SQL files ----------
def pins(p, fields=None):
    assert p["since_date"] != "auto", "resolve_since first"
    out = {"P": p["prefix"], "OUT": p["out"], "SRC": p["source"], "RUN": p["run_date"], "MAXCHG": p["max_change"],
           "NF": NF, "SINCE": p["since_date"] or "0001-01-01", "INCREMENTAL": "true" if p["since_date"] else "false"}
    out.update({f"ON_{t.upper()}": v for t, v in switches(p["types_on"]).items()})
    out["REGISTRIES"] = ", ".join(f"'{r}'" for r in REGISTRIES)
    out["TM_ON_SLOT"] = trial_matcher_on(p["types_on"], "f.form", "f")
    out["TM_ON_AFFILIATION"] = trial_matcher_on(p["types_on"], "'affiliation'", "o")
    out["AUTHOR_METHODS"] = author_methods(p["types_on"])
    out["CONTACT_ON"] = contact_on(p["types_on"])
    out.update(contract_pins(fields))
    out.update({"EXCLUSIONS": exclusions_sql(), "CODED_SITE_RE": CODED_SITE_RE.replace("'", "\\'"),
                "DEGREES": ", ".join(f"'{d}'" for d in DEGREES),
                "DEGREES_RE": "|".join(re.escape(d).replace("\\", "\\\\") for d in DEGREES_PRINTED),
                "NOT_A_PERSON_RE": NOT_A_PERSON_RE.replace("'", "\\'"),
                "NIH_INSTITUTES": nih_institutes_sql(), "SITE_CITIES": site_cities_sql(),
                "REVIEWED_INSTITUTIONS": reviewed_institutions_sql(), "REVIEWED_FUNDERS": reviewed_funders_sql(), "ACCENTED": ACCENTED, "PLAIN": PLAIN,
                 "SITE_MAX_KM": SITE_MAX_KM, "COMPANY_MIN_TRIALS": COMPANY_MIN_TRIALS, "TYPES_ON": types_on_key(p["types_on"])})
    return out


def fill(text, pins):
    for k, v in sorted(pins.items(), key=lambda kv: -len(kv[0])):   # longest first: __INST_T__ before __INST__
        text = text.replace(f"__{k}__", str(v))
    left = re.findall(r"__[A-Z0-9_]+__", "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("--")))
    assert not left, f"unfilled {sorted(set(left))}"
    return text


def statements(text):
    return [s.strip() for s in text.split("\n;\n") if s.strip()]


def run_sql_file(spark, name, pins):
    """Run every statement of sql/<name> with its pins filled; print up to 60 rows of those that return any."""
    for stmt in statements(fill((HERE / "sql" / name).read_text(encoding="utf-8"), pins)):
        t = time.time()
        rows = spark.sql(stmt).take(60)
        body = "\n".join(l for l in stmt.splitlines() if not l.lstrip().startswith("--")).lstrip()
        log(f"{time.time() - t:.0f}s  {body[:90]!r}")
        for row in rows:
            print("   ", row.asDict(), flush=True)
