"""One trial record from any registry's facts (oxjob #3265): the part every registry parser shares.

A registry's own module (`sources/<registry>/parse_<registry>.py`) reads its raw record and returns a `facts` dict;
this module turns facts into the clinical-trials contract shape, with the reference renderer's own helpers
(`trial_build/lib/render_ctgov.py`), so a trial reads the same whichever registry leads it:

  render(facts, m, today) -> dict | None   the record (id R_TBD unless `m` gives one); m = the build's match rows
  slots(facts) -> dict                     silver.SLOTS_SCHEMA's typed facts for the matching and link lanes
  side(facts) -> dict                      what the pair rule and the pair judge read

`facts` is also what silver stores as the registration's `study`, so a registry's prose never gets past its parser.

facts keys (all optional unless marked; dates 'YYYY', 'YYYY-MM' or 'YYYY-MM-DD'):
  registry*, number*, landing_page_url*, title*       registry = the `ids` key; number as the registry prints it
  source_id*, source_name*                            the registry as an OpenAlex source (https://openalex.org/S...)
  license                                             a works licence value for the registry's text, or None
  doi, scientific_title, acronym
  secondary       [{id, type}]                        every other number the record prints, in its order; type is the
                                                      registry's word. type 'protocol' = the sponsor's protocol code
  study_type      'interventional' | 'observational'
  randomized      True | False | None
  phases          [0-4]
  masking         0-4, only when the registry names the masked roles or a count; is_masked: True | False | None
  status          a trial-status slug, raw_status: the registry's words
  registration_date, first_posted_date, last_updated_date, results_posted_date
  start, primary_completion, completion               [date, is_estimated (True | False | None)]
  enrollment, enrollment_is_estimated
  national        True when status, dates, sites and enrolment describe one country, not the whole trial: they stay on
                  the registration and the trial-wide fields are null (contract v2.6)
  enrollment_trial_wide   beside a national record's own number: the whole trial's planned number, when it prints one
  applicant       who filed the record, for the pair review only: never served, often a contract firm
  investigators   [{name, role, affiliation, orcid}]  role: a /contributor-roles slug of ROLE_NAME
  sponsors        [{name, is_lead, type, person, country_code, ror, class}]  type: a ROR type (company, government ...)
  funders         [name]
  sites           [{name, city, state, zip, country, country_code}]
  countries       [ISO codes] recruiting countries beyond the sites'
  conditions      [short names, never prose]
  interventions   [{name, type, other_names}]         type: an /intervention-types slug, only where the registry binds it
  references      [{pmid, doi, type, citation}]
  eligibility     {sex, raw_min, raw_max, min_years, max_years, parsed, groups, healthy}   see `eligibility()`
  has_results     True | False
Never in facts: summaries, outcomes, eligibility text, reasons for stopping, emails, phone numbers, addresses.
"""
import datetime as dt
import html
import html.entities
import re

import render_ctgov as rc

STALE_DAYS = 730
OPEN_STATUSES = {"not-yet-recruiting", "recruiting", "enrolling-by-invitation", "active-not-recruiting", "suspended"}
PROSE_CHARS = 150    # a name longer than this is the registrant's prose (as parse_isrctn): left out
TITLE_CHARS = 2000   # a longer "title" is a pasted protocol: refused, so a parser bug fails loud
FACT_KEYS = {"registry", "number", "landing_page_url", "title", "source_id", "source_name", "license", "doi",
             "scientific_title", "acronym", "secondary", "study_type", "randomized", "phases", "masking", "is_masked",
             "status", "raw_status", "registration_date", "first_posted_date", "last_updated_date",
             "results_posted_date", "start", "primary_completion", "completion", "enrollment",
             "enrollment_is_estimated", "enrollment_trial_wide", "applicant", "national", "investigators", "sponsors", "funders", "sites", "countries",
             "conditions", "interventions", "references", "eligibility", "has_results"}
DIV = {"year": 1, "month": 12, "week": 52.1775, "day": 365.25, "hour": 8766, "minute": 525960}
# The reference renderer's table plus the names other registries print (extend in the registry's own parser).
COUNTRY = dict(rc.COUNTRY)
COUNTRY.update({"Republic of Korea": "KR", "South Korea": "KR", "Türkiye": "TR", "Czech Republic": "CZ",
                "USA": "US", "United States of America": "US", "UK": "GB", "Russia": "RU", "Viet Nam": "VN"})
_COUNTRY_FOLD = {k.casefold(): v for k, v in COUNTRY.items()}
GRANT_TYPE = re.compile(r"grant|award|funding|funder|förder|\bFKZ\b", re.I)
NCT_NUMBER = re.compile(r"^NCT\d{8}$")
EUCTR_NUMBER = re.compile(r"^EUCTR(\d{4}-\d{6}-\d{2})(?:-[A-Z]{2})?$", re.I)


def country_code(name):
    """ISO code for a printed English country name, or None."""
    n = re.sub(r"\s+", " ", name or "").strip()
    return None if not n or n in rc.NO_COUNTRY else _COUNTRY_FOLD.get(n.casefold())


def to_years(n, unit):
    v = float(n) / DIV[unit]
    return int(v) if v == int(v) else round(v, 4)


def date_parts(d):
    """(YYYY-MM-DD padded to the first day, precision) from 'YYYY', 'YYYY-MM' or 'YYYY-MM-DD'; a date that doesn't
    exist or lies outside 1950-2100 (a registrant's typo, '0205-03-01') is no date."""
    mt = re.fullmatch(r"(\d{4})(?:-(\d{2}))?(?:-(\d{2}))?", d or "")
    if not mt:
        return None, None
    y, m, day = mt.groups()
    try:
        full = dt.date(int(y), int(m or 1), int(day or 1))
    except ValueError:
        return None, None
    if not 1950 <= full.year <= 2100:
        return None, None
    return full.isoformat(), "day" if day else "month" if m else "year"


def eligibility(e):
    """Contract eligibility from facts['eligibility']. sex: 'all' | 'female' | 'male' | None. min_years/max_years None =
    no limit stated. parsed False = a stated bound didn't parse, or the maximum is below the minimum: the age booleans
    are null. groups {children, adults, older_adults} for registries that state age only as groups."""
    if not e:
        return None
    sex, lo_y, hi_y = e.get("sex"), e.get("min_years"), e.get("max_years")
    parsed = e.get("parsed", True) and not (lo_y is not None and hi_y is not None and hi_y < lo_y)
    if e.get("groups") is not None:
        ch, ad, old = (e["groups"].get(k) for k in ("children", "adults", "older_adults"))
    else:
        lo, hi = (lo_y or 0), (hi_y if hi_y is not None else 999)
        ch, ad, old = ((lo < b and hi >= a) if parsed else None for a, b in ((0, 18), (18, 65), (65, 999)))
    return {"accepts_female": None if sex is None else sex in ("all", "female"),
            "accepts_male": None if sex is None else sex in ("all", "male"),
            "accepts_children": ch, "accepts_adults": ad, "accepts_older_adults": old,
            "accepts_healthy_volunteers": e.get("healthy"),
            "minimum_age_years": lo_y, "maximum_age_years": hi_y,
            "raw_minimum_age": e.get("raw_min"), "raw_maximum_age": e.get("raw_max")}


def check(f):
    """A facts dict that can't be rendered truthfully fails here, not on a page."""
    extra = set(f) - FACT_KEYS
    if extra:
        raise ValueError(f"unknown facts keys: {sorted(extra)}")
    for k in ("registry", "number", "landing_page_url", "source_id", "source_name", "title"):
        if not (f.get(k) or "").strip():
            raise ValueError(f"facts without {k}")
    if f["number"] != f["number"].strip():
        raise ValueError(f"number with spaces: {f['number']!r}")
    for k in ("title", "scientific_title"):
        if len(f.get(k) or "") > TITLE_CHARS:
            raise ValueError(f"{k} of {len(f[k])} characters")
    if f.get("status") and f["status"] not in rc.STATUS_NAME:
        raise ValueError(f"unknown status {f['status']!r}")
    if f.get("study_type") not in (None, "interventional", "observational"):
        raise ValueError(f"unknown study_type {f['study_type']!r}")
    if any(p not in (0, 1, 2, 3, 4) for p in f.get("phases") or []) or f.get("masking") not in (None, 0, 1, 2, 3, 4):
        raise ValueError(f"phases {f.get('phases')} masking {f.get('masking')}")
    return f


def _sponsors(f):
    """Named sponsors in the served order: the lead first, then the registry's order. One sponsor alone leads; among
    several, is_lead is what the registry states, else null (contract v2.1: never by position)."""
    out, seen = [], set()
    for s in f.get("sponsors") or []:
        name = re.sub(r"\s+", " ", s.get("name") or "").strip()
        if not name or rc.REDACTED.match(name) or name.casefold() in seen:
            continue
        seen.add(name.casefold())
        out.append(dict(s, name=name))
    if len(out) == 1:
        out[0]["is_lead"] = True
    out.sort(key=lambda s: s.get("is_lead") is not True)
    return out


def _people(f, sponsors):
    """(position, investigator) the record credits: people only, never an organization or a role."""
    orgs = {s["name"].lower() for s in sponsors if not s.get("person")}
    return [(i, p) for i, p in enumerate(f.get("investigators") or [])
            if (p.get("name") or "").strip() and rc.is_person_official(p["name"], orgs)]


ENTITY = re.compile(r"&(?:[A-Za-z][A-Za-z0-9]*|#\d+|#[xX][0-9a-fA-F]+);")


def words(s):
    """One line of a registry's words: HTML entities decoded (some registers encode them twice), zero-width characters
    out, single spaces; '' for none. An "&" that starts no whole entity stays as it is ("R&D")."""
    s = s or ""
    while ENTITY.search(s):
        new = ENTITY.sub(lambda m: html.unescape(m.group(0)) if m.group(0)[1] == "#" or m.group(0)[1:] in html.entities.html5 else m.group(0), s)
        if new == s:   # not an entity HTML knows ("&notable;")
            break
        s = new
    return re.sub(r"\s+", " ", re.sub("[\u200b\u200c\u200d\ufeff]", "", s)).strip()


def _short(x):
    x = re.sub(r"\s+", " ", x or "").strip(" ,;")
    return x if x and len(x) <= PROSE_CHARS else None


def render(facts, m=None, today=None):
    f, m = check(facts), m or {}
    today = today or dt.datetime.now(dt.timezone.utc).date()
    reg_id = f"{f['registry']}:{f['number']}"

    def matched(table, kind, raw, context=""):
        t = m.get(table) or {}
        k = rc.match_key(reg_id, kind, raw, context)
        return t[k] if k in t else t.get(raw)

    interventional = f.get("study_type") == "interventional"
    sd = []
    if interventional:
        if f.get("randomized"):
            sd.append(rc.vocab("study-designs", "randomized-controlled-trial", "Randomized Controlled Trial"))
        sd.append(rc.vocab("study-designs", "clinical-trial", "Clinical Trial"))
    elif f.get("study_type") == "observational":
        sd.append(rc.vocab("study-designs", "observational-study", "Observational Study"))
    phases = [] if f.get("study_type") == "observational" else sorted(set(f.get("phases") or []))

    when = {}
    for k in ("start", "primary_completion", "completion"):
        d, est = (list(f.get(k) or []) + [None, None])[:2]
        day, prec = date_parts(d)
        when[k] = (day, prec, est if day else None)
    reg_date, posted, updated, results = (date_parts(f.get(k))[0] for k in (
        "registration_date", "first_posted_date", "last_updated_date", "results_posted_date"))
    slug = f.get("status")
    last_known = st_obj = rc.vocab("trial-statuses", slug, rc.STATUS_NAME[slug]) if slug else None
    end = when["completion"][0]
    if (slug in OPEN_STATUSES and end and end < today.isoformat() and updated
            and updated < (today - dt.timedelta(days=STALE_DAYS)).isoformat()):
        st_obj = None   # contract v2.2: an open status past its end date and unconfirmed for two years is unknown
    enrollment = f.get("enrollment")
    enr_est = f.get("enrollment_is_estimated") if enrollment is not None else None

    reg = rc.registration(
        id=reg_id, source=rc.registry_source(f["source_id"], f["source_name"]), registration_number=f["number"],
        landing_page_url=f["landing_page_url"], doi=f.get("doi"), license=f.get("license"), display_name=f["title"],
        status=st_obj, raw_status=f.get("raw_status"), registration_date=reg_date, first_posted_date=posted,
        results_posted_date=results, last_updated_date=updated, enrollment=enrollment, enrollment_is_estimated=enr_est,
        **{f"{k}_date{s}": v for k, (d, p, e) in when.items() for s, v in (("", d), ("_precision", p), ("_is_estimated", e))})
    regs = [reg] + sorted((rc.registration(**r) for r in m.get("extra_registrations", [])),
                          key=lambda r: (r.get("registration_date") or "9999", r["id"]))

    sponsors_in = _sponsors(f)
    sponsors = []
    for k, s in enumerate(sponsors_in):
        inst = None
        if not s.get("person"):
            inst = (matched("sponsors", "lead_sponsor" if k == 0 else "collaborator", s["name"])   # keyed as slots()
                    or {"id": None, "display_name": s["name"], "ror": None, "country_code": s.get("country_code"),
                        "type": s.get("type"), "lineage": []})
        lead = s.get("is_lead")
        sponsors.append({"institution": inst, "raw_institution_name": s["name"], "is_lead": None if lead is None else bool(lead)})

    investigators = []
    for _, p in _people(f, sponsors_in):
        rc.add_investigator(investigators, rc.investigator(
            p["name"], p.get("role"), p.get("affiliation"),
            matched("investigators", "investigator", p["name"], p.get("affiliation") or "") or {},
            raw_orcid=p.get("orcid")), rc.same_name)

    sites = []
    for s in f.get("sites") or []:
        ctx = (s.get("city") or "") + ", " + (s.get("country") or "")
        name, cc = s.get("name"), s.get("country_code")
        inst = (matched("sites", "site", name, ctx) or {
            "id": None, "display_name": name, "ror": None, "country_code": cc, "type": None, "lineage": []}) if name else None
        sites.append({"institution": inst, "raw_institution_name": name, "city": s.get("city"), "country_code": cc})
    countries = sorted({s["country_code"] for s in sites if s["country_code"]} | {c for c in f.get("countries") or [] if c}
                       | set(m.get("extra_countries", [])))

    interventions, seen = [], set()
    for i in f.get("interventions") or []:
        name, t = _short(i.get("name")), i.get("type")
        if (not name and not t) or (t, name) in seen:
            continue
        seen.add((t, name))
        interventions.append({"display_name": name,
                              "type": rc.vocab("intervention-types", t, t.replace("-", " ").capitalize()) if t else None,
                              "other_names": [x for x in map(_short, i.get("other_names") or []) if x]})
    conditions = list(dict.fromkeys(c for c in map(_short, f.get("conditions") or []) if c))

    ids = {"openalex": m.get("id", "https://openalex.org/R_TBD"), f["registry"]: f["number"]}   # only numbers we hold
    ids.update(m.get("ids", {}))
    for r in regs[1:]:
        ids.setdefault(r["id"].split(":", 1)[0], r["registration_number"])
    doi = next((r["doi"] for r in regs if r.get("doi")), None)
    if doi:
        ids = {"openalex": ids["openalex"], "doi": doi, **{k: v for k, v in ids.items() if k not in ("openalex", "doi")}}
    first_reg = min((r["registration_date"] for r in regs if r.get("registration_date")), default=None)
    first_results = min((r["results_posted_date"] for r in regs if r.get("results_posted_date")), default=None)
    shown = {rc.norm_title(f["title"]), rc.norm_title(f.get("scientific_title"))}
    alt = list(m.get("alternate_titles", []))
    for r in regs[1:]:
        nt = rc.norm_title(r.get("display_name"))
        if nt and not any(rc.same_title(nt, x) for x in shown | {rc.norm_title(a) for a in alt}):
            alt.append(r["display_name"])

    institutions = {}   # sites last, so a list view capped at 100 drops only site-only ones
    for inst in ([x["institution"] for x in sponsors] + [i for inv in investigators for i in inv["institutions"]]
                 + [x["institution"] for x in sites]):
        if inst and inst.get("id"):
            institutions.setdefault(inst["id"], dict(inst))
    by_id = lambda xs: sorted(set(xs), key=lambda w: int(w.rsplit("/", 1)[1][1:]))  # noqa: E731 (hash-stable)
    rw, pw, refw = (by_id(m.get(k, [])) for k in ("results_works", "protocol_works", "referenced_works"))
    y = lambda d_: int(d_[:4]) if d_ else None  # noqa: E731
    # contract v2.6: a national register's own status, dates and size say nothing of the whole trial
    wide = not f.get("national")
    top = {k: (v if wide else (None, None, None)) for k, v in when.items()}
    sd_, pd_, cd_ = top["start"], top["primary_completion"], top["completion"]
    mk = f.get("masking") if interventional else None
    masked = (mk > 0) if mk is not None else (f.get("is_masked") if interventional else None)
    return rc.scrub_emails({
        "id": ids["openalex"],
        "doi": doi,
        "registration_number": f["number"],
        "display_name": rc.clean_title(f["title"]),
        "scientific_title": rc.clean_title(f.get("scientific_title")) or None,
        "acronym": _short(f.get("acronym")) or m.get("acronym"),
        "alternate_titles": alt,
        "registration_year": y(first_reg),
        "registration_date": first_reg,
        "ids": ids,
        "secondary_ids": secondary_ids(f),
        "primary_registration": reg,
        "study_designs": sd,
        "phases": phases,
        "masking": mk,
        "is_masked": masked,
        "status": st_obj if wide else None,
        "last_known_status": last_known if wide else None,
        "status_verified_date": None, "status_verified_date_precision": None,
        "start_year": y(sd_[0]), "start_date": sd_[0], "start_date_precision": sd_[1], "start_date_is_estimated": sd_[2],
        "primary_completion_year": y(pd_[0]), "primary_completion_date": pd_[0],
        "primary_completion_date_precision": pd_[1], "primary_completion_date_is_estimated": pd_[2],
        "completion_year": y(cd_[0]), "completion_date": cd_[0], "completion_date_precision": cd_[1],
        "completion_date_is_estimated": cd_[2],
        "results_posted_year": y(first_results), "results_posted_date": first_results,
        "enrollment": enrollment if wide else f.get("enrollment_trial_wide"),
        "enrollment_is_estimated": enr_est if wide else True if f.get("enrollment_trial_wide") else None,
        "investigators_count": len(investigators),
        "investigators": investigators,
        "sponsors": sponsors,
        "sites_count": len(sites),
        "sites": sites,
        "institutions": list(institutions.values()),
        "countries": countries,
        "countries_distinct_count": len(countries),
        "institutions_distinct_count": len(institutions),
        "conditions": conditions,
        "conditions_mesh": [],
        "interventions": interventions,
        "arms": [],
        "primary_outcomes_count": 0, "primary_outcomes": [],
        "secondary_outcomes_count": 0, "secondary_outcomes": [],
        "other_outcomes_count": 0, "other_outcomes": [],
        "eligibility": eligibility(f.get("eligibility")),
        "cited_by_count": m.get("cited_by_count", 0),
        "primary_topic": None, "topics": [], "keywords": [],
        "mesh": [],
        "registrations_count": len(regs),
        "registrations": regs,
        "sustainable_development_goals": [],
        "awards": sorted(m.get("awards", []), key=lambda a: a["id"]),
        "funders": sorted(m.get("funders", []), key=lambda x: x["id"]),
        "results_works_count": len(rw), "results_works": rw,
        "protocol_works_count": len(pw), "protocol_works": pw,
        "referenced_works_count": len(refw), "referenced_works": refw,
        "counts_by_year": m.get("counts_by_year", []),
        "has_content": {"markdown": False},
        "content_urls": None,
        "updated_date": "2027-01-15T03:00:00",
        "created_date": "2027-01-15",
    })


NO_CODE = re.compile(r"^\W*(?:n\W?a|none|nil|null|unknown|unspecified|not\b.*|no\b.*|tb[acd]|pending|protocol|version\b.*|"
                     r"keine?\b.*|aucune?\b.*|ningun[oa]?\b.*|sin\b.*)\W*$", re.I)


def _secondary(f):
    """[(id, type)] as printed, once each, the sponsor's protocol codes first. A value with no digit is a placeholder,
    unless it is a protocol code that reads as a name ("OPTIMISE")."""
    # the record's own number isn't a second one, unless it is also another register's (ECLAIRE files under EU numbers)
    rows, seen = [], set() if registry_number(f["number"])[0] not in (None, f["registry"]) else {f["number"].upper()}
    for s in sorted(f.get("secondary") or [], key=lambda s: s.get("type") != "protocol"):   # stable: registry order kept
        v = re.sub(r"\s+", " ", s.get("id") or "").strip(" ,;.")
        named = s.get("type") == "protocol" and len(v) >= 4 and not NO_CODE.match(v)
        if (re.search(r"\d", v) or named) and len(v) <= PROSE_CHARS and v.upper() not in seen:
            seen.add(v.upper())
            rows.append((v, s.get("type")))
    return rows


def secondary_ids(f):
    return [v for v, _ in _secondary(f)]


def registry_number(value, typ=None):
    """(registry key, number) when a printed value is a registry's number, else (None, None). A grant code isn't one."""
    if GRANT_TYPE.search(typ or ""):
        return None, None
    v = re.sub(r"[\s;,.]+$", "", (value or "").strip()).replace(" ", "")
    mt = EUCTR_NUMBER.match(v)   # the WHO portal's spelling of an EudraCT number: EUCTR2007-005793-31-NL
    if mt:
        return "eudract", mt.group(1)
    if NCT_NUMBER.match(v.upper()):
        return (None, None) if v.upper() == "NCT00000000" else ("nct", v.upper())   # a placeholder, not a trial
    got = rc.ids_from_secondary([{"id": v, "type": "CTIS" if (typ or "").lower() == "ctis" else None}])
    return next(iter(got.items())) if got else (None, None)


FRENCH_FILE = re.compile(r"^\d{4}-A\d{5}-\d{2}$")


def pair_number(value, typ=None):
    """registry_number(), plus the French file number (ID-RCB, `2020-A01234-56`) as France's register's: ECLAIRE files
    studies under it. Only for pairing: a record that prints one is not thereby in ECLAIRE."""
    key, number = registry_number(value, typ)
    v = re.sub(r"[\s;,.]+$", "", (value or "").strip()).upper()
    return ("eclaire", v) if key is None and not GRANT_TYPE.search(typ or "") and FRENCH_FILE.match(v) else (key, number)


def slots(f):
    """Silver's typed facts (silver.SLOTS_SCHEMA); record_index: the item's place in the rendered list, or None."""
    sponsors = _sponsors(f)
    org = [(k, s) for k, s in enumerate(sponsors)]
    kept = {i: n for n, (i, _) in enumerate(_people(f, sponsors))}
    secondary = []
    for v, ty in _secondary(f):
        k, n = registry_number(v, ty)
        secondary.append({"id": v, "type": ty, "domain": None, "link": None, "registry": k, "number": n})
    cls = lambda s: "INDIV" if s.get("person") else s.get("class")  # noqa: E731 (INDIV: never matched to an institution)
    return {
        "study_type": f.get("study_type"),
        "lead_sponsor": ({"raw_institution_name": sponsors[0]["name"], "class": cls(sponsors[0]),
                          "ror": sponsors[0].get("ror")} if sponsors else None),
        "collaborators": [{"position": k, "raw_institution_name": s["name"], "class": cls(s), "record_index": k - 1,
                           "ror": s.get("ror")} for k, s in org if k > 0],
        "officials": [{"position": i, "raw_author_name": p.get("name"), "role": p.get("role"),
                       "affiliation": p.get("affiliation"), "record_index": kept.get(i), "raw_orcid": p.get("orcid")}
                      for i, p in enumerate(f.get("investigators") or []) if (p.get("name") or "").strip()],
        "funders": [{"position": i, "raw_funder_name": n} for i, n in enumerate(f.get("funders") or []) if n],
        "sites": [{"position": i, "raw_institution_name": s.get("name"), "city": s.get("city"), "state": s.get("state"),
                   "zip": s.get("zip"), "country": s.get("country"), "country_code": s.get("country_code"),
                   "lat": None, "lon": None, "recruitment_status": None} for i, s in enumerate(f.get("sites") or [])],
        "secondary_ids": secondary,
        "references": [{"pmid": r.get("pmid"), "doi": r.get("doi"), "type": r.get("type"), "citation": None}
                       for r in f.get("references") or [] if r.get("pmid") or r.get("doi")],
        "has_results": bool(f.get("has_results") or f.get("results_posted_date")),
    }


def parsed(f):
    """(facts, record, slots), as silver asks of a parser. A registration with no title can't be served: no record."""
    if not (f.get("title") or "").strip():
        return f, None, None
    return f, render(f), slots(f)


def side(f):
    """What the pair rule and judge read of one registration (sources/registry_pairs)."""
    nums = {}
    for v, ty in _secondary(f):
        k, n = pair_number(v, ty)
        if k and n not in nums.setdefault(k, []):
            nums[k].append(n)
    sponsors = _sponsors(f)
    return {"registry": f["registry"], "number": f["number"], "cites": nums, "title": f["title"],
            "sci": f.get("scientific_title"), "acronym": _short(f.get("acronym")),
            "sponsors": [s["name"] for s in sponsors],
            "protocol": [v for v, ty in _secondary(f) if ty == "protocol"],
            "applicant": f.get("applicant")}   # who filed it: often a contract firm, so never a sponsor, but a clue
