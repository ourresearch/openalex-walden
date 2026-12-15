"""Parse one ORCID v3.0 record file (the public summary XML ORCID serves per iD) into one row of openalex.orcid.records
(oxjob #3536). Pure Python so it runs in Spark tasks and in tests alike; spark_schema() builds the matching Spark type."""
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

ERROR_STATUS = {"9007": "deprecated", "9018": "locked", "9044": "deactivated"}
AFFILIATION_SECTIONS = {
    "employments": "employment", "educations": "education", "qualifications": "qualification",
    "invited-positions": "invited_position", "distinctions": "distinction", "memberships": "membership",
    "services": "service",
}
ORCID_ID = re.compile(r"\d{4}-\d{4}-\d{4}-\d{3}[\dX]")
DOI_PREFIX = re.compile(r"^(https?://(dx\.)?doi\.org/|doi:\s*)", re.I)


def _l(e):
    return e.tag.rsplit("}", 1)[-1]


def _ch(e, *names):
    for n in names:
        if e is None:
            return None
        e = next((c for c in e if _l(c) == n), None)
    return e


def _all(e, name):
    return [c for c in e if _l(c) == name] if e is not None else []


def _tx(e, *names):
    e = _ch(e, *names) if names else e
    if e is None or e.text is None:
        return None
    t = e.text.strip()
    return t or None


def _ts(e, *names):
    t = _tx(e, *names)
    if not t:
        return None
    try:
        return datetime.fromisoformat(t.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    except ValueError:
        return None


def _fuzzy(e):
    if e is None:
        return None
    parts = [_tx(e, p) for p in ("year", "month", "day")]
    out = []
    for p in parts:
        if not p:
            break
        out.append(p)
    return "-".join(out) or None


def _int(v):
    return int(v) if v is not None and v.lstrip("-").isdigit() else None


def _source(e):
    s = _ch(e, "source")
    if s is None:
        return None
    return {
        "name": _tx(s, "source-name"),
        "client_id": _tx(s, "source-client-id", "path"),
        "orcid": _tx(s, "source-orcid", "path"),
        "assertion_origin_name": _tx(s, "assertion-origin-name"),
        "assertion_origin_orcid": _tx(s, "assertion-origin-orcid", "path"),
        "assertion_origin_client_id": _tx(s, "assertion-origin-client-id", "path"),
    }


def _ext_ids(e):
    return [{
        "type": _tx(x, "external-id-type"),
        "value": _tx(x, "external-id-value"),
        "normalized": _tx(x, "external-id-normalized"),
        "url": _tx(x, "external-id-url"),
        "relationship": _tx(x, "external-id-relationship"),
    } for x in _all(e, "external-id")]


def _org(o):
    d = _ch(o, "disambiguated-organization")
    return {
        "org_name": _tx(o, "name"),
        "org_id": _tx(d, "disambiguated-organization-identifier"),
        "org_id_type": _tx(d, "disambiguation-source"),
        "city": _tx(o, "address", "city"),
        "region": _tx(o, "address", "region"),
        "country": _tx(o, "address", "country"),
    }


def _item(e):
    return {
        "put_code": _int(e.get("put-code")),
        "source": _source(e),
        "created_date": _ts(e, "created-date"),
        "last_modified_date": _ts(e, "last-modified-date"),
    }


def _doi(ext_ids):
    for x in ext_ids:
        if (x["type"] or "").lower() == "doi" and (x["relationship"] or "self") == "self":
            v = x["normalized"] or x["value"]
            if v:
                v = DOI_PREFIX.sub("", v.strip()).lower()
                if v.startswith("10."):
                    return v
    return None


def _empty(orcid, status, **kw):
    row = {f: None for f in FIELDS}
    row.update(orcid=orcid, status=status, **kw)
    for f in LIST_FIELDS:
        row[f] = []
    return row


def parse(orcid, xml_text):
    """One records row for one record file. Never raises: unreadable files come back with status 'unreadable'."""
    try:
        root = ET.fromstring(xml_text.encode("utf-8") if isinstance(xml_text, str) else xml_text)
    except ET.ParseError as e:
        return _empty(orcid, "unreadable", error_message=str(e)[:200])
    if _l(root) == "error":
        msg = _tx(root, "developer-message")
        status = ERROR_STATUS.get(_tx(root, "error-code") or "", "error")
        moved = None
        if status == "deprecated":
            ids = [i for i in ORCID_ID.findall(_tx(root, "user-message") or msg or "") if i != orcid]
            moved = ids[0] if ids else None
        return _empty(orcid, status, deprecated_to=moved, error_message=msg)
    if _l(root) != "record":
        return _empty(orcid, "unreadable", error_message=f"root element {_l(root)}")

    hist, person, acts = _ch(root, "history"), _ch(root, "person"), _ch(root, "activities-summary")
    name = _ch(person, "name")
    row = _empty(orcid, "active")
    row.update(
        created_date=_ts(hist, "submission-date"),
        last_modified_date=_ts(hist, "last-modified-date"),
        claimed=(_tx(hist, "claimed") or "").lower() == "true" if _tx(hist, "claimed") else None,
        verified_email=(_tx(hist, "verified-email") or "").lower() == "true" if _tx(hist, "verified-email") else None,
        creation_method=_tx(hist, "creation-method"),
        given_names=_tx(name, "given-names"),
        family_name=_tx(name, "family-name"),
        credit_name=_tx(name, "credit-name"),
        biography=_tx(person, "biography", "content"),
        other_names=[v for v in (_tx(o, "content") for o in _all(_ch(person, "other-names"), "other-name")) if v],
        keywords=[v for v in (_tx(k, "content") for k in _all(_ch(person, "keywords"), "keyword")) if v],
        countries=[v for v in (_tx(a, "country") for a in _all(_ch(person, "addresses"), "address")) if v],
        urls=[{"name": _tx(u, "url-name"), "url": _tx(u, "url")} for u in _all(_ch(person, "researcher-urls"), "researcher-url")],
        emails=[v for v in (_tx(m, "email") for m in _all(_ch(person, "emails"), "email")) if v],
        external_ids=[{
            "type": _tx(x, "external-id-type"), "value": _tx(x, "external-id-value"), "url": _tx(x, "external-id-url"),
            "relationship": _tx(x, "external-id-relationship"), "source": _source(x),
        } for x in _all(_ch(person, "external-identifiers"), "external-identifier")],
    )

    affs = []
    for section, kind in AFFILIATION_SECTIONS.items():
        for g in _all(_ch(acts, section), "affiliation-group"):
            for s in g:
                if not _l(s).endswith("-summary"):
                    continue
                affs.append(dict(
                    section=kind, department=_tx(s, "department-name"), role=_tx(s, "role-title"),
                    start_date=_fuzzy(_ch(s, "start-date")), end_date=_fuzzy(_ch(s, "end-date")), url=_tx(s, "url"),
                    external_ids=_ext_ids(_ch(s, "external-ids")), **_org(_ch(s, "organization")), **_item(s)))
    row["affiliations"] = affs

    works = []
    for gi, g in enumerate(_all(_ch(acts, "works"), "group")):
        for w in _all(g, "work-summary"):
            ext = _ext_ids(_ch(w, "external-ids"))
            works.append(dict(
                group_index=gi, display_index=_int(w.get("display-index")), type=_tx(w, "type"),
                title=_tx(w, "title", "title"), subtitle=_tx(w, "title", "subtitle"), journal_title=_tx(w, "journal-title"),
                publication_date=_fuzzy(_ch(w, "publication-date")), doi=_doi(ext), external_ids=ext, url=_tx(w, "url"),
                **_item(w)))
    row["works"] = works

    fundings = []
    for gi, g in enumerate(_all(_ch(acts, "fundings"), "group")):
        for f in _all(g, "funding-summary"):
            fundings.append(dict(
                group_index=gi, type=_tx(f, "type"), title=_tx(f, "title", "title"),
                start_date=_fuzzy(_ch(f, "start-date")), end_date=_fuzzy(_ch(f, "end-date")), url=_tx(f, "url"),
                external_ids=_ext_ids(_ch(f, "external-ids")), **_org(_ch(f, "organization")), **_item(f)))
    row["fundings"] = fundings

    reviews = []
    for g in _all(_ch(acts, "peer-reviews"), "group"):
        for pg in _all(g, "peer-review-group"):
            for r in _all(pg, "peer-review-summary"):
                org = _org(_ch(r, "convening-organization"))
                reviews.append(dict(
                    role=_tx(r, "reviewer-role"), review_type=_tx(r, "review-type"),
                    completion_date=_fuzzy(_ch(r, "completion-date")), review_group_id=_tx(r, "review-group-id"),
                    review_url=_tx(r, "review-url"), external_ids=_ext_ids(_ch(r, "external-ids")),
                    org_name=org["org_name"], org_id=org["org_id"], org_id_type=org["org_id_type"], country=org["country"],
                    **_item(r)))
    row["peer_reviews"] = reviews

    resources = []
    for g in _all(_ch(acts, "research-resources"), "group"):
        for r in _all(g, "research-resource-summary"):
            p = _ch(r, "proposal")
            resources.append(dict(
                title=_tx(p, "title", "title"),
                hosts=[{k: v for k, v in _org(o).items() if k in ("org_name", "org_id", "org_id_type", "country")}
                       for o in _all(_ch(p, "hosts"), "organization")],
                start_date=_fuzzy(_ch(p, "start-date")), end_date=_fuzzy(_ch(p, "end-date")), url=_tx(p, "url"),
                external_ids=_ext_ids(_ch(p, "external-ids")), **_item(r)))
    row["research_resources"] = resources
    return row


LIST_FIELDS = ["other_names", "keywords", "countries", "urls", "emails", "external_ids", "affiliations", "works",
               "fundings", "peer_reviews", "research_resources"]
FIELDS = ["orcid", "status", "deprecated_to", "error_message", "created_date", "last_modified_date", "claimed",
          "verified_email", "creation_method", "given_names", "family_name", "credit_name", "biography"] + LIST_FIELDS


def spark_schema():
    from pyspark.sql import types as T
    S, A, STR, LNG, INT, TS, BOOL = T.StructType, T.ArrayType, T.StringType(), T.LongType(), T.IntegerType(), T.TimestampType(), T.BooleanType()

    def F(n, t):
        return T.StructField(n, t, True)

    SOURCE = S([F(n, STR) for n in ("name", "client_id", "orcid", "assertion_origin_name", "assertion_origin_orcid",
                                    "assertion_origin_client_id")])
    EXT = A(S([F(n, STR) for n in ("type", "value", "normalized", "url", "relationship")]))
    ITEM = [F("put_code", LNG), F("source", SOURCE), F("created_date", TS), F("last_modified_date", TS)]
    ORG = [F(n, STR) for n in ("org_name", "org_id", "org_id_type", "city", "region", "country")]
    return S([
        F("orcid", STR), F("status", STR), F("deprecated_to", STR), F("error_message", STR),
        F("created_date", TS), F("last_modified_date", TS), F("claimed", BOOL), F("verified_email", BOOL),
        F("creation_method", STR), F("given_names", STR), F("family_name", STR), F("credit_name", STR), F("biography", STR),
        F("other_names", A(STR)), F("keywords", A(STR)), F("countries", A(STR)),
        F("urls", A(S([F("name", STR), F("url", STR)]))), F("emails", A(STR)),
        F("external_ids", A(S([F(n, STR) for n in ("type", "value", "url", "relationship")] + [F("source", SOURCE)]))),
        F("affiliations", A(S([F("section", STR)] + ORG + [F("department", STR), F("role", STR), F("start_date", STR),
                                                          F("end_date", STR), F("url", STR), F("external_ids", EXT)] + ITEM))),
        F("works", A(S([F("group_index", INT), F("display_index", INT), F("type", STR), F("title", STR), F("subtitle", STR),
                        F("journal_title", STR), F("publication_date", STR), F("doi", STR), F("external_ids", EXT),
                        F("url", STR)] + ITEM))),
        F("fundings", A(S([F("group_index", INT), F("type", STR), F("title", STR)] + ORG +
                          [F("start_date", STR), F("end_date", STR), F("url", STR), F("external_ids", EXT)] + ITEM))),
        F("peer_reviews", A(S([F("role", STR), F("review_type", STR), F("completion_date", STR), F("review_group_id", STR),
                               F("review_url", STR), F("external_ids", EXT), F("org_name", STR), F("org_id", STR),
                               F("org_id_type", STR), F("country", STR)] + ITEM))),
        F("research_resources", A(S([F("title", STR),
                                     F("hosts", A(S([F(n, STR) for n in ("org_name", "org_id", "org_id_type", "country")]))),
                                     F("start_date", STR), F("end_date", STR), F("url", STR), F("external_ids", EXT)] + ITEM))),
    ])


def as_tuple(row, schema):
    """Order a parsed row (nested dicts) to match a Spark StructType, for createDataFrame without per-row inference."""
    from pyspark.sql import types as T

    def conv(v, t):
        if v is None:
            return None
        if isinstance(t, T.StructType):
            return tuple(conv(v.get(f.name), f.dataType) for f in t.fields)
        if isinstance(t, T.ArrayType):
            return [conv(x, t.elementType) for x in v]
        return v
    return conv(row, schema)
