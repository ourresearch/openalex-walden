"""Grouped registrations in gold (oxjob #3257, work/GROUPING.md): a served member adds the SCHEMA unions; a partner
whose rights aren't cleared adds its number to ids and nothing else (#3255's rule), and never reaches silver.

Fixtures in groups/: NCT01792934 with its cc0 ISRCTN15067672, and NCT00002163, whose ISRCTN partner (ISRCTN53707238)
is permission-only, so only its number is here."""
import json
import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
LIB = os.path.join(HERE, "..", "lib")
ISRCTN = os.path.join(HERE, "..", "..", "sources", "isrctn")
sys.path[:0] = [LIB, ISRCTN]
import ctgov_parse as cp  # noqa: E402
import gold  # noqa: E402
import parse_isrctn as pi  # noqa: E402
import silver  # noqa: E402

G = os.path.join(HERE, "groups")
PARSERS = {"nct": "ctgov_parse", "isrctn": "parse_isrctn"}
COLS = ["id", "created_at", "registry", "registration_id", "study", "record", "member_records", "grouped_ids",
        "inst_rows", "auth_rows", "awards", "funders", "links", "copy_dois"]


def render(rows):
    files = silver.parser_bundle(LIB, set(PARSERS.values()))
    out = list(gold._rerender(files, PARSERS)(iter([pd.DataFrame(rows, columns=COLS)])))[0]
    return [json.loads(x) for x in out.record]


def nct(number):
    study, rec, _ = cp.parse(open(os.path.join(G, f"{number}.json")).read())
    return study, rec


def isrctn(number):
    _, rec, _ = pi.parse(open(os.path.join(G, f"{number}.xml")).read())
    return rec


def row(i, number, study, rec, members=None, grouped=None, awards=None, copies=None):
    # members arrive as gold's SQL builds them: a JSON list of {registration_id, record (JSON text), awards, funders}
    mem = [{"registration_id": x["primary_registration"]["id"], "record": json.dumps(x),
            "awards": (x.get("_awards") or None), "funders": None} for x in members or []]
    return (i, None, "nct", f"nct:{number}", json.dumps(study), json.dumps(rec),
            json.dumps(mem) if members is not None else None, json.dumps(grouped) if grouped else None,
            None, None, json.dumps(awards) if awards is not None else None, None, None,
            json.dumps(copies) if copies else None)


def test_served_member_adds_only_the_unions():
    study, alone = nct("NCT01792934")
    member = isrctn("ISRCTN15067672")
    (got,) = render([row(1, "NCT01792934", study, alone, members=[member])])
    assert [r["id"] for r in got["registrations"]] == ["nct:NCT01792934", "isrctn:ISRCTN15067672"]
    assert got["registrations_count"] == 2 and got["primary_registration"]["id"] == "nct:NCT01792934"
    assert got["ids"]["isrctn"] == "ISRCTN15067672" and got["ids"]["nct"] == "NCT01792934"
    unions = {"ids", "doi", "registrations", "registrations_count", "registration_date", "results_posted_date",
              "countries", "countries_distinct_count", "alternate_titles", "funders", "awards"}
    for k in alone:  # every other top-level value is the lead's own
        if k not in unions:
            assert got[k] == alone[k], k
    assert set(alone["countries"]) <= set(got["countries"])


def test_permission_partner_adds_its_number_and_nothing_else():
    study, alone = nct("NCT00002163")
    assert alone["ids"].get("isrctn") != "ISRCTN53707238"
    (got,) = render([row(1, "NCT00002163", study, alone, grouped={"isrctn": "ISRCTN53707238"})])
    assert got["ids"]["isrctn"] == "ISRCTN53707238"
    assert got["registrations_count"] == 1
    assert {k: v for k, v in got.items() if k != "ids"} == {k: v for k, v in alone.items() if k != "ids"}


def test_a_lead_number_is_never_overwritten_by_a_partner():
    study, alone = nct("NCT00002163")
    (got,) = render([row(1, "NCT00002163", study, alone, grouped={"nct": "NCT99999999"})])
    assert got["ids"]["nct"] == "NCT00002163"


def test_rights_not_cleared_never_leave_bronze():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "ingest", "lib"))
    import load_rules as lr
    sources = lr.read_sources(os.path.join(HERE, "..", "..", "ingest", "sources.csv"))
    # today: ISRCTN is served, both rights values cleared (#3243, 11 Dec 2026); a row with no rights value never passes
    keep = silver.keep_clause(sources)
    assert "(registry = 'isrctn' AND (rights = 'cc0' OR rights = 'isrctn-permission'))" in keep
    assert "isrctn' AND (rights IS NULL" not in keep
    # a rights value taken off the row, and a registry not served, both stay in bronze
    cc0 = silver.keep_clause([dict(s, rights_cleared=["cc0"]) if s["registry"] == "isrctn" else s for s in sources])
    assert "(registry = 'isrctn' AND (rights = 'cc0'))" in cc0 and "isrctn-permission" not in cc0
    off = silver.keep_clause([dict(s, served=False) if s["registry"] == "isrctn" else s for s in sources])
    assert "isrctn" not in off and "nct" in off


def test_a_partner_beside_a_served_member_still_adds_only_its_number():
    """v1 holds two registrations at most, but a group under review can carry a member and a partner: the rule holds."""
    study, alone = nct("NCT01792934")
    member = isrctn("ISRCTN15067672")
    (with_member,) = render([row(1, "NCT01792934", study, alone, members=[member])])
    (got,) = render([row(1, "NCT01792934", study, alone, members=[member], grouped={"anzctr": "ACTRN12600000000000"})])
    assert got["ids"]["anzctr"] == "ACTRN12600000000000"
    assert dict(got, ids=None) == dict(with_member, ids=None)


def test_member_awards_join_the_leads_once_each():
    study, alone = nct("NCT01792934")
    member = isrctn("ISRCTN15067672")
    lead_award = {"id": "https://openalex.org/G1", "display_name": "lead grant"}
    member_award = {"id": "https://openalex.org/G2", "display_name": "member grant"}
    a = render([row(1, "NCT01792934", study, alone, members=[dict(member, _awards=[member_award, lead_award])],
                    awards=[lead_award])])[0]
    assert [x["id"] for x in a["awards"]] == ["https://openalex.org/G1", "https://openalex.org/G2"]  # once each


def test_a_member_award_already_on_the_lead_is_listed_once():
    """One entry per award id, whatever text the member's copy carries."""
    study, alone = nct("NCT01792934")
    member = isrctn("ISRCTN15067672")
    lead_award = {"id": "https://openalex.org/G1", "display_name": "lead grant"}
    same_award_other_text = {"id": "https://openalex.org/G1", "display_name": "lead grant (as the member lists it)"}
    r = row(1, "NCT01792934", study, alone, members=[member], awards=[lead_award])
    mem = json.loads(r[6])
    mem[0]["awards"] = [same_award_other_text]
    (got,) = render([r[:6] + (json.dumps(mem),) + r[7:]])
    assert got["awards"] == [lead_award]


def test_registry_copy_dois_join_secondary_ids_once():
    """A Case Medical Research copy's DOI moves to its trial (SCHEMA § 1); nothing else changes."""
    study, alone = nct("NCT01792934")
    doi = "10.31525/ct1-nct01792934"
    (got,) = render([row(1, "NCT01792934", study, alone, copies=[doi, doi])])
    (plain,) = render([row(1, "NCT01792934", study, alone)])
    assert got["secondary_ids"] == plain["secondary_ids"] + [doi]
    assert dict(got, secondary_ids=None) == dict(plain, secondary_ids=None)


def test_every_registry_we_could_switch_on_passes_the_rights_check():
    """Switching a registry on is one word in sources.csv: its rights values must already be ones silver accepts."""
    import load_rules
    rows = load_rules.read_sources(os.path.join(HERE, "..", "..", "ingest", "sources.csv"))
    clause = silver.keep_clause([dict(s, enabled=True, served=True) for s in rows])
    assert all(f"registry = '{s['registry']}'" in clause for s in rows) and "ogdl-tw-1.0" in clause
