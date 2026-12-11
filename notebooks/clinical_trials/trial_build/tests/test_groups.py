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
        "inst_rows", "auth_rows", "awards", "funders", "links"]


def render(rows):
    files = silver.parser_bundle(LIB, set(PARSERS.values()))
    out = list(gold._rerender(files, PARSERS)(iter([pd.DataFrame(rows, columns=COLS)])))[0]
    return [json.loads(x) for x in out.record]


def nct(number):
    study, rec, _ = cp.parse(open(os.path.join(G, f"{number}.json")).read())
    return study, rec


def row(i, number, study, rec, members=None, grouped=None, awards=None):
    # members arrive as gold's SQL builds them: a JSON list of {registration_id, record (JSON text), awards, funders}
    mem = [{"registration_id": x["primary_registration"]["id"], "record": json.dumps(x),
            "awards": (x.get("_awards") or None), "funders": None} for x in members or []]
    return (i, None, "nct", f"nct:{number}", json.dumps(study), json.dumps(rec),
            json.dumps(mem) if members is not None else None, json.dumps(grouped) if grouped else None,
            None, None, json.dumps(awards) if awards is not None else None, None, None)


def test_served_member_adds_only_the_unions():
    study, alone = nct("NCT01792934")
    _, member, _ = pi.parse(open(os.path.join(G, "ISRCTN15067672.xml")).read())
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
    served = [dict(s, served=True) if s["registry"] == "isrctn" else s for s in sources]  # as on launch night
    keep = silver.keep_clause(served)
    assert "(registry = 'isrctn' AND (rights = 'cc0'))" in keep
    assert "isrctn-permission" not in keep and "isrctn' AND (rights IS NULL" not in keep
    assert silver.keep_clause(sources).count("isrctn") == 0  # today: ISRCTN isn't served at all


def test_a_partner_beside_a_served_member_still_adds_only_its_number():
    """v1 holds two registrations at most, but a group under review can carry a member and a partner: the rule holds."""
    study, alone = nct("NCT01792934")
    _, member, _ = pi.parse(open(os.path.join(G, "ISRCTN15067672.xml")).read())
    (with_member,) = render([row(1, "NCT01792934", study, alone, members=[member])])
    (got,) = render([row(1, "NCT01792934", study, alone, members=[member], grouped={"anzctr": "ACTRN12600000000000"})])
    assert got["ids"]["anzctr"] == "ACTRN12600000000000"
    assert dict(got, ids=None) == dict(with_member, ids=None)


def test_member_awards_join_the_leads_and_order_is_fixed():
    study, alone = nct("NCT01792934")
    _, member, _ = pi.parse(open(os.path.join(G, "ISRCTN15067672.xml")).read())
    lead_award = {"id": "https://openalex.org/G1", "display_name": "lead grant"}
    member_award = {"id": "https://openalex.org/G2", "display_name": "member grant"}
    a = render([row(1, "NCT01792934", study, alone, members=[dict(member, _awards=[member_award, lead_award])],
                    awards=[lead_award])])[0]
    assert [x["id"] for x in a["awards"]] == ["https://openalex.org/G1", "https://openalex.org/G2"]  # once each
    b = render([row(1, "NCT01792934", study, alone, members=[dict(member, _awards=[member_award, lead_award])],
                    awards=[lead_award])])[0]
    assert a == b


def test_member_matches_arrive_as_lists_or_json_text():
    """gold's SQL nests members' awards as arrays; a JSON-text column must work the same, one entry per award id."""
    study, alone = nct("NCT01792934")
    _, member, _ = pi.parse(open(os.path.join(G, "ISRCTN15067672.xml")).read())
    lead_award = {"id": "https://openalex.org/G1", "display_name": "lead grant"}
    same_award_other_text = {"id": "https://openalex.org/G1", "display_name": "lead grant (as the member lists it)"}
    r = row(1, "NCT01792934", study, alone, members=[member], awards=[lead_award])
    mem = json.loads(r[6])
    mem[0]["awards"] = json.dumps([same_award_other_text])
    (got,) = render([r[:6] + (json.dumps(mem),) + r[7:]])
    assert got["awards"] == [lead_award]
