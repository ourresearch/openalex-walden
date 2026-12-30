"""What the shown record leaves empty comes from the next record of the same grant (lib/next_record.py, oxjob #3524). Real SQL on DuckDB."""
import json
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
import next_record  # noqa: E402
from test_feed_twin import DuckC  # noqa: E402
from test_nih_fold import RecordingC, load  # noqa: E402

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")
PERSON = "STRUCT(given_name VARCHAR, family_name VARCHAR, orcid VARCHAR, role_start DATE, affiliation STRUCT(\"name\" VARCHAR, country VARCHAR, ids STRUCT(id VARCHAR, \"type\" VARCHAR, asserted_by VARCHAR)[]))"
TYPES = {"provenance": "VARCHAR", "display_name": "VARCHAR", "description": "VARCHAR", "funder_award_id": "VARCHAR", "amount": "DOUBLE", "currency": "VARCHAR",
         "funder_scheme": "VARCHAR", "start_date": "DATE", "end_date": "DATE", "start_year": "INT", "end_year": "INT", "lead_investigator": PERSON,
         "investigators": PERSON + "[]", "updated_date": "DATE"}


def person(family, place, country=None, ror=None):
    ids = [{"id": ror, "type": "ror", "asserted_by": "funder"}] if ror else None
    return {"given_name": "A", "family_name": family, "orcid": None, "role_start": None, "affiliation": {"name": place, "country": country, "ids": ids}}


def shown(own, *others, source="europepmc_grants", on=True):
    """The fields shown after fill(). own and others: {field: value}; others also rank (default 1) and, by their order, priority.
    same_number: a copy under the shown record's number, so one observation key; bindings_final keeps the shown record's only."""
    c = DuckC(); ex = c.db.execute
    c.config = {"next_record": ["europepmc_grants"] if on is True else on} if on else {}
    c.spark = types.SimpleNamespace(table=lambda name: types.SimpleNamespace(
        schema={"payload": types.SimpleNamespace(dataType=types.SimpleNamespace(fieldNames=lambda: list(TYPES)))}))
    ex(f"CREATE TABLE raw_observations (stable_id BIGINT, observation_key VARCHAR, is_direct BOOLEAN, source_rank INT, priority INT, payload STRUCT({','.join(f'{k} {t}' for k, t in TYPES.items())}))")
    for i, rec in enumerate([{"provenance": source, "display_name": "Own", **own}, *others]):
        rec = dict(rec); rank, sid, direct, key = rec.pop("rank", 1), rec.pop("grant", 1), rec.pop("direct", True), "o0" if rec.pop("same_number", False) else f"o{i}"
        for d in ("start", "end"):
            rec.setdefault(d + "_year", int(rec[d + "_date"][:4]) if rec.get(d + "_date") else None)
        ex(f"INSERT INTO raw_observations VALUES (?, ?, ?, ?, ?, {{{','.join(f'{chr(39)}{k}{chr(39)}: CAST(? AS {t})' for k, t in TYPES.items())}}})",
           [sid, key, direct, rank, 100 - i, *[rec.get(k) for k in TYPES]])
    ex("CREATE TABLE bindings_final AS SELECT * FROM raw_observations QUALIFY row_number() OVER (PARTITION BY observation_key ORDER BY priority DESC)=1")
    ex("CREATE TABLE meta AS SELECT stable_id, observation_key, payload FROM bindings_final WHERE observation_key='o0'")
    out = next_record.fill(c, "meta")
    (p,), = ex(f"SELECT payload FROM {out}").fetchall()
    assert list(p) == list(TYPES), "fields in order"
    return {k: str(v) if k.endswith("_date") and v else v for k, v in p.items()}


SITE = {"provenance": "telethon"}


def test_each_empty_field_comes_from_the_next_record_that_has_it():
    p = shown({"start_date": "2015-01-01"}, {**SITE, "description": "  ", "end_date": "2017-12-31", "amount": 5.0, "currency": "EUR"},
              {"provenance": "x_360giving", "rank": 3, "description": "A summary", "funder_scheme": "Project", "amount": 9.0, "currency": "GBP", "end_date": "2016-12-31"})
    assert (p["end_date"], p["end_year"], p["amount"], p["currency"], p["description"], p["funder_scheme"], p["start_date"], p["display_name"]) == (
        "2017-12-31", 2017, 5.0, "EUR", "A summary", "Project", "2015-01-01", "Own")


def test_a_value_it_has_stays():
    own = {"display_name": "Own", "description": "Own summary", "amount": 1.0, "currency": "GBP", "funder_scheme": "Own scheme", "start_date": "2015-01-01", "end_date": "2017-12-31"}
    p = shown(own, {**SITE, "display_name": "B", "description": "B", "amount": 2.0, "currency": "EUR", "funder_scheme": "B", "start_date": "2014-01-01", "end_date": "2017-06-30"})
    assert {k: p[k] for k in own} == own


def test_an_amount_without_a_currency_takes_none_from_elsewhere():
    assert shown({"amount": 1.0}, {**SITE, "amount": 2.0, "currency": "EUR"})["currency"] is None


@pytest.mark.parametrize("other, want", [
    ({**SITE, "end_date": "2019-06-30", "amount": 8.0, "currency": "EUR"}, ("2019-06-30", 2019, 8.0, "EUR")),        # extended, with more money
    ({**SITE, "end_date": "2019-06-30"}, ("2019-06-30", 2019, 1.0, "GBP")),
    ({**SITE, "end_date": "2017-12-31", "amount": 8.0, "currency": "EUR"}, ("2017-06-30", 2017, 1.0, "GBP")),         # the same year: a rounding
    ({"provenance": "x_360giving", "rank": 3, "end_date": "2019-06-30", "amount": 8.0}, ("2017-06-30", 2017, 1.0, "GBP")),   # not the funder's own list
    ({**SITE, "end_year": 2019, "amount": 8.0}, ("2017-06-30", 2017, 1.0, "GBP")),                                    # a year worked out from a length
])
def test_the_funders_own_list_extends_a_grant(other, want):
    p = shown({"start_date": "2015-01-01", "end_date": "2017-06-30", "amount": 1.0, "currency": "GBP"}, other)
    assert (p["end_date"], p["end_year"], p["amount"], p["currency"]) == want


def test_the_funders_row_under_a_misread_number_still_gives_its_end_and_amount():
    # NIHR's 17/04/34 is 17/04/2034 in our copy of its open data: a copy there (rank 3), with the figures NIHR keeps up to date
    own = {"funder_award_id": "17/04/34", "start_date": "2019-03-01", "end_date": "2022-11-30", "amount": 1279170.34, "currency": "GBP"}
    nihr = {"provenance": "nihr", "rank": 3, "funder_award_id": "17/04/2034", "start_date": "2019-03-01", "end_date": "2024-11-30", "amount": 1683949.84, "currency": "GBP"}
    got = lambda p: (p["funder_award_id"], p["end_date"], p["end_year"], p["amount"])
    assert got(shown(own, nihr)) == ("17/04/34", "2024-11-30", 2024, 1683949.84)
    assert got(shown(own, {**nihr, "end_date": "2022-11-30", "amount": 1200000.0})) == ("17/04/34", "2022-11-30", 2022, 1200000.0), "a lower amount too: NIHR corrected it"
    assert got(shown(own, {**nihr, "amount": None, "currency": None})) == ("17/04/34", "2024-11-30", 2024, 1279170.34)
    assert got(shown(own, {**nihr, "funder_award_id": "17/04/34"})) == ("17/04/34", "2022-11-30", 2022, 1279170.34), "only under a misread number"
    assert got(shown(own, {**nihr, "end_date": "2018-01-01"})) == ("17/04/34", "2022-11-30", 2022, 1279170.34), "never before the start"
    early = {**nihr, "start_date": None, "end_date": "2021-11-30"}
    assert shown({**own, "start_date": None, "start_year": 2022}, early)["end_year"] == 2022, "nor before a start known only by its year"
    assert shown({**own, "start_date": None}, {**SITE, "start_date": "2022-03-01"}, early)["end_date"] == "2022-11-30", "nor before a start filled from another record"


def test_a_gateway_record_known_only_from_papers_takes_the_councils_own_list():
    # BB/G023581/2: Gateway to Research wins for BBSRC and has only the number; BBSRC's list at Europe PMC (a copy there, rank 3) has the rest
    on = json.loads((ROOT / "config.prod.json").read_text())["next_record"]
    council = {"provenance": "europepmc_grants", "rank": 3, "display_name": "A title", "amount": 144806.0, "currency": "GBP", "end_date": "2012-09-07"}
    p = shown({"display_name": None}, council, source="gateway_to_research", on=on)
    assert (p["provenance"], p["display_name"], p["amount"], p["currency"], p["end_date"]) == ("gateway_to_research", "A title", 144806.0, "GBP", "2012-09-07")
    full = {"display_name": "UKRI's title", "amount": 1.0, "currency": "GBP", "end_date": "2010-01-01"}
    p = shown(full, council, source="gateway_to_research", on=on)
    assert {k: p[k] for k in full} == full, "Gateway's own values stay, a later end at the other list too"


def test_dates_are_never_the_wrong_way_round():
    p = shown({"end_date": "2012-06-30"}, {**SITE, "start_date": "2013-01-01", "end_date": "2012-06-30"})
    assert (p["start_date"], p["start_year"]) == (None, None)
    p = shown({"start_date": "2014-01-01"}, {**SITE, "end_date": "2013-01-01"})
    assert (p["end_date"], p["end_year"]) == (None, None)
    p = shown({}, {**SITE, "start_date": "2014-01-01", "end_date": "2013-01-01"})
    assert (p["start_date"], p["end_date"]) == ("2014-01-01", None)


def test_dates_within_one_year_are_compared_by_day():
    assert shown({"start_date": "2020-11-01"}, {**SITE, "end_date": "2020-03-10"})["end_date"] is None
    assert shown({"end_date": "2020-03-10"}, {**SITE, "start_date": "2020-11-01"})["start_date"] is None
    assert shown({"start_date": "2020-03-10"}, {**SITE, "end_date": "2020-11-01"})["end_date"] == "2020-11-01"


def test_a_copy_under_the_same_number_fills_too():
    # BS/04/001/16790: our copy of the British Heart Foundation's report has the amount, its list at Europe PMC doesn't
    p = shown({"start_date": "2004-01-01"}, {"provenance": "bhf_annual_reports", "same_number": True, "amount": 277198.0, "currency": "GBP"})
    assert (p["amount"], p["currency"]) == (277198.0, "GBP")


def test_years_without_dates_fill_too():
    p = shown({}, {"provenance": "bhf_annual_reports", "start_year": 2006, "end_year": 2009})
    assert (p["start_date"], p["start_year"], p["end_date"], p["end_year"]) == (None, 2006, None, 2009)


def test_the_lead_gets_the_institution_and_the_list_of_people_too():
    lead, two = person("Rossi", None), person("Bianchi", None)
    p = shown({"lead_investigator": lead, "investigators": [lead, two]}, {**SITE, "lead_investigator": person("Rossi", "Milano")})
    assert p["lead_investigator"]["affiliation"]["name"] == "Milano"
    assert [(x["family_name"], x["affiliation"]["name"]) for x in p["investigators"]] == [("Rossi", "Milano"), ("Bianchi", None)]


def test_no_lead_takes_the_next_records_lead_and_institution():
    # oxjob #3585: Gateway to Research's record of BB/D526745/2 names no PI (rank 1 for BBSRC); BBSRC's Europe PMC list names Hume
    hume, co = person("Hume", "Roslin Institute"), person("Bianchi", None)
    gtr = lambda own, lead: shown(own, {"provenance": "europepmc_grants", "rank": 3, "lead_investigator": lead}, source="gateway_to_research", on=["gateway_to_research"])
    p = gtr({"investigators": [co]}, hume)
    assert (p["lead_investigator"], [x["family_name"] for x in p["investigators"]]) == (hume, ["Hume", "Bianchi"]), "first, before the co-investigators"
    assert gtr({}, hume)["investigators"] == [hume]
    assert [x["family_name"] for x in gtr({"investigators": [co, person("Hume", None)]}, hume)["investigators"]] == ["Bianchi", "Hume"], "listed already: as listed"
    assert gtr({}, person(None, "Roslin Institute"))["lead_investigator"] is None, "an institution without a lead: none"
    assert gtr({"lead_investigator": person(None, None, "United Kingdom")}, hume)["lead_investigator"]["family_name"] is None, "a country shown needs one brought"


def test_an_institution_brings_its_country_or_stays_away():
    # Gateway to Research says "United Kingdom" for every lead and names no institution; 972 of the councils' own records name one without a country, about 60 of them abroad
    own = {"lead_investigator": person("Rossi", None, "United Kingdom")}
    got = lambda mine, other: shown(mine, {**SITE, "lead_investigator": other})["lead_investigator"]["affiliation"]
    assert got(own, person("Rossi", "University of Cape Town")) == own["lead_investigator"]["affiliation"]
    ror = [{"id": "https://ror.org/03p74gp79", "type": "ror", "asserted_by": "funder"}]
    assert got(own, person("Rossi", "University of Cape Town", "ZA", "https://ror.org/03p74gp79")) == {"name": "University of Cape Town", "country": "ZA", "ids": ror}
    assert got({"lead_investigator": person("Rossi", None)}, person("Rossi", "Roslin Institute")) == {"name": "Roslin Institute", "country": None, "ids": None}


def test_an_institution_comes_only_with_the_same_lead():
    own = {"lead_investigator": person("Caprioli", None)}
    assert shown(own, {**SITE, "lead_investigator": person("Donadelli", "Mario Negri")})["lead_investigator"]["affiliation"]["name"] is None
    assert shown(own, {**SITE, "lead_investigator": person(None, "Mario Negri")})["lead_investigator"]["affiliation"]["name"] is None
    assert shown({"lead_investigator": person("Smith-Jones", None)}, {**SITE, "lead_investigator": person("Smith Jones", "Leeds")})["lead_investigator"]["affiliation"]["name"] == "Leeds"


def test_only_this_grants_own_records_and_only_the_sources_listed():
    gap = {"description": None}
    assert shown(gap, {**SITE, "description": "Another grant's", "grant": 2})["description"] is None
    assert shown(gap, {**SITE, "description": "From a paper", "direct": False})["description"] is None
    assert shown(gap, {**SITE, "description": "A summary"}, source="nihr")["description"] is None
    assert shown(gap, {**SITE, "description": "A summary"}, on=False)["description"] is None


def test_the_build_fills_after_the_election_and_before_the_served_record():
    mod = load("ba_next", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config={"next_record": ["europepmc_grants"]}); mod.run(c)
    names = [n for n, _ in c.statements]
    assert names.index("award_metadata") < names.index("next_records") < names.index("award_metadata_next_record") < names.index("awards_candidate")
    assert "award_metadata_next_record m JOIN" in dict(c.statements[:names.index("awards_candidate") + 1])["awards_candidate"]
