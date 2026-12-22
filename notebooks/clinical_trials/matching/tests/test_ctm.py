"""Clinical trials matching (oxjob #3260): the helpers and the SQL files' pins. Run: python3 -m pytest tests/"""
import re
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import ctm  # noqa: E402

P = {"prefix": "x.y.m_", "out": "x.y.out_", "source": "x.y.registrations", "run_date": "2026-12-10", "max_change": "0.05",
     "types_on": "sponsors,sites:facility,awards", "since_date": ""}


def test_contract_pins_are_the_works_shapes():
    p = ctm.contract_pins()
    assert p["INST_T"] == ("STRUCT<id: STRING, display_name: STRING, ror: STRING, country_code: STRING, type: STRING, "
                           "lineage: ARRAY<STRING>>")
    assert p["AUTHOR_T"].startswith("STRUCT<id: STRING, display_name: STRING")
    assert "funder_award_id" in p["AWARD_T"] and "ror" in p["FUNDER_T"]


def test_every_sql_file_fills_every_pin():
    pins = ctm.pins(ctm.check_params(dict(P)))
    for f in sorted((HERE / "sql").glob("*.sql")):
        text = ctm.fill(f.read_text(), pins)
        assert not re.search(r"__[A-Z][A-Z_]*__", text), f.name
        assert ctm.statements(text), f.name


def test_switches_and_incremental():
    pins = ctm.pins(ctm.check_params(dict(P)))
    assert pins["ON_SPONSORS"] == "true" and pins["ON_AUTHORSHIPS"] == "false"
    assert pins["ON_SITES"] == "split(d.method, ':')[1] IN ('facility')"
    assert ctm.switches("authorships:linked_paper+works_orcid")["authorships"] == "exists(d.methods, m -> m IN ('linked_paper', 'works_orcid'))"
    # trial matcher answers: a slot takes one only for the forms (and registries) its switch names; off matches nothing
    on = lambda t: ctm.trial_matcher_on(t, "f.form", "f")  # noqa: E731
    assert on("sites,trial_matcher:facility_city_country+affiliation") == "f.form IN ('facility_city_country', 'affiliation')"
    assert on("sites") == "false" and on("trial_matcher") == "true"
    assert on("trial_matcher:affiliation,trial_matcher:name@drks+humres") == \
        "(f.form IN ('affiliation') OR (f.form IN ('name') AND f.registry IN ('drks', 'humres')))"
    assert ctm.switches("sponsors!renis,sites")["sponsors"] == "d.registry NOT IN ('renis')"
    assert ctm.switches("sites:facility@drks")["sites"] == "(split(d.method, ':')[1] IN ('facility') AND d.registry IN ('drks'))"
    # the run log's fingerprint keeps both trial_matcher tokens, scope included
    assert ctm.types_on_key("trial_matcher:name@drks,trial_matcher:affiliation") == "trial_matcher:affiliation,trial_matcher:name@drks"
    assert "trial_matcher" not in ctm.switches("trial_matcher:affiliation")
    sql = (Path(ctm.__file__).parent / "sql" / "institutions.sql").read_text()
    forms = sql.split("CREATE OR REPLACE TABLE __P__org_forms", 1)[1].split("\n;\n", 1)[0]
    assert set(re.findall(r"\d(?: AS rank)?, '([a-z_]+)'", forms)) == set(ctm.TM_FORMS)   # TM_FORMS = the forms asked
    with pytest.raises(AssertionError, match=r"\(known: "):
        on("trial_matcher:facility_city_countryy")
    assert pins["INCREMENTAL"] == "false"
    inc = ctm.pins(ctm.check_params(dict(P, since_date="2026-12-01")))
    assert inc["INCREMENTAL"] == "true" and inc["SINCE"] == "2026-12-01"


@pytest.mark.parametrize("bad", [dict(types_on="institutions"), dict(types_on="awards:nih"), dict(types_on="sites:Facility"), dict(types_on="sponsors!rennis"), dict(types_on="sponsors@"), dict(types_on="authorships!drks"), dict(prefix="x.y.m"), dict(max_change="2"), dict(since_date="1 Dec")])
def test_bad_params_fail(bad):
    with pytest.raises(AssertionError):
        ctm.check_params(dict(P, **bad))


def test_exclusions_empty_and_checked(tmp_path):
    f = tmp_path / "x.csv"
    f.write_text("name,institution_id,reason,evidence\n")
    assert "WHERE false" in ctm.exclusions_sql(f)
    f.write_text("name,institution_id,reason,evidence\nAcme Site,123,wrong country,NCT000\n")
    assert ctm.exclusions_sql(f) == "SELECT * FROM VALUES ('acme site', 123) AS ex(name, institution_id)"
    f.write_text("name,institution_id,reason,evidence\nAcme,123,,\n")
    with pytest.raises(AssertionError):
        ctm.exclusions_sql(f)


def test_reviewed_names(tmp_path):
    f = tmp_path / "x.csv"
    f.write_text("name,institution_id\nO'Hara -- Labs,12\n\"Acme, Inc.\",\n", encoding="utf-8")
    sql = ctm.reviewed_institutions_sql(f)
    assert sql.startswith("SELECT inline(from_json('") and "O\\'Hara" in sql and "--" not in sql and '"institution_id":null' in sql
    assert sql.endswith("'ARRAY<STRUCT<name: STRING, institution_id: BIGINT>>', map('mode', 'FAILFAST')))")
    for bad in ("Acme Inc,1\nACME, INC.,2\n".replace("ACME, INC.", '"ACME, INC."'), "...,1\n", "Acme,I1\n", "Acme,0\n", "Acme,1,x\n", "Acme\n", ""):
        f.write_text("name,institution_id\n" + bad, encoding="utf-8")
        with pytest.raises(AssertionError):
            ctm.reviewed_institutions_sql(f)


def test_reviewed_names_reach_sponsors_only():
    sql = (HERE / "sql" / "institutions.sql").read_text()
    assert sql.count("__P__reviewed_institutions") == 2 and "ON f.form = 'name' AND rv.name_key" in sql   # the slot's name; the printed ROR id
    assert "reviewed" not in sql.split("CREATE OR REPLACE TABLE __P__string_answers")[1].split("\n;")[0]


def test_reviewed_lists_hold_the_known_cases():
    import csv
    with open(HERE / "sponsor_institutions.csv", newline="", encoding="utf-8") as fh:
        inst = {r["name"]: r["institution_id"] for r in csv.DictReader(fh)}
    assert inst["Merck Sharp & Dohme LLC"] == "1285764155"             # not Merck KGaA, not a country branch
    assert inst["Millennium Pharmaceuticals, Inc."] == "4405270001"    # Takeda Oncology, not Millennium Engineering
    assert inst["Xiamen Amoytop Biotech Co., Ltd."] == ""              # no record of ours: the printed name stays
    with open(HERE / "trial_funders.csv", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert {r["printed_as"] for r in rows} == {"funder", "sponsor"}
    with open(HERE / "institution_exclusions.csv", newline="", encoding="utf-8") as fh:
        wrong = {(r["name"], r["institution_id"]) for r in csv.DictReader(fh)}
    assert wrong and not wrong & set(inst.items())   # a pair is never both reviewed right and reviewed wrong
    assert not [r for r in rows if r["printed_as"] == "sponsor" and r["name"].startswith(("Pfizer", "Merck"))]


def py_re(sql_re):   # the pin is a SQL string literal body: one level of backslash escaping
    return sql_re.replace("\\\\", "\\")


@pytest.mark.parametrize("name,coded", [
    ("1245.25.10043 Boehringer Ingelheim Investigational Site", True),
    ("Novartis Investigative Site", True),
    ("Research Site", True),
    ("Local Institution", True),
    ("Site 0012", True),
    ("For additional information regarding investigative sites for this trial, contact ...", True),
    ("Massachusetts General Hospital", False),
    ("Retina Consultants of Arizona", False),
    ("Site Management Organization Japan", False),
])
def test_coded_site_names(name, coded):
    assert bool(re.search(py_re(ctm.CODED_SITE_RE), name)) == coded


@pytest.mark.parametrize("name,person", [
    ("Daniel F Martin, MD", True),
    ("Glenn Jaffe,, MD", True),
    ("Clinical Trials, Boehringer Ingelheim", False),
    ("Medical Director", False),
    ("Novartis Pharmaceuticals", False),
])
def test_not_a_person(name, person):
    assert (not re.search(py_re(ctm.NOT_A_PERSON_RE), name)) == person


class FakeSpark:
    def __init__(self, last_run, last_full, exists=True, types_on=None):
        types_on = ctm.types_on_key(P["types_on"]) if types_on is None else types_on
        self.row = type("R", (), {"last_run": last_run, "last_full": last_full, "last_types_on": types_on})
        self.catalog = type("C", (), {"tableExists": staticmethod(lambda name: exists)})

    def sql(self, q):
        return type("D", (), {"first": lambda _: self.row})()


@pytest.mark.parametrize("spark,want", [
    (FakeSpark(None, None, exists=False), ""),                                            # first run: full
    (FakeSpark(ctm.dt.date(2026, 12, 9), ctm.dt.date(2026, 12, 6)), "2026-12-07"),        # nightly: last run - 2 days
    (FakeSpark(ctm.dt.date(2026, 12, 9), ctm.dt.date(2026, 12, 2)), ""),                  # a week since the last full
    (FakeSpark(ctm.dt.date(2026, 12, 9), None), ""),                                      # never a full run
    (FakeSpark(ctm.dt.date(2026, 12, 9), ctm.dt.date(2026, 12, 6), types_on="sponsors"), ""),  # switches changed: full
])
def test_since_auto(spark, want):
    p = ctm.resolve_since(spark, ctm.check_params(dict(P, since_date="auto")))
    assert p["since_date"] == want
    ctm.pins(p)


def test_nih_institutes():
    sql = ctm.nih_institutes_sql()
    assert "('EY', 4320337350)" in sql and "'RG'" not in sql and "'SC'" not in sql


def test_author_methods():
    every = "'linked_paper', 'name_institution', 'works_orcid', 'works_name_institution', 'works_name_trial_institution', 'works_name_no_institution', 'works_name_main_profile', 'works_contact'"
    assert ctm.author_methods("sponsors,authorships") == every
    assert ctm.author_methods("sponsors") == every   # authorships off serves nothing; the decisions still weigh every route
    assert ctm.author_methods("authorships:linked_paper+name_institution") == "'linked_paper', 'name_institution'"
    with pytest.raises(AssertionError):
        ctm.author_methods("authorships:vector")


def test_contact_route_reads_contacts_only_when_switched_on():
    assert ctm.contact_on("sponsors,authorships") == "true"
    assert ctm.contact_on("authorships:linked_paper+works_contact") == "true"
    assert ctm.contact_on("authorships:linked_paper+name_institution") == "false"
    assert ctm.contact_on("sponsors") == "false"


def test_works_cascade_is_what_match_authors_renders():
    import gen_works_cascade as g
    sql = g.render(g.source_statement())
    assert (HERE / "sql" / "works_cascade.sql").read_text(encoding="utf-8") == sql, "re-run gen_works_cascade.py"
    stand_ins = {"__P__works_batch", "__P__works_topics", "__P__works_sources"}
    assert g.relations(sql) <= g.ALLOWED | stand_ins   # no works table is joined on a trial's synthetic seat id
    assert g.relations("SELECT * FROM `a`.`b`.`c` JOIN tmp_view v ON true") == {"`a`.`b`.`c`", "tmp_view"}
    # authors_decide.sql recomputes this signal (works_name_institution): change both together
    assert re.search(r"arrays_overlap\(candidate_institution_ids, institution_ids\)\)? as has_inst", sql)
    assert "c.institution_ids as candidate_institution_ids" in sql and "FROM openalex.authors.authors_for_matching" in sql
    for t in ("__P__works_batch", "__P__works_topics", "__P__works_sources", "__P__works_pending"):
        assert t in sql


def test_yaml_switches_fill_every_pin():
    for job in ("clinical_trials_matching", "nightly_clinical_trials"):
        text = (HERE.parents[2] / "jobs" / f"{job}.yaml").read_text(encoding="utf-8")
        found = set(re.findall(r'"([^"\n]*\bauthorships\b[^"\n]*)"', text))
        assert found, job
        for types_on in found:
            pins = ctm.pins(ctm.check_params(dict(P, types_on=types_on)))
            assert "works_name_no_institution" not in pins["AUTHOR_METHODS"], job   # below its bar (PREREG_bars.md)
