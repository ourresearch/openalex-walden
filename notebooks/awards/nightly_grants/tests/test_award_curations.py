"""Offline tests for grant curations in Nightly Grants (lib/award_curations.py, oxjob #3033). The generated Spark SQL runs on tiny
DuckDB tables through sqlglot, as test_link_curations does: a claim moves a grant's funder, a release takes it off, a fact
curation beats the source and the last one wins, a merge is admitted only when it passes the retirement gates, a person's add
links or appends them and a remove takes the job's link off, a checked reported grant is served and linked, curated grant rows
join raw_v only with new_records on, and a failure never stops the night."""
import json
import pathlib
import sys
import types
from datetime import datetime

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import award_curations
import award_investigators

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

AFF = "STRUCT(name VARCHAR, country VARCHAR, ids STRUCT(id VARCHAR, type VARCHAR, asserted_by VARCHAR)[])"
PERSON = f"STRUCT(given_name VARCHAR, family_name VARCHAR, orcid VARCHAR, role_start DATE, affiliation {AFF})"
FUNDER = "STRUCT(id VARCHAR, display_name VARCHAR, ror_id VARCHAR, doi VARCHAR)"
ON = {"enabled": True, "award_field_curations": "afc", "author_award_curations": "aac", "researcher_award_checks": "rac",
      "curated_awards_raw": "car", "audit_output": "openalex.awards.award_curation_audit", "new_records": True, "apply_merges": True}


def person(given, family, orcid=None):
    return {"given_name": given, "family_name": family, "orcid": orcid, "role_start": None,
            "affiliation": {"name": "Uni", "country": "CA", "ids": []}}


class Result:
    def __init__(self, con, sql):
        self.con, self.sql = con, sql
        cur = con.execute(sql)
        self.columns = [d[0] for d in cur.description]
        self.rows = [types.SimpleNamespace(**dict(zip(self.columns, row))) for row in cur.fetchall()]

    def collect(self):
        return self.rows

    def createOrReplaceTempView(self, name):
        self.con.execute(f"CREATE OR REPLACE VIEW {name} AS {self.sql}")


class Night:
    """The runtime's c on DuckDB: artifact, sql, count, view, bind and require run the Spark SQL through sqlglot."""
    r = ""

    def __init__(self, conf=ON, profiles=True):
        self.con = con = duckdb.connect()
        self.config = {"curations": dict(conf) if conf else {},
                       "extra_inputs": {"investigator_profiles": "p", "investigator_authors": "ia"} if profiles else {}}
        self.counts, self.checks, self.versions = {}, {}, {}
        con.execute("CREATE OR REPLACE MACRO xxhash64(x) AS hash(x)")
        con.execute(f"""CREATE TABLE awards_candidate (id BIGINT, display_name VARCHAR, description VARCHAR, funder_id BIGINT,
            funder_award_id VARCHAR, amount DOUBLE, currency VARCHAR, funder {FUNDER}, funding_type VARCHAR, funder_scheme VARCHAR,
            provenance VARCHAR, start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, lead_investigator {PERSON},
            co_lead_investigator {PERSON}, investigators {PERSON}[], release_id VARCHAR)""")
        f1 = {"id": "https://openalex.org/F1", "display_name": "Funder One", "ror_id": None, "doi": None}
        rows = [
            (100, "Grant 100", None, 1, "N100", 5.0, "CAD", f1, None, None, "cfi", None, None, 2019, None, person("Ada", "Lovelace"), None, []),
            (101, "Grant 101", None, 1, "N101", None, None, f1, None, None, "cfi", None, None, None, None, None, None, None),
            (102, "Grant 102", "src desc", 1, "N102", 10.0, "EUR", f1, None, None, "cfi", None, None, 2018, None, None, None, None),
            (103, "Grant 103", None, 1, "N103", None, None, f1, None, None, "cfi", None, None, None, None, person("Zed", "Zulu"), None,
             [person("Jane", "Doe"), person("Bob", "Roe")]),
            (104, "Grant 104", None, 1, "N104", None, None, f1, None, None, "cfi", None, None, None, None, None, None,
             [person("Al", "Other")]),
            (105, "Grant 105", None, 1, "N105", None, None, f1, None, None, "cfi", None, None, None, None, person("Kim", "Lee"), None, None),
            (106, "Grant 106", None, 1, "N106", None, None, f1, None, None, "researcher", None, None, None, None, None, None,
             [person("Rae", "Reporter", "0000-0002-1825-0097")]),
            (107, "Grant 107", None, 1, "N107", None, None, f1, None, None, "cfi", None, None, None, None, None, None, None),
        ]
        con.executemany("INSERT INTO awards_candidate VALUES (" + ",".join("?" * 18) + ", 'run')", rows)
        con.execute("CREATE TABLE resolve_candidate (owner_id BIGINT, stable_id BIGINT, status VARCHAR)")
        con.executemany("INSERT INTO resolve_candidate VALUES (?, ?, ?)",
                        [(a, a, "ACTIVE") for a in range(100, 108)] + [(200, 102, "ACTIVE"), (300, 300, "GONE")])
        con.execute("CREATE TABLE funders_v (funder_id BIGINT, display_name VARCHAR, ror_id VARCHAR, doi VARCHAR, merge_into_id BIGINT)")
        con.executemany("INSERT INTO funders_v VALUES (?, ?, ?, ?, ?)",
                        [(1, "Funder One", None, None, None), (2, "Funder Two", "https://ror.org/02", None, None),
                         (3, "Funder Three (old)", None, None, 2)])
        con.execute("CREATE TABLE funder_map_v AS SELECT funder_id source_funder_id, coalesce(merge_into_id, funder_id) canonical_funder_id FROM funders_v")
        con.execute("CREATE TABLE investigator_profiles_v (id BIGINT, display_name VARCHAR, orcid VARCHAR)")
        con.executemany("INSERT INTO investigator_profiles_v VALUES (?, ?, ?)",
                        [(10, "Jane Q Doe", None), (11, "Kim Lee", None), (12, "Pat Newcomer", "https://orcid.org/0000-0001-0000-0001"),
                         (13, "Rae Reporter", "0000-0002-1825-0097"), (14, "Mona Lead", "0000-0003-0000-0003"),
                         (99, "Ada Lovelace", None)])
        con.execute("CREATE TABLE investigator_authors_v (award_id BIGINT, slot VARCHAR, position INT, given_name VARCHAR, "
                    "family_name VARCHAR, author_id BIGINT, orcid VARCHAR)")
        con.executemany("INSERT INTO investigator_authors_v VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [(105, "lead_investigator", 0, "Kim", "Lee", 11, None), (100, "lead_investigator", 0, "Ada", "Lovelace", 99, None)])
        con.execute("CREATE TABLE work_awards_candidate (work_id BIGINT, award STRUCT(id VARCHAR, display_name VARCHAR, "
                    "funder_award_id VARCHAR, funder_id VARCHAR, funder_display_name VARCHAR), release_id VARCHAR)")
        con.executemany("INSERT INTO work_awards_candidate VALUES (?, {'id': ?, 'display_name': ?, 'funder_award_id': ?, "
                        "'funder_id': 'https://openalex.org/F1', 'funder_display_name': 'Funder One'}, 'run')",
                        [(1, "https://openalex.org/G100", "Grant 100", "N100"), (2, "https://openalex.org/G102", "Grant 102", "N102"),
                         (3, "https://openalex.org/G107", "Grant 107", "N107")])
        con.execute("CREATE TABLE keys_candidate (key_type VARCHAR, staging_id BIGINT, funder_id BIGINT, award_key VARCHAR, stable_id BIGINT)")
        con.executemany("INSERT INTO keys_candidate VALUES ('STAGING', ?, ?, ?, ?)", [(555, 1, "n106", 106), (556, 1, "n999", 999)])
        # tonight's registry state, for merges: 104 and 107 are funder records of F1; 105 belongs to F2 in the registry
        con.execute("CREATE TABLE resolve_before AS SELECT * FROM resolve_candidate")
        con.execute("INSERT INTO resolve_before VALUES (400, 107, 'ACTIVE')")   # 400 was merged into 107 on an earlier night
        con.execute("CREATE TABLE entities_allocated AS SELECT stable_id, 'ACTIVE' status FROM resolve_candidate WHERE status='ACTIVE'")
        con.execute("CREATE TABLE bindings AS SELECT DISTINCT stable_id FROM entities_allocated")
        con.execute("CREATE TABLE ownership_plan AS SELECT stable_id, CASE WHEN stable_id=105 THEN 2 ELSE 1 END funder_id FROM entities_allocated")
        con.execute("CREATE TABLE resolved_observations AS SELECT stable_id, stable_id<>101 is_direct FROM entities_allocated")
        con.execute("CREATE TABLE retirements_rule (old_id BIGINT, canonical_id BIGINT)")
        con.execute("CREATE TABLE twins (old_id BIGINT, canonical_id BIGINT)")
        # the mirrors as SyncFunderCurations writes them (users-api migration 140's columns)
        con.execute("CREATE TABLE afc (curation_id VARCHAR, award_id BIGINT, property VARCHAR, action VARCHAR, value VARCHAR, "
                    "previous_value VARCHAR, user_id VARCHAR, decided_by VARCHAR, created TIMESTAMP, watch_reason VARCHAR)")
        con.execute("CREATE TABLE aac (curation_id VARCHAR, author_id BIGINT, property VARCHAR, action VARCHAR, value VARCHAR, "
                    "award_id BIGINT, reported_funder_id BIGINT, reported_number VARCHAR, reported_title VARCHAR, user_id VARCHAR, "
                    "decided_by VARCHAR, created TIMESTAMP, watch_reason VARCHAR)")
        con.execute("CREATE TABLE rac (curation_id VARCHAR, author_id BIGINT, funder_id BIGINT, number VARCHAR, raw_id BIGINT, "
                    "status VARCHAR, checked_by VARCHAR, created TIMESTAMP)")

    # ---- the runtime's primitives ----
    def duck(self, sql):
        import re
        sql = re.sub(r" VERSION AS OF \d+", "", sql.replace(":rid", "'run'"))
        return sqlglot.transpile(sql, read="spark", write="duckdb")[0]

    def sql(self, statement, params=None):
        return Result(self.con, self.duck(statement))

    def artifact(self, name, query, params=None):
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {self.duck(query)}")
        return name

    def view(self, name, relation):
        self.con.execute(f"CREATE OR REPLACE VIEW {name}_v AS SELECT * FROM {relation}")

    def bind(self, view, relation):
        self.con.execute(f"SELECT * FROM {relation} LIMIT 0")             # a missing table raises, as DESCRIBE HISTORY does
        self.versions[view] = dict(relation=relation, version=0)
        self.con.execute(f"CREATE OR REPLACE VIEW {view}_v AS SELECT * FROM {relation}")

    def count(self, name, relation):
        self.counts[name] = int(self.con.execute(f"SELECT count(*) FROM {relation}").fetchone()[0])
        return self.counts[name]

    def zero(self, name, query):
        rows = self.sql(f"SELECT * FROM ({query}) z LIMIT 5").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name)

    def require(self, condition, name):
        if not condition:
            raise RuntimeError(name)

    def has_extra(self, name):
        return name in self.config.get("extra_inputs", {})

    # ---- fixtures ----
    def field(self, cid, award, prop, value, day, kind="funder"):
        self.con.execute("INSERT INTO afc VALUES (?, ?, ?, 'replace', ?, NULL, 'uid', ?, ?, NULL)", [cid, award, prop, value, kind, datetime(2026, 12, day)])

    def author(self, cid, author, award, action, day, prop="awards"):
        self.con.execute("INSERT INTO aac VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, 'uid', 'researcher', ?, NULL)",
                         [cid, author, prop, action, f"https://openalex.org/G{award}", award, datetime(2026, 12, day)])

    def run(self):
        award_curations.bind(self)
        self.twins = "twins"
        self.merged = award_curations.merge_retirements(self, "twins")
        award_curations.apply(self)
        return self

    def awards(self):
        return {r[0]: dict(zip([d[0] for d in self.con.description], r)) for r in self.con.execute("SELECT * FROM awards_candidate").fetchall()}

    def audit(self):
        return {r[0]: r for r in self.con.execute("SELECT curation_id, kind, status, reason, detail, stable_id FROM award_curation_audit").fetchall()}

    def links(self):
        sql = award_investigators.links_relation(self)
        return sorted(self.con.execute(f"SELECT award_id, slot, position, author_id FROM ({self.duck(sql)}) x").fetchall())


def test_off_without_config_and_links_unchanged():
    n = Night(conf=None)
    n.field("c1", 100, "funder", "https://openalex.org/F2", 1)
    n.run()
    assert n.awards()[100]["funder_id"] == 1
    assert not n.con.execute("SELECT * FROM information_schema.tables WHERE table_name='award_overlay'").fetchall()
    assert award_curations.outputs(n) == {}
    assert award_investigators.links_relation(n) == award_investigators.base_links(n)


class Recorder:
    """A runtime that records every statement and artifact: with the switch off, grant curations must issue none."""
    r = "s_"

    def __init__(self, conf):
        self.config = {"curations": conf, "extra_inputs": {}}
        self.counts, self.checks, self.versions, self.calls = {}, {}, {}, []

    def __getattr__(self, name):
        if name in ("sql", "artifact", "write", "bind", "view", "count", "zero", "require"):
            return lambda *a, **k: self.calls.append((name, a))
        raise AttributeError(name)

    def has_extra(self, name):
        return False


def test_switched_off_the_night_issues_no_curation_statement_and_receipts_are_mains():
    for conf in (dict(ON, enabled=False), {k: v for k, v in ON.items() if k != "enabled"}, {}):
        c = Recorder(conf)
        award_curations.bind(c)
        assert award_curations.merge_retirements(c, "twins") is None
        award_curations.apply(c)
        assert c.calls == [] and award_curations.outputs(c) == {} and award_curations.links_parts(c) is None
        assert not award_curations.enabled(c)
    # family_receipts' text off is main's: WITH cur AS (<raw_source_counts>), with no curated families
    import nightly_runtime
    rt = (ROOT / "lib" / "nightly_runtime.py").read_text()
    assert "cur = raw_source_counts('raw_v', 'gtr_v', 'cur_n')" in rt and 'f"""WITH cur AS ({cur}),' in rt
    assert json.loads((ROOT / "config.prod.json").read_text())["curations"]["enabled"] is False


def test_a_claim_moves_the_grant_and_its_work_links_to_the_new_funder():
    n = Night()
    n.field("claim", 100, "funder", "https://openalex.org/F3", 1)      # F3 was merged into F2: the claim lands on F2
    n.run()
    a = n.awards()[100]
    assert a["funder_id"] == 2 and a["funder"]["id"] == "https://openalex.org/F2" and a["funder"]["display_name"] == "Funder Two"
    assert a["id"] == 100                                              # the id never moves
    w = n.con.execute("SELECT award.funder_id, award.funder_display_name FROM work_awards_candidate WHERE work_id=1").fetchone()
    assert w == ("https://openalex.org/F2", "Funder Two")
    assert n.audit()["claim"][2] == "APPLIED"
    assert award_curations.outputs(n) == {"openalex.awards.award_curation_audit": "award_curation_audit"}


def test_a_release_takes_the_funder_off_and_an_unknown_funder_is_invalid():
    n = Night()
    n.field("release", 101, "funder", "null", 1)                        # users-api stores a release as 'null'
    n.field("bad", 102, "funder", "https://openalex.org/F777", 1)
    n.run()
    aw = n.awards()
    assert aw[101]["funder_id"] is None and aw[101]["funder"] is None
    assert aw[102]["funder_id"] == 1
    assert n.audit()["release"][2] == "APPLIED"
    assert n.audit()["bad"][2:4] == ("INVALID", "funder_not_found")


def test_facts_beat_the_source_and_the_last_curation_wins():
    n = Night()
    n.field("amt1", 102, "amount", "100", 1)
    n.field("amt2", 102, "amount", "250.5", 2)
    n.field("amt3", 102, "amount", "lots", 3)                          # newest, but unreadable: never enters the slot
    n.field("cur", 102, "currency", "usd", 1)
    n.field("title", 200, "title", "  A better title ", 1)            # made on an id that now redirects to 102
    n.field("start", 102, "start_date", "2020-03-01", 1)
    n.field("desc", 102, "description", "", 1)                        # '' clears
    n.field("gone", 300, "amount", "5", 1)
    n.run()
    a = n.awards()[102]
    assert a["amount"] == 250.5 and a["currency"] == "USD" and a["display_name"] == "A better title"
    assert str(a["start_date"]) == "2020-03-01" and a["start_year"] == 2020 and a["description"] is None
    au = n.audit()
    assert au["amt2"][2] == "APPLIED"
    assert au["amt1"][2] == "SUPERSEDED" and au["amt1"][4] == "amt2"
    assert au["amt3"][2:4] == ("INVALID", "invalid_amount")
    assert au["gone"][2] == "UNRESOLVED"
    assert n.con.execute("SELECT award.display_name FROM work_awards_candidate WHERE work_id=2").fetchone()[0] == "A better title"


@pytest.mark.parametrize("value", ["null", " NuLl ", ""])
def test_clear_text_facts_and_currency(value):
    n = Night()
    n.con.execute("UPDATE awards_candidate SET funder_scheme='Scheme', funding_type='Grant' WHERE id=102")
    fields = {"currency": "currency", **award_curations.STRING_FACTS}
    for prop in fields:
        n.field(prop, 102, prop, value, 1)
    award = n.run().awards()[102]
    for col in fields.values():
        assert award[col] is None, col


def test_lead_investigator_from_a_profile_is_linked():
    n = Night()
    n.field("lead", 104, "lead_investigator", "https://openalex.org/A14", 1)
    n.field("leadj", 101, "lead_investigator", '{"given_name": "Ola", "family_name": "Nordmann"}', 1)
    n.run()
    aw = n.awards()
    assert (aw[104]["lead_investigator"]["given_name"], aw[104]["lead_investigator"]["family_name"]) == ("Mona", "Lead")
    assert aw[101]["lead_investigator"]["family_name"] == "Nordmann"
    assert (104, "lead_investigator", 0, "https://openalex.org/A14") in n.links()


def _multi_pi(n):
    """ZD 30416's award as Awards serves NIH's multi-PI records: the first PI by name as lead, the others as investigators (no
    ORCID, no institution); NIH's contact PI is Slaughter. Plus one with no lead, and one listing two people named Slaughter."""
    bare = lambda g, f, o=None: {"given_name": g, "family_name": f, "orcid": o, "role_start": None, "affiliation": None}
    f1 = {"id": "https://openalex.org/F1", "display_name": "Funder One", "ror_id": None, "doi": None}
    rows = [
        (110, "ECHO Ohio", None, 1, "uh3od035536", None, None, f1, None, None, "nih_exporter", None, None, None, None,
         person("SARAH A", "KEIM"), None,
         [bare("COURTNEY DENNING-JOHNSON", "LYNCH"), bare("JONATHAN LEE", "SLAUGHTER"), bare("KARTIK KAILAS", "VENKATESH")]),
        (111, "No lead", None, 1, "n111", None, None, f1, None, None, "nih_exporter", None, None, None, None, None, None,
         [bare("JONATHAN LEE", "SLAUGHTER"), bare("KARTIK", "VENKATESH")]),
        (112, "Two Slaughters", None, 1, "n112", None, None, f1, None, None, "cfi", None, None, None, None, person("Ann", "Keim"), None,
         [bare("John", "Slaughter"), bare("Jonathan", "Slaughter", "https://orcid.org/0000-0001-6831-7520")]),
    ]
    n.con.executemany("INSERT INTO awards_candidate VALUES (" + ",".join("?" * 18) + ", 'run')", rows)
    n.con.executemany("INSERT INTO resolve_candidate VALUES (?, ?, 'ACTIVE')", [(a, a) for a in (110, 111, 112)])
    n.con.execute("INSERT INTO investigator_profiles_v VALUES (15, 'Jonathan L. Slaughter', 'https://orcid.org/0000-0001-6831-7520')")


def test_a_lead_curation_naming_an_investigator_swaps_their_roles():
    n = Night()
    _multi_pi(n)
    n.field("contact", 110, "lead_investigator", "https://openalex.org/A15", 1)
    n.field("other", 104, "lead_investigator", "https://openalex.org/A14", 1)      # Mona Lead: not on 104's list
    n.run()
    aw = n.awards()
    lead = aw[110]["lead_investigator"]
    assert (lead["given_name"], lead["family_name"], lead["orcid"]) == ("Jonathan L.", "Slaughter", "https://orcid.org/0000-0001-6831-7520")
    assert lead["affiliation"]["name"] == "Uni"                                        # the lead slot keeps its institution
    inv = aw[110]["investigators"]
    assert [(p["given_name"], p["family_name"]) for p in inv] == [
        ("COURTNEY DENNING-JOHNSON", "LYNCH"), ("SARAH A", "KEIM"), ("KARTIK KAILAS", "VENKATESH")]
    assert inv[1]["affiliation"] is None                                               # Keim takes the slot as it was
    assert [p["family_name"] for p in aw[104]["investigators"]] == ["Other"]           # nobody else moves
    assert aw[104]["lead_investigator"]["family_name"] == "Lead"
    assert n.counts["award_curation_lead_swaps"] == 1
    assert (110, "lead_investigator", 0, "https://openalex.org/A15") in n.links()
    assert n.audit()["contact"][2] == "APPLIED"


def test_a_lead_curation_moves_a_listed_person_up_and_prefers_their_orcid():
    n = Night()
    _multi_pi(n)
    n.field("up", 111, "lead_investigator", "https://openalex.org/A15", 1)
    n.field("orcid", 112, "lead_investigator", "https://openalex.org/A15", 1)
    n.run()
    aw = n.awards()
    assert aw[111]["lead_investigator"]["family_name"] == "Slaughter"
    assert [p["family_name"] for p in aw[111]["investigators"]] == ["VENKATESH"]       # no lead before: he moved up
    inv = aw[112]["investigators"]
    assert [(p["given_name"], p["family_name"]) for p in inv] == [("John", "Slaughter"), ("Ann", "Keim")]   # the ORCID's slot


def test_a_merge_is_admitted_only_when_it_passes_the_retirement_gates():
    n = Night()
    n.field("ok", 104, "merge_into", "https://openalex.org/G107", 1)
    n.field("funder", 105, "merge_into", "https://openalex.org/G107", 1)    # 105 is F2's in the registry
    n.field("shell", 103, "merge_into", "https://openalex.org/G101", 1)     # 101 has no record of its own
    n.field("done", 400, "merge_into", "https://openalex.org/G107", 1)      # merged on an earlier night
    n.run()
    assert n.con.execute(f"SELECT * FROM {n.merged}").fetchall() == [(104, 107)]
    au = n.audit()
    assert au["ok"][2] == "MERGED"
    assert au["funder"][2:4] == ("HELD", "different_funder")
    assert au["shell"][2:4] == ("HELD", "kept_record_not_a_funder_record")
    assert au["done"][2] == "ALREADY_MERGED"


def test_a_merge_that_would_chain_or_collide_with_another_retirement_is_held():
    n = Night()
    n.con.execute("INSERT INTO retirements_rule VALUES (100, 107)")              # 100 retires by the rule tonight
    n.field("chain_a", 104, "merge_into", "https://openalex.org/G107", 1)
    n.field("chain_b", 103, "merge_into", "https://openalex.org/G104", 1)        # into a record that is itself merging
    n.field("rule", 100, "merge_into", "https://openalex.org/G104", 1)
    n.run()
    au = n.audit()
    assert au["chain_b"][2:4] == ("HELD", "kept_record_retiring")     # waits a night: 104 then resolves to 107
    assert au["chain_a"][2] == "MERGED"
    assert au["rule"][2:4] == ("HELD", "already_retiring")
    assert n.con.execute(f"SELECT * FROM {n.merged}").fetchall() == [(104, 107)]


def test_a_request_never_waits_behind_one_that_cannot_pass():
    n = Night()
    n.con.execute("UPDATE ownership_plan SET funder_id=2 WHERE stable_id=103")   # 103 and 105 are F2's; 107 is F1's
    n.field("blocked", 103, "merge_into", "https://openalex.org/G105", 1)
    n.field("never", 105, "merge_into", "https://openalex.org/G107", 1)       # can never pass: another funder
    n.run()
    au = n.audit()
    assert au["never"][2:4] == ("HELD", "different_funder")
    assert au["blocked"][2] == "MERGED"                                        # not held behind it


def test_merges_are_held_while_off():
    n = Night(conf=dict(ON, apply_merges=False))
    n.field("ok", 104, "merge_into", "https://openalex.org/G107", 1)
    n.run()
    assert n.merged is None
    assert n.audit()["ok"][2:4] == ("HELD", "merges_off")


def test_a_person_add_links_a_matching_slot_or_appends_them_and_a_remove_unlinks():
    n = Night()
    n.author("match", 10, 103, "add", 1)      # Jane Q Doe: investigators[0] prints Jane Doe
    n.author("append", 12, 104, "add", 1)     # Pat Newcomer: no slot prints them, appended as investigators[1]
    n.author("rm", 11, 105, "remove", 1)      # Kim Lee, linked by the job to 105's lead
    n.author("old", 12, 104, "remove", 1)
    n.con.execute("UPDATE aac SET created = TIMESTAMP '2026-11-30 00:00:00' WHERE curation_id='old'")
    n.run()
    links = n.links()
    assert (103, "investigators", 0, "https://openalex.org/A10") in links
    assert (104, "investigators", 1, "https://openalex.org/A12") in links
    assert not [l for l in links if l[0] == 105]
    assert (100, "lead_investigator", 0, "https://openalex.org/A99") in links     # the job's other links stay
    inv = n.awards()[104]["investigators"]
    assert [p["family_name"] for p in inv] == ["Other", "Newcomer"]
    au = n.audit()
    assert au["match"][2] == "APPLIED" and au["append"][2] == "APPENDED" and au["rm"][2] == "REMOVED"
    assert au["old"][2] == "SUPERSEDED"


def test_a_checked_reported_grant_is_served_and_linked_and_an_unserved_one_says_so():
    n = Night()
    n.con.execute("INSERT INTO rac VALUES ('rep', 13, 1, 'N106', 555, 'checked', 'number_in_works', TIMESTAMP '2026-12-01')")
    n.con.execute("INSERT INTO rac VALUES ('rep2', 13, 1, 'N999', 556, 'checked', 'pattern', TIMESTAMP '2026-12-01')")
    n.con.execute("INSERT INTO rac VALUES ('held', 13, 1, 'X1', 557, 'held', NULL, TIMESTAMP '2026-12-01')")
    n.run()
    au = n.audit()
    assert au["rep"][1:3] == ("reported_award", "SERVED") and au["rep"][5] == 106
    assert au["rep2"][2] == "NOT_SERVED"
    assert "held" not in au                                  # a held report never reaches the night
    assert (106, "investigators", 0, "https://openalex.org/A13") in n.links()   # matched by ORCID


def test_curated_rows_join_raw_only_with_new_records_on():
    for on, expect in ((True, 3), (False, 2)):
        n = Night(conf=dict(ON, new_records=on))
        n.con.execute("CREATE TABLE raw (id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, priority INT)")
        n.con.execute("INSERT INTO raw VALUES (1, 1, 'A', 'cfi', 30), (2, 1, 'B', 'cfi', 30)")
        n.bind("raw", "raw")
        n.con.execute("CREATE TABLE car (id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, priority INT, extra VARCHAR)")
        n.con.execute("""INSERT INTO car VALUES (10, 1, 'U1', 'funder_upload', 3, 'x'), (11, 1, 'R1', 'researcher', 1, 'x'),
            (12, 9, 'U2', 'funder_upload', 3, 'x'), (13, 1, ' ', 'researcher', 0, 'x'), (14, 2, 'Z', 'cfi', 30, 'x')""")
        award_curations.bind(n)
        assert n.con.execute("SELECT count(*) FROM raw_v").fetchone()[0] == expect
        assert n.curated_families == ("funder_upload", "researcher")
        award_curations.apply(n)
        joined = n.con.execute("SELECT curation_id, status, stable_id FROM award_curation_audit WHERE kind='curated_rows'").fetchall()
        assert joined == ([("curated_raw:funder_upload", "JOINED", 1)] if on else [])   # CurationReceipts: the upload is loaded


def test_a_failure_is_recorded_and_never_stops_the_night():
    n = Night()
    n.con.execute("DROP TABLE afc")                                    # an input that is gone: an empty one tonight
    n.author("append", 12, 104, "add", 1)
    n.con.execute("DROP TABLE work_awards_candidate")                  # and a step that fails mid-way
    n.run()
    assert "curations_unbound_award_field_curations" in n.counts
    assert any(k.startswith("award_curations_error_apply") for k in n.counts)
    assert all(n.checks.values()) and award_curations.outputs(n) == {} and award_curations.links_parts(n) is None
    assert [p["family_name"] for p in n.awards()[104]["investigators"]] == ["Other"]   # nothing half-applied


def test_the_runtime_wiring():
    rt = (ROOT / "lib" / "nightly_runtime.py").read_text()
    assert rt.index("self.add_new_funders()") < rt.index("award_curations.bind(self)") < rt.index('self.view("normalization"')
    nb = (ROOT / "NightlyGrants.py").read_text()
    assert nb.index("work_awards.run(c)") < nb.index("award_curations.apply(c)") < nb.index("funding_links.run(c)")
    assert "**award_curations.outputs(c)" in nb
    ba = (ROOT / "lib" / "build_awards.py").read_text()
    assert ba.index("award_curations.merge_retirements(c,twins)") < ba.index("c.artifact('retirement_sources'")
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    cur = cfg["curations"]
    assert cur["new_records"] is False and cur["apply_merges"] is False             # identity steps off until a check run passes
    assert any(cur["audit_output"].startswith(f) for f in cfg["write_fence"])
    assert "award_curation_audit" in (ROOT / "sql" / "NIGHTLY-DDL.sql").read_text()
