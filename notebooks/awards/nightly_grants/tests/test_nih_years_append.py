"""AppendNihYears (oxjob #2326, 9 Dec 2026): the day's new NIH year records appended to the fold list, and the night's
LOSER_RULE_TARGET hold for NIH pairs.

The builder and gates run in DuckDB (sqlglot from Spark) on planted rows; run() runs end to end on a DuckDB stand-in for Spark;
the job and notebook are checked as contracts. The same builder reproduced the reviewed batches nih-years-00 and -01 exactly on the
NIH-family dev copy of 5 Dec (kit readout)."""
import json
import pathlib
import re
import sys
from datetime import datetime, timezone

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
REPO = ROOT.parents[2]
sys.path.insert(0, str(ROOT / "lib"))

import nih_fold
import nih_years_append

FAM, PARENT, OTHER = 4320337357, 4320332161, 4320306076          # NIDDK (in the family); NIH itself; NSF (outside)
M = "openalex.awards.award_migration_manifest"


# ---------- the night: an NIH pair whose loser is tonight's rule target waits a night ----------

def test_an_nih_pair_whose_loser_the_rule_retires_into_is_held_not_a_chain():
    from test_nih_fold import render
    c = render(ROOT / "lib" / "build_awards.py", extra=("migration_manifest",), nih=True)
    held = dict(c.statements)["nih_held"]
    assert "'LOSER_RULE_TARGET' FROM dev.lab.ngr_s_nih_pairs p JOIN dev.lab.ngr_s_retirements_rule t ON t.canonical_id=p.loser_id" in held
    assert "'TARGET_RETIRING'" in held and "t.old_id=p.target_id" in held        # the target side is unchanged
    names = [n for n, _ in c.statements]
    assert names.index("retirements_rule") < names.index("nih_held") < names.index("RETIREMENT_CHAIN")


# ---------- DuckDB stand-in ----------

def duck():
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    con.execute("CREATE SCHEMA openalex.awards")
    con.execute(f"CREATE TABLE {M} (loser_id BIGINT, target_id BIGINT, evidence_class VARCHAR, batch_id VARCHAR, evidence_json VARCHAR, loaded_at TIMESTAMP)")
    con.execute("CREATE TABLE openalex.awards.openalex_awards (id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, amount DOUBLE)")
    con.execute("CREATE TABLE openalex.awards.award_entities (stable_id BIGINT, status VARCHAR, funder_id BIGINT, award_key VARCHAR, entity_kind VARCHAR)")
    con.execute("""CREATE TABLE feed (full_project_num VARCHAR, fy INT, application_id BIGINT, support_year INT, subproject_id VARCHAR,
        _metadata STRUCT(file_modification_time TIMESTAMP, file_path VARCHAR), core_project_num VARCHAR)""")
    con.execute("CREATE TABLE openalex.awards.award_state_transitions (run_id VARCHAR, stable_id BIGINT, status VARCHAR)")
    con.execute("CREATE TABLE openalex.awards.award_nightly_runs (run_id VARCHAR, status VARCHAR, finished_at TIMESTAMP)")
    return con


def spark_sql(sql):
    import sqlglot
    sql = sql.replace(nih_fold.YEARS_RELATIONS["feed"], "feed")
    return sqlglot.transpile(sql, read="spark", write="duckdb")[0]


def ev(core, primary, title_from, pf):
    return json.dumps({"core": core, "primary_award_id": primary, "title_from": title_from, "project_funder_id": pf, "target_funder_id": FAM})


def plant(con):
    listed = [(11, 10, "R01DK133243", "R01DK133243", "5R01DK133243-03", FAM),     # project 10 (cos's example, 5 Dec)
              (21, 20, "U01HL000002", "U01HL000002", "5U01HL000002-02", FAM),     # project 20
              (31, 30, "R21AI000003", "R21AI000003", "1R21AI000003-01", FAM),     # core 3 folded into two projects: ambiguous
              (32, 33, "R21AI000003", "R21AI000003", "1R21AI000003-01", FAM),
              (41, 40, "UL1TR000004", "UL1TR000004", "5UL1TR000004-09", FAM),     # one funder plus a blank (nih-years-01's 75)
              (42, 40, "UL1TR000004", "UL1TR000004", "5UL1TR000004-09", None),
              (51, 50, "P51OD000005", "P51OD000005", "5P51OD000005-30", FAM),     # two real funders: skipped
              (52, 50, "P51OD000005", "P51OD000005", "5P51OD000005-30", PARENT)]
    for loser, target, core, primary, tf, pf in listed:
        con.execute(f"INSERT INTO {M} VALUES (?, ?, 'NIH_PROJECT_YEAR_FOLD', 'nih-all-00', ?, NULL)", [loser, target, ev(core, primary, tf, pf)])
    con.execute(f"INSERT INTO {M} VALUES (91, 90, 'PUBLIC_SHELL_FUNDER_TWIN', 'ft-x', '{{}}', NULL)")   # another class
    served = [(101, FAM, "5r01dk133243-04", "nih_exporter", "ACTIVE", 523592.0),       # joins 10
              (102, FAM, "3r01dk133243-03s1", "nih_exporter", "ACTIVE", 1000.0),       # supplement: joins 10
              (103, PARENT, "5u01hl000002-03", "nih_exporter", "ACTIVE", None),        # filed under NIH itself: joins 20
              (104, FAM, "1r21ai000003-02", "nih_exporter", "ACTIVE", 1.0),            # ambiguous core: no
              (105, FAM, "5r01dk133243-05", "nih_exporter", "ACTIVE", 1.0),            # reopened by a one-batch undo: no
              (106, FAM, "5u54ca000006-01:7890", "nih_exporter", "ACTIVE", 1.0),       # a sub-project: no
              (107, FAM, "R01DK133243-04, R01DK133299-01", "nih_exporter", "ACTIVE", 1.0),   # two projects in one text: no
              (108, FAM, "5r01dk133243-06", "crossref", "ACTIVE", 1.0),               # not the NIH feed: no
              (109, FAM, "5r01dk133243-07", "nih_exporter", "REDIRECTED", 1.0),        # not ACTIVE: no
              (110, FAM, "5ul1tr000004-10", "nih_exporter", "ACTIVE", 7.0),            # one funder beside blanks: joins 40, carries FAM
              (111, FAM, "5p51od000005-31", "nih_exporter", "ACTIVE", 1.0),            # two real funders: no
              (112, FAM, "5r01dk999999-01", "nih_exporter", "ACTIVE", 1.0),            # no folded project: no
              (113, OTHER, "5r01dk133243-08", "nih_exporter", "ACTIVE", 1.0),          # outside the family: no
              (11, FAM, "5r01dk133243-03", "nih_exporter", "ACTIVE", 1.0)]             # already a loser on the list: no
    for i, f, num, prov, status, amount in served:
        con.execute("INSERT INTO openalex.awards.openalex_awards VALUES (?, ?, ?, ?, ?)", [i, f, num, prov, amount])
        con.execute("INSERT INTO openalex.awards.award_entities VALUES (?, ?, ?, ?, 'DIRECT')", [i, status, f, num])
    for target in (10, 20, 30, 33, 40, 50):
        con.execute("INSERT INTO openalex.awards.award_entities VALUES (?, 'ACTIVE', ?, NULL, 'DIRECT')", [target, FAM])
    con.execute("INSERT INTO openalex.awards.award_state_transitions VALUES ('undo:nih-years-00', 105, 'ACTIVE')")
    con.execute("INSERT INTO openalex.awards.award_state_transitions VALUES ('run-1', 101, 'ACTIVE')")   # an ordinary journal row


def test_the_builder_picks_exactly_the_feed_records_of_projects_folded_into_one_survivor():
    con = duck(); plant(con)
    rows = con.execute(spark_sql(nih_fold.years_batch_sql("nih-years-20261215"))).fetchall()
    got = {r[0]: r for r in rows}
    assert sorted(got) == [101, 102, 103, 110]
    assert {k: got[k][1] for k in got} == {101: 10, 102: 10, 103: 20, 110: 40}
    for loser, target, cls, batch, evidence in rows:
        e = json.loads(evidence)
        assert cls == "NIH_PROJECT_YEAR_FOLD" and batch == "nih-years-20261215"
        assert e["loser_class"] == "year_record" and e["survivor_rule"] == "newest" and e["scope"] == "all"
        assert e["source"] == nih_fold.YEARS_SOURCE
    e = json.loads(got[101][4])
    # copied from the project's live rows, so the night's one-choice gate holds by construction
    assert (e["core"], e["primary_award_id"], e["title_from"], e["project_funder_id"]) == ("R01DK133243", "R01DK133243", "5R01DK133243-03", FAM)
    assert (e["loser_award_id"], e["loser_funder_id"]) == ("5r01dk133243-04", FAM)
    assert json.loads(got[103][4])["loser_funder_id"] == PARENT
    assert json.loads(got[110][4])["project_funder_id"] == FAM                      # the real one, not the blank


def test_the_builder_matches_the_hand_batches_sql_where_they_overlap():
    """Same parse, family, class and evidence keys as nih-years-00/-01's builder (#1875 build_skip_batch.py lineage)."""
    s = " ".join(nih_fold.years_batch_sql("b").split())
    assert f"o.funder_id IN {nih_fold.FAMILY_SQL} AND o.provenance='nih_exporter'" in s
    assert nih_fold.core("o.funder_award_id") in s and nih_fold.multi("a.funder_award_id") in s
    assert "t.n_targets=1 AND t.n_primary=1 AND t.n_title=1 AND (t.n_pf=1 OR (t.n_pf=2 AND t.n_pf_real=1))" in s
    assert "LEFT ANTI JOIN used u ON u.id=a.id LEFT ANTI JOIN undone x ON x.id=a.id" in s
    assert "run_id LIKE 'undo:%'" in s


def batch_table(con, rows):
    con.execute("CREATE OR REPLACE TABLE nih_years_batch (loser_id BIGINT, target_id BIGINT, evidence_class VARCHAR, batch_id VARCHAR, evidence_json VARCHAR)")
    for r in rows:
        con.execute("INSERT INTO nih_years_batch VALUES (?, ?, ?, ?, ?)", list(r))


def gates(con):
    return {n: con.execute(spark_sql(q)).fetchone()[0] for n, q in nih_fold.years_batch_gates("nih_years_batch")}


def test_the_gates_pass_the_builders_batch_and_catch_each_fault():
    con = duck(); plant(con)
    rows = con.execute(spark_sql(nih_fold.years_batch_sql("nih-years-20261215"))).fetchall()
    batch_table(con, rows)
    assert gates(con) == {n: 0 for n, _ in nih_fold.years_batch_gates("x")}
    good = next(r for r in rows if r[0] == 101)                       # 5r01dk133243-04 into project 10
    bad = {"ONE_ROW_PER_LOSER": [good, good],
           "ALREADY_A_LOSER": [(11,) + tuple(good[1:])],
           "LOSER_ALREADY_A_TARGET": [(10, 20) + tuple(good[2:])],
           "TARGET_NOT_A_LISTED_NIH_SURVIVOR": [(good[0], 999) + tuple(good[2:])],
           "NOT_ACTIVE": [(109,) + tuple(good[1:])],
           "NUMBER_NOT_THE_CORE": [tuple(good[:4]) + (good[4].replace("5r01dk133243-04", "5r01dk999999-04"),)],
           "LOSER_NOT_THE_NIH_FEED": [(108,) + tuple(good[1:])],
           "FUNDER_NOT_THE_TARGETS": [tuple(good[:4]) + (good[4].replace(str(FAM), str(PARENT)),)]}
    for name, planted in bad.items():
        batch_table(con, planted)
        got = gates(con)
        assert got[name] > 0, (name, got)


class DuckSpark:
    """Spark's sql / createDataFrame / createOrReplaceTempView / collect on DuckDB, statements transpiled from Spark SQL."""
    def __init__(self, con):
        self.con, self.statements = con, []

    def sql(self, q):
        self.statements.append(" ".join(q.split()))
        cur = self.con.execute(spark_sql(q))
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = [dict(zip(cols, r)) for r in cur.fetchall()] if cols else []
        return Frame(self, rows, cols)

    def createDataFrame(self, rows, schema):
        return Frame(self, rows, schema)


class Frame:
    def __init__(self, spark, rows, cols):
        self.spark, self.rows, self.schema = spark, rows, cols

    def collect(self):
        return self.rows

    def createOrReplaceTempView(self, name):
        con = self.spark.con
        con.execute(f"CREATE OR REPLACE TABLE {name} (loser_id BIGINT, target_id BIGINT, evidence_class VARCHAR, batch_id VARCHAR, evidence_json VARCHAR)")
        for r in self.rows:
            con.execute(f"INSERT INTO {name} VALUES (?, ?, ?, ?, ?)", [r[c] for c in self.schema])


def at(h, m):
    return lambda: datetime(2026, 12, 15, h, m, tzinfo=timezone.utc)


def test_run_appends_one_batch_once_and_writes_nothing_on_a_second_run():
    con = duck(); plant(con); s = DuckSpark(con)
    out = nih_years_append.run(s, clock=at(22, 31))
    assert (out["batch_id"], out["rows"], out["written"], out["projects"]) == ("nih-years-20261215", 4, 4, 3)
    assert out["amount"] == 523592.0 + 1000.0 + 7.0 and out["with_amount"] == 3
    assert all(out["gate_" + n] == 0 for n, _ in nih_fold.years_batch_gates("x"))
    listed = con.execute(f"SELECT loser_id, target_id, loaded_at IS NOT NULL FROM {M} WHERE batch_id='nih-years-20261215' ORDER BY 1").fetchall()
    assert listed == [(101, 10, True), (102, 10, True), (103, 20, True), (110, 40, True)]
    inserts = [q for q in s.statements if q.startswith("INSERT")]
    assert inserts == [f"INSERT INTO {M} (loser_id,target_id,evidence_class,batch_id,evidence_json,loaded_at) SELECT "
                       "loser_id,target_id,evidence_class,batch_id,evidence_json,current_timestamp() FROM nih_years_batch"]
    again = nih_years_append.run(DuckSpark(con), clock=at(23, 16))          # the 45-min retry, or tomorrow: nothing new
    assert (again["rows"], again["written"]) == (0, 0)
    assert con.execute(f"SELECT count(*) FROM {M}").fetchone()[0] == 9 + 4


def test_dry_run_builds_and_gates_and_writes_nothing():
    con = duck(); plant(con)
    out = nih_years_append.run(DuckSpark(con), dry_run="true", clock=at(22, 31))
    assert (out["rows"], out["written"], out["dry_run"]) == (4, 0, True) and out["examples"][0] == (101, 10)
    assert con.execute(f"SELECT count(*) FROM {M}").fetchone()[0] == 9


@pytest.mark.parametrize("why, kwargs, setup, clocks", [
    ("OUTSIDE_WINDOW", {}, None, [at(21, 59)]),
    ("OUTSIDE_WINDOW", {}, None, [at(23, 30)]),
    ("NIGHTLY_RUN_IN_PROGRESS", {}, "INSERT INTO openalex.awards.award_nightly_runs VALUES ('chk', 'RUNNING', NULL)", [at(22, 31)]),
    ("FUSE", {"max_rows": "3"}, None, [at(22, 31)]),
    ("LATE_OR_NIGHTLY_STARTED", {}, None, [at(23, 29), at(23, 40)]),
    ("GATE FUNDER_NOT_THE_TARGETS", {}, "UPDATE openalex.awards.award_entities SET funder_id=4320332161 WHERE stable_id=10", [at(22, 31)]),
    ("BATCH_EXISTS", {}, f"INSERT INTO {M} VALUES (5, 6, 'NIH_PROJECT_YEAR_FOLD', 'nih-years-20261215', '{{}}', NULL)", [at(22, 31)]),
])
def test_each_guard_fails_closed_with_nothing_written(why, kwargs, setup, clocks):
    con = duck(); plant(con)
    if setup:
        con.execute(setup)
    ticks = iter(clocks + clocks[-1:] * 3)
    with pytest.raises(RuntimeError, match=why):
        nih_years_append.run(DuckSpark(con), clock=lambda: next(ticks)(), **kwargs)
    assert con.execute(f"SELECT count(*) FROM {M} WHERE loser_id>100").fetchone()[0] == 0


@pytest.mark.parametrize("kwargs", [
    {"manifest": "openalex.awards.award_migration_manifest_copy"}, {"manifest": "openalex_dev.someone.x"},
    {"max_rows": "0"}, {"max_rows": "50001"}, {"max_rows": "5e4"}, {"dry_run": "yes"},
    {"relations": {"awards": "openalex_dev.rohan_lab.x"}},                                   # other relations only with a dev manifest
    {"manifest": "openalex_dev.rohan_lab.m", "relations": {"awards": "openalex.awards.openalex_awards_v2"}},
    {"manifest": "openalex_dev.rohan_lab.m", "relations": {"bindings": "openalex_dev.rohan_lab.b"}}])
def test_parameters_are_checked_before_anything_runs(kwargs):
    with pytest.raises(RuntimeError, match="PARAMS"):
        nih_years_append.run(None, clock=at(22, 31), **kwargs)


def test_a_dev_copy_runs_outside_the_window_on_its_own_relations():
    """A dev manifest copy (the kit's proof on the 5 Dec state) may read other dev relations and run at any hour."""
    con = duck(); plant(con)
    con.execute("ATTACH ':memory:' AS openalex_dev")
    con.execute("CREATE SCHEMA openalex_dev.rohan_lab")
    for t, src in (("m", M), ("a", "openalex.awards.openalex_awards"), ("e", "openalex.awards.award_entities"),
                   ("x", "openalex.awards.award_state_transitions"), ("r", "openalex.awards.award_nightly_runs"), ("feed", "feed")):
        con.execute(f"CREATE TABLE openalex_dev.rohan_lab.{t} AS SELECT * FROM {src}")
    con.execute("UPDATE openalex.awards.award_entities SET status='GONE'")            # prod says otherwise: never read
    rel = {"awards": "openalex_dev.rohan_lab.a", "entities": "openalex_dev.rohan_lab.e", "transitions": "openalex_dev.rohan_lab.x",
           "runs": "openalex_dev.rohan_lab.r", "feed": "openalex_dev.rohan_lab.feed"}
    out = nih_years_append.run(DuckSpark(con), manifest="openalex_dev.rohan_lab.m", relations=rel, clock=at(9, 0))
    assert (out["rows"], out["written"]) == (4, 4)
    assert con.execute("SELECT count(*) FROM openalex_dev.rohan_lab.m WHERE batch_id='nih-years-20261215'").fetchone()[0] == 4
    assert con.execute(f"SELECT count(*) FROM {M}").fetchone()[0] == 9                  # prod list untouched


# ---------- the job and the notebook ----------

def job():
    yaml = pytest.importorskip("yaml")
    return yaml.safe_load((REPO / "jobs/produce_nih_pubmed_relinks.yaml").read_text())["resources"]["jobs"]["Produce_Nih_Pubmed_Relinks"]


def test_the_job_runs_the_append_beside_the_relinks_on_the_same_clock():
    j = job()
    relinks, append = j["tasks"]
    assert relinks["task_key"] == "produce_nih_pubmed_relinks" and "depends_on" not in relinks   # the first task is unchanged
    assert append["task_key"] == "append_nih_years" and "depends_on" not in append              # independent: neither waits
    assert append["notebook_task"]["notebook_path"] == "notebooks/awards/nightly_grants/AppendNihYears"
    assert (REPO / "notebooks/awards/nightly_grants/AppendNihYears.py").is_file()
    assert append["notebook_task"]["base_parameters"] == {"manifest": M, "max_rows": "50000", "dry_run": "false"}
    assert (append["max_retries"], append["min_retry_interval_millis"], append["retry_on_timeout"]) == (1, 2_700_000, False)
    _, minute, hour = j["schedule"]["quartz_cron_expression"].split()[:3]
    start = int(hour) * 60 + int(minute)
    retry = start + 1 + append["min_retry_interval_millis"] // 60_000
    first = datetime(2026, 12, 15, start // 60, start % 60, tzinfo=timezone.utc)
    second = datetime(2026, 12, 15, retry // 60, retry % 60, tzinfo=timezone.utc)
    assert nih_years_append.in_start_window(first) and nih_years_append.in_start_window(second)      # 22:30, ~23:16
    assert nih_years_append.before_write_deadline(datetime(2026, 12, 15, 23, 39, tzinfo=timezone.utc))
    assert not nih_years_append.before_write_deadline(datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc))   # the Nightly binds at 00:00
    assert start + append["timeout_seconds"] // 60 <= 24 * 60


def test_the_notebook_passes_its_widgets_to_run_and_nothing_else_writes():
    nb = (ROOT / "AppendNihYears.py").read_text()
    assert nb.startswith("# Databricks notebook source")
    assert 'sys.path.insert(0, os.path.join(os.getcwd(), "lib"))' in nb
    assert re.search(r"nih_years_append\.run\(spark, manifest=dbutils\.widgets\.get\(\"manifest\"\)\.strip\(\), "
                     r"max_rows=dbutils\.widgets\.get\(\"max_rows\"\)\.strip\(\),\s+dry_run=dbutils\.widgets\.get\(\"dry_run\"\)\.strip\(\)\)", nb)
    code = [l for l in nb.splitlines() if not l.lstrip().startswith("#")]
    assert not any(re.search(r"\b(INSERT|MERGE|DELETE|UPDATE|CREATE)\b", l) for l in code)
    lib = (ROOT / "lib" / "nih_years_append.py").read_text()
    assert len(re.findall(r"spark\.sql\(f?\"INSERT", lib)) == 1 and not re.search(r"\b(MERGE|DELETE FROM|UPDATE)\b", lib)
