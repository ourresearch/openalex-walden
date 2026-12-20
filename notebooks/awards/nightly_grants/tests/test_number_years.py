"""Start year read from the grant number (lib/number_years.py, years/number_years.csv; IAMHRF item 5).

The reference cases need nothing but pytest. The SQL tests transpile the Spark SQL with sqlglot and run it in DuckDB (RE2, as
the table's no-lookaround rule assumes); they are skipped when either is missing:
    uv run --with pytest --with sqlglot --with duckdb python -m pytest -q tests/test_number_years.py"""
import json
import pathlib
import re
import shutil
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import create_api
import number_years
import sync_awards

ROWS = number_years.read_table(ROOT)
CNPQ = next(r for r in ROWS if r["funder"] == "CNPq")
TS = "2026-12-03 00:00:00"

# (number as deposited, year read or None, distinct numbers counted)
CASES = [
    ("216981/2014-0", 2014, 1),                       # IAMHRF's example, G4696599531
    ("305402/2017–7", 2017, 1),                  # en dash
    ("307742/2022‐9", 2022, 1),                  # hyphen character U+2010
    ("168643/2017\\u20130", 2017, 1),                 # the dash as escaped text
    ("88887.136273/2017&#8211;00", None, 1),          # an HTML-entity dash on a CAPES number: still not CNPq
    ("470567/2009&#8211;0", 2009, 1),                 # ... and on a CNPq one
    ("140.368/2021-3", 2021, 1),                      # dot as thousands separator
    ("407,190/2012‐0", 2012, 1),                 # comma as thousands separator
    ("315 092/2020-3", 2020, 1),                 # thin space as thousands separator
    ("443775 / 2018-4", 2018, 1),
    ("470413 2012-3", 2012, 1),                       # space for the slash
    ("CNPq-454700-2014-8", 2014, 1),                  # hyphen for the slash
    ("409820/2023  7", 2023, 1),                      # spaces for the dash
    ("300384/96-0", 1996, 1),                         # two-digit year: 51-99 are 19yy
    ("573589/08–9", 2008, 1),                    # ... 00-50 are 20yy
    ("Grant Number 424853/2018-3", 2018, 1),
    ("#306623/2018-8", 2018, 1),
    ("proc.405940/2022-0", 2022, 1),                  # a word's full stop before the number
    ("311882/2020-0.", 2020, 1),
    ("(Produtividade em Pesquisa, N° 300949/2012-0)", 2012, 1),
    ("405940/2022-0,405940/2022-0", 2022, 1),         # the same number twice is one number
    ("482299/2013-4 and 478947/2013-5", 2013, 2),     # two numbers: MANY_NUMBERS
    ("(470589/2010-8; 476019/2012-5)", 2010, 2),
    ("475279 2010-7 and 470932 2011-2", 2010, 2),
    # decoys the rule must not read
    ("2013/12345-6", None, 0),                        # FAPESP
    ("#2023/16571-9", None, 0),
    ("13/12345-6", None, 0),
    ("88887.675682/2022-00", None, 1),                # CAPES process number
    ("88881.689557/2022-0", None, 1),                 # ... with one check digit
    ("23038.006964/2014-43", None, 1),                # federal SEI process number
    ("Finance Code 001", None, 0),                    # CAPES finance code
    ("CAPES, Finance Code 001", None, 0),
    ("E-26/202.880/2017", None, 1),                   # FAPERJ
    ("E-26/010.001234/2019", None, 1),
    ("APQ-01265-23", None, 0),                        # FAPEMIG
    ("#21/2551-0001935-2", None, 0),                  # FAPERGS
    ("LA/P/0079/2020", None, 0),                      # FCT (Portugal)
    ("PID2020115930GA100", None, 0),                  # AEI (Spain)
    ("03/2024", None, 0),                             # a call number
    ("704222/2009", None, 1),                         # no check digit: not read (FAPERJ's shape without E-26)
    ("210.330/2022", None, 1),
    ("3005087/2024-0", None, 1),                      # seven digits
    ("04413/2016-0", None, 0),                        # five digits
    ("", None, 0),
]


@pytest.mark.parametrize("raw,year,numbers", CASES)
def test_reference_reads_cnpq_numbers_and_leaves_decoys(raw, year, numbers):
    assert number_years.read_number(raw, CNPQ) == (year, numbers)


def test_outcomes_in_order():
    o = number_years.outcome
    assert o(None, 0, 1951, 2026, 2020) == "NO_NUMBER"
    assert o(2013, 2, 1951, 2026, 2020) == "MANY_NUMBERS"
    assert o(1015, 1, 1951, 2026, 2018) == "BEFORE_FUNDER"     # 140170/1015-4: a typo
    assert o(2105, 1, 1951, 2026, 2017) == "AFTER_RUN_YEAR"
    assert o(2014, 1, 1951, 2026, None) == "NO_PAPER"
    assert o(2014, 1, 1951, 2026, 2012) == "AFTER_PAPER"
    assert o(2014, 1, 1951, 2026, 2014) == "READ"              # a paper of the filing year itself
    assert o(1951, 1, 1951, 2026, 1960) == "READ"


def test_the_table_is_checked_before_use(tmp_path):
    (tmp_path / "years").mkdir()
    head = ",".join(number_years.COLUMNS)
    good = (ROOT / number_years.TABLE).read_text(encoding="utf-8").splitlines()[1]
    def table(line):
        (tmp_path / number_years.TABLE).write_text(head + "\n" + line + "\n", encoding="utf-8")
        return number_years.read_table(tmp_path)
    assert table(good)[0]["funder_id"] == "4320322025"
    with pytest.raises(ValueError, match="example"):
        table(good.replace(",2014,", ",2015,"))
    with pytest.raises(ValueError, match="lookaround"):
        table(good.replace("(?:[^0-9.,/]", "(?<![0-9])(?:[^0-9.,/]"))
    with pytest.raises(ValueError, match="backslash"):
        table(good.replace("[0-9]{3}[., ]?", "[0-9]{3}[.\\s]?"))
    with pytest.raises(ValueError, match="year_group"):
        table(good.replace('",2,"', '",9,"'))
    with pytest.raises(ValueError, match="listed twice"):
        table(good + "\n" + good)


def test_a_two_digit_year_takes_the_one_century_after_the_funders_first_year():
    assert number_years.year_of("51", 1951) == 1951 and number_years.year_of("50", 1951) == 2050
    assert number_years.year_of("2014", 1951) == 2014 and number_years.year_of("201", 1951) is None


# ---------- the Spark SQL, in DuckDB ----------
class DuckC:
    """Runs number_years.project offline: artifacts are DuckDB tables, :ts is the run time, checks raise."""
    def __init__(self, mark=None, awards=(), links=(), works=()):
        duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.con = duckdb.connect()
        self.r, self.counts, self.checks = "t_", {}, {}
        self.config = {"package_root": str(ROOT)}
        if mark is not None:
            self.config["number_years"] = {"mark": mark}
        self.con.execute("CREATE TABLE works_v(id BIGINT, publication_year BIGINT)")
        self.con.execute("CREATE TABLE t_awards_candidate(id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, start_year BIGINT, "
                         "start_date DATE, end_year BIGINT, display_name VARCHAR)")
        for table, n, rows in (("t_awards_candidate", 7, list(awards)), ("works_v", 2, list(works))):
            if rows:
                self.con.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * n)})", rows)
        self.con.execute("CREATE TABLE t_embedded_links_resolved(work_id BIGINT, old_id BIGINT, stable_id BIGINT, status VARCHAR, route VARCHAR)")
        if links:
            self.con.executemany("INSERT INTO t_embedded_links_resolved VALUES (?,?,?,?,?)", [(w, a, a, s, "ENTITY") for w, a, s in links])

    def duck(self, sql):
        return self.sqlglot.transpile(sql.replace(":ts", f"'{TS}'"), read="spark", write="duckdb")[0]

    def artifact(self, name, query):
        self.con.execute(f"CREATE OR REPLACE TABLE {self.r}{name} AS {self.duck(query)}")
        return self.r + name

    def zero(self, name, query):
        rows = self.con.execute(self.duck(f"SELECT * FROM ({query}) x LIMIT 20")).fetchall()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + ": " + repr(rows))

    def count(self, name, relation):
        self.counts[name] = self.con.execute(self.duck(f"SELECT count(*) FROM {relation}")).fetchone()[0]

    def rows(self, sql):
        return self.con.execute(sql).fetchall()


def test_the_sql_reads_every_case_as_the_reference_does():
    awards = [(i, 4320322025, raw, None, None, None, None) for i, (raw, _, _) in enumerate(CASES, 1)]
    c = DuckC(awards=awards)
    c.artifact("parsed", number_years.parse_sql("t_awards_candidate", ROWS))
    got = {i: (y, n) for i, y, n in c.rows("SELECT id, year, numbers FROM t_parsed")}
    assert got == {i: (y, n) for i, (_, y, n) in enumerate(CASES, 1)}


FIXTURE = dict(
    awards=[(1, 4320322025, "216981/2014-0", None, None, None, "read"),
            (2, 4320322025, "305402/2017-7", 2019, None, 2021, "a source year stays"),
            (3, 4320322025, "305403/2017-7", None, "2016-05-01", None, "a source date stays (and its year is not ours to set)"),
            (4, 4320322025, "234625/2014-7", None, None, None, "after its paper"),
            (5, 4320322025, "311988/2017-2", None, None, None, "no paper"),
            (6, 4320322025, "2013/12345-6", None, None, None, "FAPESP"),
            (7, 4320322025, "482299/2013-4 and 478947/2013-5", None, None, None, "two numbers"),
            (8, 4320322025, "140170/1015-4", None, None, None, "before CNPq"),
            (9, 4320322025, "306006/2105-4", None, None, None, "after this year"),
            (10, 4320322025, "300384/96-0", None, None, None, "two-digit year"),
            (11, 123, "216981/2014-0", None, None, None, "another funder's record, same text"),
            (12, 4320322025, "302302/2015-1", None, None, None, "an undated paper and a removed link only")],
    links=[(101, 1, "ACTIVE"), (102, 1, "ACTIVE"), (103, 2, "ACTIVE"), (104, 4, "ACTIVE"), (105, 7, "ACTIVE"), (106, 8, "ACTIVE"),
           (107, 9, "ACTIVE"), (108, 10, "ACTIVE"), (109, 11, "ACTIVE"), (110, 12, "ACTIVE"), (111, 12, "GONE")],
    works=[(101, 2016), (102, 2014), (103, 2019), (104, 2012), (105, 2015), (106, 2018), (107, 2017), (108, 1999), (109, 2015),
           (110, 1066), (111, 2020)])


@pytest.mark.parametrize("mark", [False, True])
def test_project_fills_only_blank_years_in_both_settings(mark):
    c = DuckC(mark=mark, **FIXTURE)
    number_years.project(c)
    cols = [d[0] for d in c.con.execute("SELECT * FROM t_awards_candidate LIMIT 0").description]
    assert ("start_year_basis" in cols) == mark                  # unmarked: the table's columns are as before
    got = dict(c.rows("SELECT id, start_year FROM t_awards_candidate"))
    assert got == {1: 2014, 2: 2019, 3: None, 4: None, 5: None, 6: None, 7: None, 8: None, 9: None, 10: 1996, 11: None, 12: None}
    outcomes = dict(c.rows("SELECT id, outcome FROM t_number_years"))
    assert outcomes == {1: "READ", 4: "AFTER_PAPER", 5: "NO_PAPER", 6: "NO_NUMBER", 7: "MANY_NUMBERS",
                        8: "BEFORE_FUNDER", 9: "AFTER_RUN_YEAR", 10: "READ", 12: "NO_PAPER"}
    assert c.counts["number_years_read"] == 2 and c.counts["number_years_no_paper"] == 2 and sum(
        v for k, v in c.counts.items() if k.startswith("number_years_")) == 9
    assert all(c.checks.values()) and set(c.checks) == {"NUMBER_YEARS_UNIQUE", "NUMBER_YEARS_SAME_ROWS", "NUMBER_YEARS_ONLY_BLANK_YEARS"}
    if mark:
        assert dict(c.rows("SELECT id, start_year_basis FROM t_awards_candidate WHERE start_year_basis IS NOT NULL")) == {
            1: "grant_number", 10: "grant_number"}
    assert c.rows("SELECT end_year FROM t_awards_candidate WHERE id IN (1, 10)") == [(None,), (None,)]   # only the start year


def test_without_the_config_key_nothing_runs():
    c = DuckC(**FIXTURE)
    number_years.project(c)
    assert c.counts == {} and c.rows("SELECT count(*) FROM t_awards_candidate WHERE start_year IS NOT NULL") == [(1,)]


def test_the_gate_stops_a_night_that_would_change_a_source_year(monkeypatch):
    c = DuckC(mark=False, **FIXTURE)
    # a broken rule that also "reads" awards that already have a year or a date: the gate must refuse it
    monkeypatch.setattr(number_years, "parse_sql", lambda a, rows: f"""SELECT id,funder_id,funder_award_id,1951 earliest_year,
        2010 year,1 numbers FROM {a}""")
    with pytest.raises(RuntimeError, match="NUMBER_YEARS_ONLY_BLANK_YEARS"):
        number_years.project(c)


# ---------- the mark: payload, content hash, search mapping, config ----------
BASE = (ROOT / "sql/api_hash_expression.sql").read_text().strip()


def test_the_basis_wraps_the_hash_only_where_set():
    cols = {"id", "keywords", "sustainable_development_goals", "recipients_full"}
    old = create_api.hash_expression(BASE, cols)
    new = create_api.hash_expression(BASE, cols | {"start_year_basis"})
    assert new == f"CASE WHEN start_year_basis IS NULL THEN {old} ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),start_year_basis)) END"
    assert create_api.hash_expression(BASE, {"id"}) == BASE


def test_the_payload_carries_the_basis_next_to_the_year_only_when_marked():
    payload = (ROOT / "sql/api_payload.sql").read_text()
    assert payload.count(create_api.YEAR_ANCHOR) == 1
    src = (ROOT / "lib/create_api.py").read_text()
    assert "basis=number_years.marked(c)" in src and "({BASIS_COLUMN} if basis else set())" in src


def test_search_requires_the_basis_mapping_only_when_marked():
    assert sync_awards.BASIS_MAPPING == {"start_year_basis": {"type": "keyword"}}
    assert "start_year_basis" not in sync_awards.AWARD_FIELD_MAPPINGS
    resp = {"awards-v4": {"mappings": {}}}
    assert sync_awards.mapping_mismatches(resp, "awards-v4", sync_awards.BASIS_MAPPING) == ["start_year_basis"]
    resp = {"awards-v4": {"mappings": {"start_year_basis": {"mapping": {"start_year_basis": {"type": "keyword"}}}}}}
    assert sync_awards.mapping_mismatches(resp, "awards-v4", sync_awards.BASIS_MAPPING) == []
    assert "**(BASIS_MAPPING if number_years.marked(c) else {})}" in (ROOT / "lib/sync_awards.py").read_text()


def test_prod_config_reads_years_and_the_mark_is_one_line():
    text = (ROOT / "config.prod.json").read_text()
    mark = json.loads(text)["number_years"]["mark"]
    assert json.loads(text)["number_years"] == {"mark": mark} and mark in (False, True)
    assert f'  "number_years": {{"mark": {json.dumps(mark)}}},\n' in text      # the decision is this one line
    c = type("C", (), {"config": json.loads(text)})()
    assert number_years.enabled(c) and number_years.marked(c) == mark
    c.config["number_years"]["mark"] = not mark
    assert number_years.marked(c) == (not mark)
    del c.config["number_years"]
    assert not number_years.enabled(c) and not number_years.marked(c)


def test_the_step_runs_right_after_the_projections():
    src = (ROOT / "lib/build_awards.py").read_text()
    assert re.search(r"\n    nih_fold\.project\(c\)[^\n]*\n    grant_keys\.project\(c\)[^\n]*\n    number_years\.project\(c\)", src)


def test_the_mapping_notebook_puts_only_the_basis():
    nb = (ROOT.parents[1] / "elastic/PatchAwardStartYearBasisMapping.py").read_text()
    assert 'FIELD, MAPPING = "start_year_basis", {"type": "keyword"}' in nb and "put_mapping" in nb
