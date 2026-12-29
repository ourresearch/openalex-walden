"""The numbers step's hold list (oxjob #2373): a number on notebooks/funders/number_holds.csv is held for its funder whatever kept it,
matched on letters and digits; an empty list changes nothing; the step runs last, after every rule that keeps a number."""
import csv
import importlib.util
import re
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

ROOT = Path(__file__).resolve().parents[1]
DOE, SNSF, OTHER = 4320306084, 4320320924, 9
ROWS = [("m1", "DE-SC00112704", DOE, True, "in the registry"),      # listed, kept by the registry: held
        ("m2", "de–sc 00112704", DOE, True, "one funder"),           # another spelling of it (en dash, space): held
        ("m3", "DE-SC00112704", OTHER, True, "one funder"),          # the same text under another funder: untouched
        ("m4", "DE-SC0011270", DOE, True, "fits the format"),        # a different number: untouched
        ("m5", "10008425", SNSF, False, "held: cross-listed")]       # listed but already held: keeps its own reason


def generator():
    spec = importlib.util.spec_from_file_location("gen", ROOT.parents[1] / "scripts" / "build_funder_resolver_notebook.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run(holds):
    gen = generator()
    con = duckdb.connect()
    con.execute("CREATE SCHEMA funders")
    con.execute("CREATE TABLE funders.funder_mention_number_resolution (mention_id VARCHAR, award_id VARCHAR, funder_id BIGINT, kept BOOLEAN, reason VARCHAR)")
    con.executemany("INSERT INTO funders.funder_mention_number_resolution VALUES (?, ?, ?, ?, ?)", ROWS)
    con.execute("CREATE TABLE funders.funder_number_holds (funder_id BIGINT, number VARCHAR, reason VARCHAR)")   # the mirror's columns
    for h in holds:
        con.execute("INSERT INTO funders.funder_number_holds VALUES (?, ?, ?)", h)
    # DuckDB takes no table name before a column in UPDATE SET; Databricks takes both
    sql = gen.number_hold_cells()[1].replace("openalex.funders.", "funders.").replace("SET t.kept = false, t.reason", "SET kept = false, reason")
    con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0])
    return con.execute("SELECT mention_id, award_id, funder_id, kept, reason FROM funders.funder_mention_number_resolution ORDER BY 1").fetchall()


def test_an_empty_list_changes_nothing():
    assert run([]) == ROWS


def test_a_listed_number_is_held_for_its_funder_in_every_spelling_and_nothing_else_moves():
    held = "held: the registry stores it under another grant"
    out = run([(DOE, "de-sc00112704", held), (DOE, "DE SC00112704", held + " (second spelling)"), (SNSF, "10008425", held)])
    assert out == [("m1", "DE-SC00112704", DOE, False, held + " (second spelling)"), ("m2", "de–sc 00112704", DOE, False, held + " (second spelling)")] + ROWS[2:]


def test_the_hold_is_the_numbers_steps_last_decision():
    numbers = generator().build(on=True)[1].split("-- COMMAND ----------")
    hold = [i for i, c in enumerate(numbers) if "MERGE INTO" in c and "funder_number_holds" in c]
    deciding = [i for i, c in enumerate(numbers) if "funder_mention_number_resolution" in c and ("MERGE INTO" in c or "CREATE OR REPLACE TABLE" in c)]
    assert len(hold) == 1 and hold[0] == max(deciding)


def test_the_table_is_an_exact_mirror_of_the_csv():
    cell = generator().number_hold_cells()[0]
    mirrored = [(int(f), bytes.fromhex(n).decode(), bytes.fromhex(r).decode()) for f, n, r in re.findall(r"\((\d+),'([0-9a-f]*)','([0-9a-f]*)'\)", cell)]
    listed = [(int(r["funder_id"]), r["number"], r["reason"]) for r in csv.DictReader((ROOT / "number_holds.csv").open(newline="", encoding="utf-8"))]
    assert mirrored == listed and all(r.startswith("held: ") for _, _, r in listed)
