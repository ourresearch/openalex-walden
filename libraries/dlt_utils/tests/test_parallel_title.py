"""Tests for openalex.dlt.parallel_title (oxjob #3767): run from libraries/dlt_utils with python -m pytest tests/test_parallel_title.py

The rule is SQL (run on Databricks: oxjob #3767's dry run on night 2026-12-20 matched its scratch rule on all 342,964 splits);
these tests pin what the generated cells must hold and that CreateWorkAlternateTitles carries them as the module writes them."""
import json
import re
from pathlib import Path

from openalex.dlt import author_statement as A
from openalex.dlt import parallel_title as P

ROOT = Path(__file__).resolve().parents[3]


def _alt_nb_sources():
    nb = json.loads((ROOT / P.ALT_NOTEBOOK).read_text(encoding="utf-8"))
    return ["".join(c["source"]) for c in nb["cells"]]


def test_notebook_cells_are_the_module():
    assert P.alternate_titles_cells_in_notebook() == {P.CANDIDATES_CELL: P.candidates_cell_sql(), P.KEEP_CELL: P.keep_cell_sql()}, \
        "CreateWorkAlternateTitles' #3767 cells differ from the module: regenerate (write_alternate_titles_cells)"


def test_cell_order_candidates_then_alternates_then_keep():
    srcs = _alt_nb_sources()
    first = lambda prefix: next(i for i, s in enumerate(srcs) if s.startswith(prefix))  # noqa: E731
    cand, alts, keep = first(P.CANDIDATES_CELL), first(P.ALTERNATES_CELL), first(P.KEEP_CELL)
    assert first("-- oxjob #3662: the other titles each DataCite") < cand < alts < keep
    assert P.ALTERNATES_NOTE in srcs[alts] and P.ALTERNATES_SELECT_NEW in srcs[alts] and P.ALTERNATES_JOIN_NEW in srcs[alts]
    assert P.alternates_cell_sql(srcs[alts]) == srcs[alts]  # idempotent


def test_no_semicolon_or_job_dollar_inside_sql_strings():
    # the notebook runner splits a cell at every ';' outside quotes it can track: none inside the rule's string literals,
    # and no '$1' / '$name' a job run would blank
    sql = P.decisions_sql("x")
    assert ";" not in sql
    assert not re.search(r"\$[0-9A-Za-z_{]", sql)
    on = P.candidates_cell_sql(True)
    assert on.count("BEGIN") == 2 and on.rstrip().endswith("END") and "DECLARE EXIT HANDLER" in on


def test_switch():
    off = P.candidates_cell_sql(False)
    assert "BEGIN" not in off and "SELECT" not in off and off.count("CREATE OR REPLACE TABLE " + P.CANDIDATES_TABLE) == 1
    on = P.candidates_cell_sql(True)
    assert "WHERE decision = 'split'" in on and "work_curated_fields WHERE title IS NOT NULL" in on
    assert "openalex_works_base" in on and "SET t.title" not in on and "UPDATE" not in on  # title itself is never written


def test_keep_cell_needs_the_second_half_in_alternate_titles():
    k = P.keep_cell_sql()
    assert f"FROM {P.CANDIDATES_TABLE} p" in k and f"JOIN {P.ALTERNATES_TABLE} a" in k and "exists(a.alternate_titles" in k


def test_holds_are_in_the_rule():
    sql = P.decisions_sql("x")
    for why in ("two or more separators", "Latin title (other-script label in brackets)", "Hangul and Han",
                "meeting or series label word", "book review", "a half leaves a bracket open", "a half leaves a quote open",
                "a half reads as a citation", "Latin halves joined by a semicolon", "second half is a review citation"):
        assert "hold: " + why in sql, why
    for w in ("記念", "研究会", "講演", "支部", "特集", "大会", "号"):
        assert w in P.LABEL_WORDS


def test_word_lists_do_not_overlap():
    assert not set(P.EN) & set(P.ROM) and not set(P.EN_WEAK) & set(P.ROM)


def test_suffix_rebuilds_the_title_for_the_examples():
    # the SQL's split, mirrored: served + suffix == title, and the second half is the end of the suffix
    for title, served, parallel in (
        ("Qualidade de vida de pacientes em tratamento hemodialítico em um município da Baixada Maranhense / Quality of life of "
         "patients under hemodialytic treatment in a municipality of Baixada Maranhense",
         "Qualidade de vida de pacientes em tratamento hemodialítico em um município da Baixada Maranhense",
         "Quality of life of patients under hemodialytic treatment in a municipality of Baixada Maranhense"),
        ("디지털 컨버전스를 활성화 할 수 있는 협상 방법론에 관한 연구 = A study of negotiation approach",
         "디지털 컨버전스를 활성화 할 수 있는 협상 방법론에 관한 연구", "A study of negotiation approach"),
    ):
        suffix = title[len(served):]
        assert title.startswith(served) and served + suffix == title and suffix.endswith(parallel)


def test_enriched_cell_after_the_statement_cell_and_before_the_hash():
    nb = json.loads((ROOT / P.ENRICHED_NOTEBOOK).read_text(encoding="utf-8"))
    srcs = ["".join(c["source"]) for c in nb["cells"]]
    first = lambda prefix: next(i for i, s in enumerate(srcs) if s.startswith(prefix))  # noqa: E731
    assert P.enriched_cell_in_notebook() == P.enriched_cell_sql(), "regenerate (parallel_title.write_enriched_cell)"
    assert first(P.AFTER_CELL) + 1 == first(P.ENRICHED_CELL) < first("-- Per-run scratch (recreated every run")
    cell = P.enriched_cell_sql()
    assert "t.title_author_statement IS NULL AND t.title_abstract_number IS NULL AND t.title = p.served || p.suffix" in cell
    assert "SET t.title =" not in cell and "DECLARE EXIT HANDLER" in cell and A.STATEMENT_COLUMN in cell
    for marker in (r"\bRLIKE\b|\bregexp_\w+\s*\(", r"\bCASE\b", r"->", r"\bOVER\s*\(", r"\bopenalex\.\w+\.\w+\s*\("):
        assert not re.search(marker, re.sub(r"--[^\n]*", "", cell), re.I), marker  # no logic in Works_Enriched (#2198)


def test_review_fixes_20_dec():
    """Desk's outside review (20 Dec 2026): #3359's cuts and IUCN accounts stay out of the candidates, the keep cell fails
    safe, and three holds (an open full-width bracket, a cut HTML entity, a bracketed institution or journal name)."""
    import re
    cand = P.candidates_cell_sql(switch_on=True)
    assert f"LEFT ANTI JOIN (SELECT work_id FROM {P.STATEMENT_DECISIONS_TABLE} WHERE suffix IS NOT NULL) st" in cand
    assert f"NOT coalesce(w.doi LIKE '{P.IUCN_DOI}', false)" in cand
    keep = P.keep_cell_sql()
    assert "DECLARE EXIT HANDLER FOR SQLEXCEPTION" in keep and keep.count(f"CREATE OR REPLACE TABLE {P.TABLE}") == 2
    sql = P.decisions_sql("x")
    for why in ("a half leaves a full-width bracket open", "a half ends in a cut HTML entity",
                "bracket holds an institution or journal name"):
        assert "hold: " + why in sql
    org = re.compile(P._ORG.replace("\\\\", "\\"))
    assert org.search("University of Tokyo") and org.search("The Journal of Applied Physics")
    assert not org.search("A study of nationality")
