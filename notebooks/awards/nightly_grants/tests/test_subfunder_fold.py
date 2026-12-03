"""The sub-funder fold in shell_targets (build_awards.lineage_ctes, oxjob #2014), run offline in DuckDB on the build's own SQL.

A paper names NSF's division with the grant ('CMMI-2229228'), so the paper-built award (shell) sits under the division next to NSF's
own record. A shell its own funder places nowhere matches its nearest ROR ancestor's own records, on the number as written or with
a letters-only division prefix taken off. Exactly one record at the nearest distance proposes the fold; anything else holds.

    uv run --with pytest --with sqlglot --with duckdb python -m pytest -q notebooks/awards/nightly_grants/tests/test_subfunder_fold.py
"""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import nih_fold
from test_nih_fold import render

NSF, CMMI, CHE, DOD, ONR, NIH, NIDA, EC, ERC_UNIT = 4320306076, 501, 502, 4320338000, 503, 4320332161, 504, 4320314745, 505
NIH_IN_FAMILY = nih_fold.NIH_FAMILY[1]          # an institute on NIH's reviewed list


class DB:
    def __init__(self):
        duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.con = duckdb.connect()
        self.con.execute("ATTACH ':memory:' AS dev")
        self.con.execute("CREATE SCHEMA dev.lab")
        self.con.execute("CREATE TABLE dev.lab.ngr_s_resolved_observations (observation_key VARCHAR, stable_id BIGINT, funder_id BIGINT, "
                         "nk VARCHAR, sk VARCHAR, is_direct BOOLEAN, award_key VARCHAR)")
        self.con.execute("CREATE TABLE funder_lineage_v (funder_id BIGINT, ancestor_id BIGINT, depth INTEGER, via VARCHAR)")
        self.n = 0
        statements = dict(render(ROOT / "lib" / "build_awards.py", extra=()).statements)
        self.sql = self.sqlglot.transpile(statements["shell_targets"], read="spark", write="duckdb")[0]

    def obs(self, stable_id, funder, nk, direct, sk=None, award_key=None):   # award_key: the number as printed (default: nk)
        self.n += 1
        self.con.execute("INSERT INTO dev.lab.ngr_s_resolved_observations VALUES (?,?,?,?,?,?,?)",
                         [f"o{self.n}", stable_id, funder, nk, sk, direct, award_key or nk])
        return f"o{self.n}"

    def lineage(self, funder, ancestor, depth=1, via="ror parent"):
        self.con.execute("INSERT INTO funder_lineage_v VALUES (?,?,?,?)", [funder, ancestor, depth, via])

    def targets(self):
        rows = self.con.execute(f"SELECT shell_id, proposed_target, lineage_targets, lineage_ancestor FROM ({self.sql})").fetchall()
        return {r[0]: (r[1], r[2], r[3]) for r in rows}


def test_a_division_shell_folds_into_its_parents_record():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "2229228", True)                  # NSF's own record
    db.obs(9, CMMI, "cmmi2229228", False)            # the paper-built award under the division
    assert db.targets()[9] == (1, 1, NSF)


def test_the_number_as_written_also_matches():
    db = DB(); db.lineage(ONR, DOD, depth=2)
    db.obs(1, DOD, "n000141410394", True)
    db.obs(9, ONR, "n000141410394", False)
    assert db.targets()[9] == (1, 1, DOD)


def test_its_own_funders_record_wins():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "2229228", True)
    db.obs(2, CMMI, "cmmi2229228", True)             # the division's own record
    db.obs(9, CMMI, "cmmi2229228", False)
    assert db.targets()[9][0] == 2 and db.targets()[9][1] == 0


def test_an_ambiguous_own_funder_match_is_not_escalated():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "2229228", True)
    db.obs(2, CMMI, "cmmi2229228", True); db.obs(3, CMMI, "cmmi2229228", True)   # two own records: held, as before
    db.obs(9, CMMI, "cmmi2229228", False)
    assert db.targets()[9][0] is None and db.targets()[9][1] == 0


def test_two_parent_records_hold_it():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "2229228", True); db.obs(2, NSF, "2229228", True)
    db.obs(9, CMMI, "cmmi2229228", False)
    assert db.targets()[9] == (None, 2, NSF)


def test_two_ancestors_at_the_same_distance_hold_it():
    db = DB(); db.lineage(CHE, NSF); db.lineage(CHE, DOD)
    db.obs(1, NSF, "1955786", True); db.obs(2, DOD, "1955786", True)
    db.obs(9, CHE, "che1955786", False)
    assert db.targets()[9][0] is None and db.targets()[9][1] == 2


def test_the_nearest_ancestor_wins():
    db = DB(); db.lineage(CHE, NSF, depth=1); db.lineage(CHE, DOD, depth=2)
    db.obs(1, NSF, "1955786", True); db.obs(2, DOD, "1955786", True)
    db.obs(9, CHE, "che1955786", False)
    assert db.targets()[9] == (1, 1, NSF)


@pytest.mark.parametrize("ancestor", [NIH, NIH_IN_FAMILY, EC])
def test_the_nih_and_eu_families_keep_their_own_folds(ancestor):
    db = DB(); db.lineage(NIDA, ancestor)
    db.obs(1, ancestor, "123456789", True)
    db.obs(9, NIDA, "x123456789", False)
    assert db.targets()[9] == (None, 0, None)


def test_a_short_number_never_crosses_funders():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "1234", True)
    db.obs(9, CMMI, "cmmi1234", False)
    assert db.targets()[9] == (None, 0, None)


@pytest.mark.parametrize("via", ["same ror", "programme"])
def test_only_ror_parent_lineage_folds(via):
    db = DB(); db.lineage(CMMI, NSF, via=via)
    db.obs(1, NSF, "2229228", True)
    db.obs(9, CMMI, "cmmi2229228", False)
    assert db.targets()[9] == (None, 0, None)


def test_a_printed_prefix_comes_off_with_its_separator():
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "2229228", True)
    db.obs(9, CMMI, "cmmi2229228", False, award_key="CMMI-2229228")
    assert db.targets()[9] == (1, 1, NSF)


def test_after_a_prefix_comes_off_the_rest_must_be_the_record_number_exactly():
    """CIHR's 'PJT-153342' without its prefix is '153342'; CIHR's 2002 record '15334_2' has the same generic key but is another
    grant (blind check, 1 Dec). With the prefix off, no separators are folded."""
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "153342", True, award_key="15334_2")
    db.obs(9, CMMI, "pjt153342", False, award_key="PJT-153342")
    assert db.targets()[9] == (None, 0, None)


def test_printed_separators_fold_before_the_prefix_comes_off():
    """Papers print NSF's 1420570 as 'DMR-14-20570' or with a Unicode hyphen; the record's own number is what must not fold."""
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "1420570", True)
    db.obs(9, CMMI, "dmr1420570", False, award_key="DMR‐14-20570")
    assert db.targets()[9] == (1, 1, NSF)


def test_a_short_number_does_not_cross_funders_once_its_prefix_comes_off():
    """'CTS190069', a computing allocation, met a DOE facility proposal '190069' (blind check, 1 Dec); as written it still may."""
    db = DB(); db.lineage(CMMI, NSF)
    db.obs(1, NSF, "190069", True)
    db.obs(9, CMMI, "cts190069", False)
    db.obs(8, CMMI, "190069", False)
    t = db.targets()
    assert t[9] == (None, 0, None) and t[8] == (1, 1, NSF)
