"""Award dates no grant can have are not served (lib/award_dates.py, oxjob #4162, ticket 31353). Real SQL on DuckDB."""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
import award_dates  # noqa: E402
from test_feed_twin import DuckC  # noqa: E402

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("sqlglot")


def served(*rows, on=True):
    """rows: (id, start_date, end_date[, start_year, end_year]); years default to the dates' years. Returns {id: (s, e, sy, ey)}, counts."""
    c = DuckC(); ex = c.db.execute
    c.config = {"date_guard": True} if on else {}
    ex("CREATE TABLE awards_candidate (id BIGINT, display_name VARCHAR, start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, amount DOUBLE)")
    for row in rows:
        i, s, e = row[:3]
        sy, ey = row[3:5] if len(row) > 3 else (int(s[:4]) if s else None, int(e[:4]) if e else None)
        ex("INSERT INTO awards_candidate VALUES (?, 'T', CAST(? AS DATE), CAST(? AS DATE), ?, ?, 1.0)", [i, s, e, sy, ey])
    award_dates.guard(c)
    out = {i: (str(s) if s else None, str(e) if e else None, sy, ey)
           for i, s, e, sy, ey in ex("SELECT id, start_date, end_date, start_year, end_year FROM awards_candidate").fetchall()}
    cols = [d[0] for d in ex("SELECT * FROM awards_candidate LIMIT 0").description]
    assert sorted(cols) == sorted(["id", "display_name", "start_date", "end_date", "start_year", "end_year", "amount"])
    assert len(out) == len(rows)
    return out, c.counts


# the ticket's examples, as their funders' raw rows give them (28 Dec 2026)
TICKET = {
    5909414222: (("2023-11-13", "0224-08-16"), ("2023-11-13", None, 2023, None)),        # NIHR200695(08): year 224
    5665085134: (("2021-04-12", "0226-04-11"), ("2021-04-12", None, 2021, None)),        # COSTECH nfast-357: year 226
    7156548516: (("2022-10-02", "2202-03-30"), ("2022-10-02", None, 2022, None)),        # EPSRC 2744608: year 2202
    2110072984: (("2024-01-01", "1930-12-31"), (None, None, None, None)),                # ADA 1-24-INI-01: ends 93 years before it starts
    4393457080: (("1973-08-01", "1902-12-31"), (None, None, None, None)),                # NSF 7301509
    9000468871: (("2025-04-01", "2015-03-31"), (None, None, None, None)),                # DEFRA FC1204: which one is wrong can't be told
    3657943379: (("1964-01-01", "2073-01-01"), ("1964-01-01", None, 1964, None)),        # NSF 000C310: a 109-year grant
}


def test_the_tickets_examples():
    out, counts = served(*[(i, *d) for i, (d, _) in TICKET.items()])
    assert {i: out[i] for i in TICKET} == {i: want for i, (_, want) in TICKET.items()}
    assert (counts["date_guard_range"], counts["date_guard_order"], counts["date_guard_span"]) == (3, 3, 1)


def test_a_usaid_modification_in_2209_keeps_no_date():
    # awards_candidate had already emptied its years (a start after next year); the dates beside them go too
    out, _ = served((1860381637, "2209-06-01", "2209-07-01", None, None))
    assert out[1860381637] == (None, None, None, None)


@pytest.mark.parametrize("row", [
    (1, "2020-04-01", "2028-03-31"),          # an ordinary grant
    (2, "1731-01-01", "1731-12-31"),          # a Copley Medal: old, single-year, real
    (3, "1995-04-01", "1995-03-31"),          # a KAKEN one-year grant read a fiscal year short: fixed where it is read, not here
    (4, "1975-06-01", "2025-05-31"),          # an NIH project renewed for 50 years
    (5, None, None, None, None),
    (6, "2024-01-01", None),
    (7, None, None, 2019, 2021),
    (8, "2028-01-01", "2031-12-31", None, None),   # an announced grant: the build empties its years, its dates stay
])
def test_what_can_be_right_stays(row):
    out, counts = served(row)
    s, e = row[1:3]
    sy, ey = row[3:5] if len(row) > 3 else (int(s[:4]) if s else None, int(e[:4]) if e else None)
    assert out[row[0]] == (s, e, sy, ey)
    assert not any(counts.values())


@pytest.mark.parametrize("end", ["1970-01-01", "1900-01-01"])
def test_a_placeholder_end_goes_alone(end):
    out, counts = served((1, "2020-09-01", end))                     # NAFOSTED NVQG.2020.ĐT.15, NSF 7818763
    assert out[1] == ("2020-09-01", None, 2020, None) and counts["date_guard_order"] == 1


def test_a_year_only_record_ending_years_before_it_starts():
    out, _ = served((1, None, None, 2024, 1930), (2, None, None, 2024, 2023))
    assert out[1] == (None, None, None, None)
    assert out[2] == (None, None, 2024, 2023)                         # a year apart: a fiscal-year reading, left alone


def test_an_open_ended_appointment_loses_only_its_end():
    out, counts = served((1, "2024-01-01", "2123-12-30"), (2, "2010-07-01", "2099-12-31"))   # CONAHCYT SNII emeritus; HRSA's 2099
    assert out[1] == ("2024-01-01", None, 2024, None) and out[2] == ("2010-07-01", None, 2010, None)
    assert (counts["date_guard_range"], counts["date_guard_span"]) == (1, 1)


def test_a_year_out_of_range_with_no_date():
    out, _ = served((1, None, None, 224, None), (2, None, None, 2019, 2209))
    assert out[1] == (None, None, None, None) and out[2] == (None, None, 2019, None)


def test_off_without_the_switch():
    out, counts = served((1, "2023-11-13", "0224-08-16"), on=False)
    assert out[1] == ("2023-11-13", "0224-08-16", 2023, 224) and counts == {}


def test_wiring():
    nb = (ROOT / "NightlyGrants.py").read_text()
    assert nb.index("work_awards.run(c)") < nb.index("award_dates.guard(c)") < nb.index("award_curations.apply(c)")
    assert json.loads((ROOT / "config.prod.json").read_text())["date_guard"] is True
