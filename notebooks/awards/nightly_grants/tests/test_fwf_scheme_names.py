"""FWF's scheme name on FWF awards that have none (fwf_ids rule 5, oxjob #1765, 15 Dec 2026): read from the number's letters,
named by FWF's own list (fwf/schemes.csv), and only when the digits fit the scheme, because the reader alone also takes other
funders' numbers (AR072123 is NIH's, SFB 1283 DFG's). Offline: the wiring, and the SQL in DuckDB on numbers served 15 Dec."""
import json
import re

import pytest

from test_fwf_ids import DK, FWF, ROOT, RecordingC, duckdb, fi, load, rows

ON = {**DK, "fwf_ids": {"aliases_on": ["DK"], "scheme_names": True}}
PI = "Principal Investigator Projects"


def project(config):
    mod = load("ba_fs", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config={"package_root": str(ROOT), **config})
    mod.prepare(c); mod.allocate(c); mod.plan(c); mod.project(c)
    return [n for n, _ in c.statements], [q for n, q in c.statements if n == "awards_candidate"][0]


def test_off_renders_as_before():
    names, q = project(DK)
    assert not [n for n in names if n.startswith("fwf_scheme")]
    assert "works_api_url,priority)," in q and "funder_scheme" not in q and " fs " not in q


def test_on_fills_only_a_blank_scheme_before_the_candidate_is_built():
    names, q = project(ON)
    assert names.index("fwf_scheme_names") < names.index("awards_candidate")
    assert "works_api_url,priority,funder_scheme)," in q and "coalesce(m.payload.funder_scheme,fs.name) funder_scheme," in q
    assert "LEFT JOIN dev.lab.ngr_s_fwf_scheme_names fs ON fs.award_id=m.stable_id WHERE e.status='ACTIVE'" in q


def test_prod_config_turns_it_on():
    assert json.loads((ROOT / "config.prod.json").read_text())["fwf_ids"]["scheme_names"] is True


def test_digits_column():
    s = rows("schemes.csv")
    assert all(re.fullmatch(r"([1-7]( [1-7])*)?", r["digits"]) for r in s)
    assert [r["code"] for r in s if r["status"] == "fwf" and not r["digits"]] == ["APL", "RIE"]
    assert not [r["code"] for r in s if r["status"] == "not_fwf" and r["digits"]]


def name(numbers, config=ON):
    """{number: scheme name or None}, through the three statements scheme_names runs."""
    con = duckdb.connect()
    con.execute("CREATE TABLE metadata AS SELECT * FROM (VALUES " + ",".join(
        f"({i},{{'funder_award_id':'{n}','funder_scheme':CAST(NULL AS VARCHAR)}})" for i, n in enumerate(numbers)) + ") v(stable_id,payload)")
    con.execute(f"CREATE TABLE ngr_s_state_candidate AS SELECT stable_id,'ACTIVE' status,{FWF} funder_id FROM metadata")
    return dict(zip(numbers, run(con, config)))


def run(con, config=ON):
    c = RecordingC(config={"package_root": str(ROOT), **config})
    assert fi.scheme_names(c, "metadata") == "dev.lab.ngr_s_fwf_scheme_names"
    for n, q in c.statements:
        if n in ("fwf_scheme_blank", "fwf_scheme_reads", "fwf_scheme_names"):
            con.execute(f"CREATE TABLE ngr_s_{n} AS " + q.replace("dev.lab.", ""))
    return [r[0] for r in con.execute("SELECT f.name FROM metadata m LEFT JOIN ngr_s_fwf_scheme_names f ON f.award_id=m.stable_id ORDER BY m.stable_id").fetchall()]


@pytest.mark.parametrize("number,scheme", [
    ("P 22290", PI), ("10.55776/P32202", PI), ("P 28577 G24", PI),
    ("P09586", PI), ("P6078P", PI), ("P 8836", PI),   # before FWF's API (P is one of FWF's suffixes)
    ("P257160", PI), ("P 244920-N20", PI), ("W12060-B10", "Doctoral Programs"),   # one 0 added to P25716, P24492, W1206
    ("W1206-06", "Doctoral Programs"), ("P24433-16", PI), ("W012060-10", "Doctoral Programs"),   # a dashed part
    ("F03502", "Special Research Areas"), ("FWF-SFB041", "Special Research Areas"), ("SFB F1005", "Special Research Areas"),
    ("SFB 4305-B09", "Special Research Areas"), ("SFB 05", "Special Research Areas"), ("F4502/04", "Special Research Areas"),
    ("S09209", "National Research Networks"), ("AJS302", "International – Joint Seminars"),
    ("I 02130-B27", "International Programs"), ("D 4077", "Stand-Alone Publications"),   # Alina's list, where the API says otherwise
    ("KIN4373025", "International – Multilateral Initiatives"), ("START 101", "FWF START Awards"),   # Y101 or STA101: one name
])
def test_fwf_numbers_get_fwfs_name(number, scheme):
    assert name([number])[number] == scheme


@pytest.mark.parametrize("number", [
    "AR072123", "AR080387", "DK59936", "DK047987",      # NIH's
    "SFB 1283", "SFB 1173", "SFB 455",                  # DFG's
    "SFB 1170", "SFB 1225", "SFB 01225", "SFB 801", "FWF-SFB 980", "SFB 1102-A01", "SFB1119",   # DFG's too, though the digits would fit F
    "L100192251", "T891010726", "N500010-PRV",          # other numbers behind an FWF letter; a proVISION one behind an N
    "l 5086-B", "Project DK9", "28789", "P 12345, I 4688", "ANR-14-CE25-0004", "IPN 57-B22", "RIE 3",
])
def test_other_numbers_stay_blank(number):
    assert name([number])[number] is None


def test_only_active_fwf_awards_without_a_scheme():
    con = duckdb.connect()
    con.execute("""CREATE TABLE metadata AS SELECT * FROM (VALUES
      (0,{'funder_award_id':'P 22290','funder_scheme':CAST(NULL AS VARCHAR)}), (1,{'funder_award_id':'D4077','funder_scheme':'Book Publications'}),
      (2,{'funder_award_id':'P 22290','funder_scheme':NULL}), (3,{'funder_award_id':'P 22290','funder_scheme':NULL}),
      (4,{'funder_award_id':NULL,'funder_scheme':NULL}), (5,{'funder_award_id':'P 22290','funder_scheme':NULL})) v(stable_id,payload)""")
    con.execute(f"""CREATE TABLE ngr_s_state_candidate AS SELECT * FROM (VALUES (0,'ACTIVE',{FWF}), (1,'ACTIVE',{FWF}), (2,'ACTIVE',4320338335),
      (3,'GONE',{FWF}), (4,'ACTIVE',{FWF}), (5,'ACTIVE',NULL)) v(stable_id,status,funder_id)""")
    assert run(con) == [PI, None, None, None, None, None]
