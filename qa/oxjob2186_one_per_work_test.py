#!/usr/bin/env python3
"""Guard test for MatchAuthors Step 2b, "one profile per paper" (oxjob #2186 step C).

Reads the Step 2b cell straight from the notebook, takes its seat-judging SELECT, swaps tonight's tables for literal fixture
seats, runs it on a SQL warehouse, and checks which seats it blocks. The name parses and profile names come from the live
openalex.authors.author_names / openalex_authors (read only), as the nightly reads them; the test first checks that the names
of every blocking case are parsed, so a block can't pass by accident of a missing parse.

Cases (21 Nov: ORCID picks are not logged; a seat that is itself an address is never blocked): the dry run's examples (CHEN Baozhang onto Jing Chen's profile; Do Hoon Lim onto Il Han Kim's) and the forms of one
person that must pass (initials, accents, katakana vs kanji, Cyrillic vs Latin, identical names), the ORCID exemption, a tie
between two seats picked tonight, and a holder that is itself in tonight's batch.

ORCID picks (2 Dec, when the cell carries author_one_per_work_orcid_control, ORCID_MODE 'narrow'): blocked only when the ORCID
seat's printed name does not fit the profile's display name and the holder's does (W4407954469: 'Adarsh Kumar Shukla' by ORCID
onto Ashwani Kumar's profile). Not when the ORCID seat fits and the holder doesn't (a slid holder, #1893's), when neither fits,
or when either name is in another script than the profile's. Profile display names come from fixture rows (fx_prof), and the
ORCID mode's truth table is checked against the cell's own CASE.

    python3 qa/oxjob2186_one_per_work_test.py     # warehouse: $DATABRICKS_SQL_WAREHOUSE_ID or the serverless default
"""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from oxjob1861_one_seat_test import lit, run  # noqa: E402

NOTEBOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "notebooks", "end2end", "MatchAuthors.ipynb")
JING_CHEN = 5067037840   # A5067037840 'Jing Chen' (W4214559618's shared profile)

# pending (tonight): (work, seq, name, pick, method); served (already bound): (work, seq, author_id, name)
PENDING = [
    (1, 2, "CHEN Baozhang", JING_CHEN, "name"),          # profile already holds CHEN Jing at seat 3: block
    (2, 1, "Guillén-Gosálbez, G", 9000000002, "name"),   # same person (dry-run false unassign): pass
    (3, 4, "A Ronne", 9000000003, "name"),               # same person (dry-run false unassign): pass
    (4, 1, "Wei Wang", 9000000004, "name"),              # identical printed name: never blocked
    (5, 2, "CHEN Baozhang", JING_CHEN, "orcid"),         # ORCID pick: never blocked (not logged since 21 Nov)
    (6, 2, "Zhe Zhang", 9000000006, "name"),             # tonight tie: lower seat wins ...
    (6, 5, "Zhenyang Zhang", 9000000006, "vector"),      # ... the other is blocked
    (7, 1, "イサオ ハヤシ", 9000000007, "name"),            # katakana reading vs kanji: one person, pass
    (8, 3, "Кулик, Ірина Володимирівна", 9000000008, "name"),  # Cyrillic vs Latin copy: pass
    (9, 2, "J. Chen", 9000000009, "name"),               # initials form of the holder: pass
    (10, 14, "Do Hoon Lim", 9000000010, "name"),         # profile holds Il Han Kim at seat 13: block
    (11, 0, "Il Han Kim", 9000000011, "name"),           # its only other same-pick seat is tonight's seat 1 below,
    (11, 1, "Il Han Kim", 9000000011, "name"),           #   identical name: neither blocked
    (12, 3, "Junhong Li", 9000000012, "name"),           # #1893's classic: Jun Li holds the profile; full given names conflict
    (13, 2, "Chris Smith", 9000000013, "name"),          # nickname of the holder's given name (4+ letters shared): pass
    (14, 1, "Wendy Prin-Conti", 9000000014, "name"),     # the profile's other seat is an address, not a person: pass
    (16, 1758, "Schune, Philippe", 9000000016, "vector"),  # holder printed 'Schune, Ph.': an abbreviation, same person (23 Nov)
    (15, 5, "Universidad Ricardo Palma. Lima, Perú", 9000000015, "name"),  # the seat itself is an address (first shadow
                                                         #   night, 21 Nov): never blocked, so no address-named profile is minted
    # ORCID picks (2 Dec); profile names in PROFILES
    (17, 0, "Adarsh Kumar Shukla", 9000000017, "orcid"),  # misfits 'Ashwani Kumar', the holder fits: blocked (narrow)
    (18, 0, "Tim Steinert", 9000000018, "orcid"),        # fits 'Tim Steinert', the holder Nico doesn't (slid, #1893): pass
    (19, 2, "Robert Clanton", 9000000019, "orcid"),      # neither name fits 'Paul Graham': pass
    (20, 1, "К.А. Бронников", 9000000020, "orcid"),       # other script than 'Jacob Miller': no misfit, pass
    (21, 1, "Robert Clanton", 9000000021, "orcid"),      # the holder fits only across scripts: no fit, pass
    (22, 3, "Ashwani Kumar", 9000000022, "orcid"),       # identical to the holder's printed name: never blocked
    (23, 0, "Tim Steinert", 9000000023, "orcid"),        # tonight tie: the ORCID pick still wins ...
    (23, 1, "Nico Steinert", 9000000023, "name"),        # ... and the other seat is blocked (both modes)
]
PROFILES = {JING_CHEN: "Jing Chen", 9000000017: "Ashwani Kumar", 9000000018: "Tim Steinert", 9000000019: "Paul Graham",
            9000000020: "Jacob Miller", 9000000021: "A. V. Dostovalov", 9000000022: "Paul Graham", 9000000023: "Tim Steinert"}
SERVED = [
    (1, 3, JING_CHEN, "CHEN Jing"), (2, 0, 9000000002, "Guillen-Gosalbez, Gonzalo"), (3, 0, 9000000003, "Anita RøNne"),
    (4, 3, 9000000004, "Wei Wang"), (5, 3, JING_CHEN, "CHEN Jing"), (7, 0, 9000000007, "勲男 林"),
    (8, 0, 9000000008, "Kulyk, Iryna V."), (9, 0, 9000000009, "Jing Chen"), (10, 13, 9000000010, "Il Han Kim"),
    (6, 2, None, "Zhe Zhang"),   # a batch seat as served (unbound): never a holder
    (12, 1, 9000000012, "Jun Li"), (13, 0, 9000000013, "Christopher Smith"),
    (14, 0, 9000000014, "Université Sorbonne Nouvelle - Paris 3 (Francia)"), (15, 4, 9000000015, "Doris Gala A."), (16, 1757, 9000000016, "Schune, Ph."),
    (17, 2, 9000000017, "Ashwani Kumar"), (18, 1, 9000000018, "Nico Steinert"), (19, 4, 9000000019, "Jacob Miller"),
    (20, 0, 9000000020, "Jacob Miller"), (21, 0, 9000000021, "К.А. Бронников"), (22, 5, 9000000022, "Ashwani Kumar"),
]
EXPECT = {(1, 2): "blocked", (6, 5): "blocked", (10, 14): "blocked", (12, 3): "blocked", (23, 1): "blocked"}   # every other seat: no row
EXPECT_NARROW = {(5, 2): "blocked", (17, 0): "blocked"}   # ORCID picks, only when the cell has the ORCID mode
MUST_PARSE = ["Schune, Philippe", "Schune, Ph.", "CHEN Baozhang", "CHEN Jing", "Zhe Zhang", "Zhenyang Zhang", "Do Hoon Lim", "Il Han Kim", "Junhong Li", "Jun Li",
              "Jing Chen", "Adarsh Kumar Shukla", "Ashwani Kumar", "Tim Steinert", "Nico Steinert", "Paul Graham", "Robert Clanton", "Jacob Miller",
              "К.А. Бронников", "A. V. Dostovalov"]


def cell():
    cells = ["".join(c["source"]) for c in json.load(open(NOTEBOOK))["cells"]]
    return next(c for c in cells if c.startswith("-- oxjob #2186 step C"))


NARROW = "one_per_work_orcid_mode" in cell()


def step_select():
    """The cell's three statements (stage -> features -> judge) composed into one SELECT over the fixture tables."""
    cell_ = cell()
    stage = re.search(r"CREATE OR REPLACE TABLE openalex\.authors\.one_per_work_stage\n  COMMENT '[^']*' AS\n(.*?);\nCREATE OR REPLACE TABLE "
                      r"openalex\.authors\.one_per_work_stage_f", cell_, re.S).group(1)
    feat = re.search(r"CREATE OR REPLACE TABLE openalex\.authors\.one_per_work_stage_f\n  COMMENT '[^']*' AS\n(.*?);\nINSERT INTO", cell_, re.S).group(1)
    judge = (re.search(r"END AS mode\n +FROM \((.*)\) c\)\nWHERE mode IN", cell_, re.S) if NARROW else
             re.search(r"SELECT c\.\*, one_per_work_mode AS mode FROM \((.*)\) c\nWHERE one_per_work_mode", cell_, re.S)).group(1)
    assert feat.count("openalex.authors.openalex_authors") == 1
    feat = feat.replace("openalex.authors.openalex_authors", "fx_prof")   # fixture profile names
    assert "openalex.authors.pending_author_assignments" in stage and "openalex.works.work_authors_curated" in stage
    stage = (stage.replace("openalex.authors.pending_author_assignments", "fx_pending")
             .replace("openalex.works.work_authors_curated", "fx_served").replace("one_per_work_mode IN ('shadow', 'on')", "TRUE"))
    feat = feat.replace("openalex.authors.one_per_work_stage", f"({stage})", 1)
    return judge.replace("openalex.authors.one_per_work_stage_f", f"({feat})")   # read twice (seats, holders)


def num(v):
    return "CAST(NULL AS BIGINT)" if v is None else f"CAST({v} AS BIGINT)"


def build_sql():
    pend = " UNION ALL ".join(
        f"SELECT {num(w)} AS work_id, {s} AS author_sequence, {lit(n)} AS raw_author_name, 'MATCHED' AS match_outcome, "
        f"{num(a)} AS existing_author_id, {lit(m)} AS match_method, CAST(NULL AS STRING) AS name_match_tier"
        for w, s, n, a, m in PENDING)
    served = " UNION ALL ".join(
        f"SELECT {num(w)} AS work_id, {s} AS author_sequence, {num(a)} AS author_id, {lit(n)} AS raw_author_name"
        for w, s, a, n in SERVED + [(w, s, a, n) for w, s, n, a, _ in PENDING])   # tonight's seats are served too (as bound)
    prof = " UNION ALL ".join(f"SELECT {num(i)} AS id, {lit(n)} AS display_name, {lit(n)} AS full_name" for i, n in PROFILES.items())
    return (f"WITH fx_pending AS ({pend}), fx_served AS ({served}), fx_prof AS ({prof}) "
            f"SELECT work_id, author_sequence, action FROM ({step_select()}) ORDER BY 1, 2")


def mint_skips_blocked():
    """22 Nov (Nick, option 1): a blocked seat is left blank. Step 3's mint must skip match_outcome 'BLOCKED_SAME_WORK'."""
    cells = ["".join(c["source"]) for c in json.load(open(NOTEBOOK))["cells"]]
    mint = next(c for c in cells if "CREATE OR REPLACE TABLE openalex.authors.author_matching_mint_seats" in c)
    step2b = next(c for c in cells if c.startswith("-- oxjob #2186 step C"))
    assert "AND pa.match_outcome <> 'BLOCKED_SAME_WORK'" in mint, "Step 3 would mint blocked seats"
    assert "p.match_outcome = 'BLOCKED_SAME_WORK'" in step2b, "Step 2b no longer marks blocked seats"
    print("PASS  Step 3 mints no seat Step 2b blocked (left blank)")


def orcid_mode_table():
    """The ORCID mode never exceeds the main mode; ORCID log rows carry it, and only 'on' rows are applied."""
    cell_ = cell()
    expr = re.search(r"SET VAR one_per_work_orcid_mode = (CASE.*?END);", cell_, re.S).group(1)
    assert "CASE WHEN c.match_method = 'orcid' THEN one_per_work_orcid_mode ELSE one_per_work_mode END AS mode" in cell_
    assert "WHERE run_date = current_date() AND action = 'blocked' AND mode = 'on') b" in cell_
    want = {("off", c): "off" for c in (None, "off", "shadow", "on")}
    want.update({("shadow", None): "shadow", ("shadow", "off"): "off", ("shadow", "shadow"): "shadow", ("shadow", "on"): "shadow",
                 ("on", None): "shadow", ("on", "off"): "off", ("on", "shadow"): "shadow", ("on", "on"): "on"})
    q = " UNION ALL ".join(
        f"SELECT {lit(m)}, {lit(c or 'empty')}, " + expr.replace("one_per_work_mode", lit(m)).replace(
            "(SELECT FIRST(mode) FROM openalex.authors.author_one_per_work_orcid_control)", f"CAST({lit(c) if c else 'NULL'} AS STRING)")
        for m, c in want)
    got = {(m, None if c == "empty" else c): v for m, c, v in run(q)}
    bad = {k: (v, got.get(k)) for k, v in want.items() if got.get(k) != v}
    assert not bad, f"ORCID mode table wrong: {bad}"
    print(f"PASS  ORCID mode table ({len(want)} cases): never above the main mode, empty control = shadow")


def main():
    mint_skips_blocked()
    if NARROW:
        orcid_mode_table()
    expect = {**EXPECT, **(EXPECT_NARROW if NARROW else {})}
    print("cell:", "ORCID picks under the rule (narrow)" if NARROW else "ORCID picks exempt")
    names = ", ".join(lit(n) for n in MUST_PARSE)
    parsed = {r[0] for r in run(f"SELECT raw_author_name FROM openalex.authors.author_names WHERE raw_author_name IN ({names}) "
                               f"AND match_last IS NOT NULL")}
    missing = [n for n in MUST_PARSE if n not in parsed]
    assert not missing, f"author_names lacks parses for {missing}: the blocking cases would pass vacuously"
    got = {(int(w), int(s)): a for w, s, a in run(build_sql())}
    ok = True
    for w, s, n, a, m in PENDING:
        want, have = expect.get((w, s)), got.get((w, s))
        mark = "PASS" if want == have else "FAIL"
        ok &= want == have
        print(f"{mark}  work {w} seat {s} {n!r} ({m}): expected {want or 'no row'}, got {have or 'no row'}")
    print(f"{sum(1 for k in [(w, s) for w, s, *_ in PENDING] if expect.get(k) == got.get(k))}/{len(PENDING)} seats as expected")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
