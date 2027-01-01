"""First NIH listings and the year-to-core naming rule, using the append and projection SQL in DuckDB."""
import json

import pytest

from test_nih_alternate_ids import fold
from test_nih_fold import RecordingC
from test_nih_years_append import DuckSpark, FAM, PARENT, OTHER, M, at, batch_table, duck, ev, gates, spark_sql
import nih_fold
import nih_years_append

AWARDS = nih_fold.YEARS_RELATIONS["awards"]
ENTITIES = nih_fold.YEARS_RELATIONS["entities"]
FEED = "s3://openalex-ingest/awards/nih_reporter/"
CORE = "R01CA292649"
FIRST, SECOND = "1r01ca292649-01a1", "5r01ca292649-02"


def record(con, i, number, fy, app=1, *, funder=FAM, provenance="nih_exporter", status="ACTIVE", support=None):
    con.execute(f"INSERT INTO {AWARDS} VALUES (?, ?, ?, ?, ?)", [i, funder, number, provenance, 10.0])
    con.execute(f"INSERT INTO {ENTITIES} VALUES (?, ?, ?, ?, 'DIRECT')", [i, status, funder, number])
    con.execute("""INSERT INTO feed VALUES (?, ?, ?, ?, NULL,
        {'file_modification_time': TIMESTAMP '2026-12-01', 'file_path': 'dec.parquet'}, NULL)""", [number, fy, app, support])


def batch(con):
    return con.execute(spark_sql(nih_fold.years_batch_sql("nih-years-20261215")) + " ORDER BY loser_id").fetchall()


def execute(con, c):
    for name, statement in c.statements:
        if name == "sql":  # diagnostics that read back hold counts
            continue
        sql = spark_sql(statement.replace(c.r, ""))
        if name in c.checks:
            assert con.execute(sql).fetchall() == [], name
        else:
            con.execute(f"CREATE OR REPLACE TABLE {name} AS " + sql)


def publish(con, descriptions=None, leads=None):
    """Run the actual projection, alternate and amount statements. The input payload carries the original year.
    Mimic bindings_final for applied pairs only, so a pending loser can still appear in awards_candidate."""
    con.execute(f"CREATE OR REPLACE VIEW migration_manifest_v AS SELECT * FROM {M}")
    con.execute(f"CREATE OR REPLACE VIEW state_transitions_v AS SELECT * FROM {nih_fold.YEARS_RELATIONS['transitions']}")
    con.execute(f"""CREATE OR REPLACE TABLE nih_survivors AS SELECT DISTINCT target_id stable_id,e.funder_id pinned_funder_id
        FROM migration_manifest_v m JOIN {ENTITIES} e ON e.stable_id=m.target_id WHERE evidence_class='{nih_fold.NIH_CLASS}'""")
    con.execute(f"""CREATE OR REPLACE TABLE payloads AS SELECT o.* REPLACE (e.award_key AS funder_award_id),
        'Title '||o.id display_name, NULL::VARCHAR description, NULL::VARCHAR lead_investigator,
        NULL::VARCHAR co_lead_investigator, NULL::VARCHAR investigators, DATE '2020-01-01' start_date,
        DATE '2029-01-01' end_date, 2020 start_year, 2029 end_year, 'USD' currency, TIMESTAMP '2026-12-01' updated_date
        FROM {AWARDS} o JOIN {ENTITIES} e ON e.stable_id=o.id""")
    for col, values in (("description", descriptions), ("lead_investigator", leads)):
        for i, value in (values or {}).items():
            con.execute(f"UPDATE payloads SET {col}=? WHERE id=?", [value, i])
    con.execute(f"""CREATE OR REPLACE TABLE bindings_final AS SELECT coalesce(m.target_id,p.id) stable_id,
        p.id::VARCHAR observation_key,true is_direct,3 priority,1 source_rank,p payload
        FROM payloads p JOIN {ENTITIES} e ON e.stable_id=p.id
        LEFT JOIN migration_manifest_v m ON m.loser_id=p.id AND e.status='REDIRECTED'""")
    con.execute(f"""CREATE OR REPLACE TABLE awards_candidate AS SELECT p.* FROM payloads p
        JOIN {ENTITIES} e ON e.stable_id=p.id WHERE e.status='ACTIVE'""")
    execute(con, fold(alternate_ids=True, by_year=FEED))
    assert "nih_unlisted_primary" not in [c[0] for c in con.execute("DESCRIBE awards_candidate").fetchall()]
    con.execute(f"""UPDATE {AWARDS} o SET funder_award_id=a.funder_award_id FROM awards_candidate a WHERE o.id=a.id""")
    return dict(con.execute("SELECT id,funder_award_id FROM awards_candidate").fetchall())


def shared_other_sources(con):
    c = fold(alternate_ids=True)
    relation = c.counts["nih_core_shared_other_sources"].replace(c.r, "")
    return con.execute(spark_sql("SELECT count(*) FROM " + relation)).fetchone()[0]


def test_single_then_second_year_then_later_year_keeps_one_choice():
    con = duck()
    record(con, 101, FIRST, 2025)
    assert batch(con) == []
    assert publish(con) == {101: CORE}
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [FIRST])]
    assert con.execute("SELECT * FROM nih_by_year").fetchall() == []
    assert con.execute("SELECT display_name,amount,start_year,end_year FROM awards_candidate").fetchone() == ("Title 101", 10, 2020, 2029)
    # Before the first append only the lower ID shows the core. The new year is still a separate grant.
    record(con, 102, SECOND, 2026)
    assert publish(con) == {101: CORE, 102: SECOND}
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [FIRST])]
    row, = batch(con)
    assert row[:4] == (102, 101, nih_fold.NIH_CLASS, "nih-years-20261215")
    assert json.loads(row[4]) == {
        "core": CORE, "primary_award_id": CORE, "title_from": SECOND.upper(), "survivor_rule": "earliest_served", "scope": "all",
        "project_funder_id": FAM, "target_funder_id": FAM, "loser_funder_id": FAM, "loser_award_id": SECOND,
        "loser_class": "year_suffixed", "admitted_by": "exporter_record", "source": nih_fold.FIRST_SOURCE}
    out = nih_years_append.run(DuckSpark(con), clock=at(22, 30))
    assert out["written"] == out["projects"] == 1
    assert all(out["gate_" + name] == 0 for name, _ in nih_fold.years_batch_gates("x"))
    assert batch(con) == []
    # Nightly re-proves the pair against yesterday's core and yearly number, before the redirect.
    con.execute(f"CREATE VIEW awards_v AS SELECT * FROM {AWARDS}")
    con.execute(f"CREATE VIEW entities_allocated AS SELECT * FROM {ENTITIES}")
    con.execute("CREATE VIEW bindings AS SELECT * FROM bindings_final")
    con.execute("CREATE TABLE retirements_rule (old_id BIGINT,canonical_id BIGINT)")
    c = RecordingC()
    c.nih = True
    nih_fold.filter(c, "migration_manifest_v")
    execute(con, c)
    assert con.execute("SELECT loser_id,target_id FROM migration_proven_nih").fetchall() == [(102, 101)]
    assert publish(con) == {101: CORE, 102: SECOND}  # even if the pair has to wait a night
    con.execute(f"UPDATE {ENTITIES} SET status='REDIRECTED' WHERE stable_id=102")
    assert publish(con) == {101: CORE}
    assert con.execute("SELECT display_name,amount,funder_id FROM awards_candidate").fetchone() == ("Title 102", 20, FAM)
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [FIRST, SECOND])]
    assert [x["year"] for x in con.execute("SELECT amounts_by_year FROM nih_by_year").fetchone()[0]] == [2025, 2026]
    record(con, 103, "5r01ca292649-03", 2027)
    assert publish(con) == {101: CORE, 103: "5r01ca292649-03"}
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [FIRST, SECOND])]
    record(con, 104, "5r01ca292649-04", 2028)
    assert publish(con) == {101: CORE, 103: "5r01ca292649-03", 104: "5r01ca292649-04"}
    rows = batch(con)
    assert [(r[0], r[1]) for r in rows] == [(103, 101), (104, 101)]
    for row in rows:
        evidence = json.loads(row[4])
        assert evidence["title_from"] == SECOND.upper() and evidence["source"] == nih_fold.YEARS_SOURCE
        assert evidence["survivor_rule"] == "earliest_served"


@pytest.mark.parametrize("first,second,newest,shown", [
    ("Year one", "Year two", None, "Year two"),             # the chosen (newest) year has none: the newest year that has one
    ("Year one", "Year two", "   ", "Year two"),            # blank is none
    ("Year one", "Year two", "Not applicable", "Year two"),  # so is a placeholder the final projection would blank
    ("Year one", "N/A", None, "Year one"),                  # and a placeholder year never lends one
    ("Year one", "Year two", "Year three", "Year three"),   # the chosen year's own text always wins
    (None, None, None, None)])                              # no year has one: nothing changes
def test_a_merged_grant_keeps_a_description_when_its_chosen_year_has_none(first, second, newest, shown):
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 102, SECOND, 2026)
    record(con, 103, "5r01ca292649-03", 2027)
    texts = {101: first, 102: second, 103: newest}
    publish(con, texts)
    nih_years_append.run(DuckSpark(con), clock=at(22, 30))
    con.execute(f"UPDATE {ENTITIES} SET status='REDIRECTED' WHERE stable_id IN (102,103)")
    assert publish(con, texts) == {101: CORE}
    assert con.execute("SELECT display_name,description FROM awards_candidate").fetchone() == ("Title 103", shown)


@pytest.mark.parametrize("first,second,newest,shown", [
    ("Lead A", "Lead B", None, "Lead B"),    # the chosen (newest) year has no lead: the newest year that has one
    ("Lead A", None, None, "Lead A"),
    ("Lead A", "Lead B", "Lead C", "Lead C"),  # the chosen year's own lead always wins
    (None, None, None, None)])               # no year has one: nothing changes
def test_a_merged_grant_keeps_a_lead_when_its_chosen_year_has_none(first, second, newest, shown):
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 102, SECOND, 2026)
    record(con, 103, "5r01ca292649-03", 2027)
    leads = {101: first, 102: second, 103: newest}
    publish(con, leads=leads)
    nih_years_append.run(DuckSpark(con), clock=at(22, 30))
    con.execute(f"UPDATE {ENTITIES} SET status='REDIRECTED' WHERE stable_id IN (102,103)")
    assert publish(con, leads=leads) == {101: CORE}
    assert con.execute("SELECT display_name,lead_investigator,investigators FROM awards_candidate").fetchone() == ("Title 103", shown, None)


def test_a_backfilled_older_year_does_not_take_the_core_or_the_title():
    con = duck()
    record(con, 102, FIRST, 2025)
    record(con, 101, SECOND, 2026)
    assert publish(con) == {101: CORE, 102: FIRST}
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [SECOND])]
    row, = batch(con)
    assert row[:2] == (102, 101)
    assert json.loads(row[4])["title_from"] == SECOND.upper()


def test_a_literal_core_already_shown_under_the_same_funder_cannot_be_duplicated():
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 102, CORE, None)
    assert publish(con) == {101: FIRST, 102: CORE}
    out = nih_years_append.run(DuckSpark(con), clock=at(22, 30))
    assert out["examples"] == [(102, 101)]
    # Both rows would have to show the bare core if the redirect were held. Stop before publishing.
    with pytest.raises(AssertionError, match="NIH_CORE_UNIQUE"):
        publish(con)
    con.execute(f"UPDATE {ENTITIES} SET status='REDIRECTED' WHERE stable_id=102")
    record(con, 103, CORE.lower(), None, funder=PARENT)
    assert publish(con) == {101: CORE, 103: CORE.lower()}  # a different funder can use the same number


def test_listed_survivor_sharing_a_core_with_crossref_is_counted_once():
    con = duck()
    record(con, 101, FIRST, 2025)
    con.execute(f"INSERT INTO {M} VALUES (102,101,?,'old',?,NULL)",
                [nih_fold.NIH_CLASS, ev(CORE, CORE, FIRST, FAM)])
    record(con, 201, " r01ca292649 ", None, provenance="crossref_work_funders")
    assert publish(con) == {101: CORE, 201: " r01ca292649 "}
    assert shared_other_sources(con) == 1
    # Another source in that group still counts once. A group without ExPORTER contributes nothing.
    record(con, 202, CORE, None, provenance="datacite_work_funders")
    record(con, 203, "R01CA123456", None, provenance="crossref_work_funders")
    record(con, 204, "R01CA123456", None, provenance="europepmc_work_funders")
    publish(con)
    assert shared_other_sources(con) == 1


@pytest.mark.parametrize("number", [" r01Ca292649 ", " r01 CA 292649 ", "r01\tCA292649"])
def test_free_year_keeps_its_number_when_crossref_shows_the_core(number):
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 201, number, None, provenance="crossref_work_funders")
    assert publish(con) == {101: FIRST, 201: number}
    assert con.execute("SELECT id FROM awards_candidate_before_nih WHERE nih_unlisted_primary IS NOT NULL").fetchall() == []
    assert shared_other_sources(con) == 0


def test_a_tab_inside_another_sources_number_counts_in_the_shared_core():
    con = duck()
    record(con, 101, FIRST, 2025)
    con.execute(f"INSERT INTO {M} VALUES (102,101,?,'old',?,NULL)",
                [nih_fold.NIH_CLASS, ev(CORE, CORE, FIRST, FAM)])
    record(con, 201, "r01\tca292649", None, provenance="crossref_work_funders")
    assert publish(con) == {101: CORE, 201: "r01\tca292649"}
    assert shared_other_sources(con) == 1


def test_a_record_without_a_provenance_counts_as_another_source():
    con = duck()
    record(con, 101, FIRST, 2025)
    con.execute(f"INSERT INTO {M} VALUES (102,101,?,'old',?,NULL)",
                [nih_fold.NIH_CLASS, ev(CORE, CORE, FIRST, FAM)])
    record(con, 201, CORE, None, provenance=None)
    assert publish(con) == {101: CORE, 201: CORE}
    assert shared_other_sources(con) == 1


def test_two_exporter_records_showing_one_core_stop_even_without_a_projection_target():
    con = duck()
    record(con, 101, CORE, None)
    record(con, 102, " r01ca292649 ", None)
    with pytest.raises(AssertionError, match="NIH_CORE_UNIQUE"):
        publish(con)
    assert shared_other_sources(con) == 0


def test_a_cross_source_collision_after_a_rename_stops_and_is_excluded_from_the_count():
    con = duck()
    record(con, 101, FIRST, 2025)
    assert publish(con) == {101: CORE}
    # Simulate a collision that escaped the naming guard and rerun the publication check.
    con.execute("""INSERT INTO awards_candidate SELECT * REPLACE (201 AS id,'crossref_work_funders' AS provenance)
                   FROM awards_candidate WHERE id=101""")
    c = fold(alternate_ids=True)
    check = dict(c.statements)["NIH_CORE_UNIQUE"].replace(c.r, "")
    assert [row[:2] for row in con.execute(spark_sql(check)).fetchall()] == [(FAM, CORE)]
    assert shared_other_sources(con) == 0


def test_lowest_id_survives_but_fiscal_year_then_budget_year_then_application_then_id_pick_the_title():
    con = duck()
    for i, n, fy, app in [(11, "5R01CA292649-09", 2022, 100), (12, "5R01CA292649-01", 2023, 100),
                          (13, "1R01CA292649-02A1", 2023, 5), (15, "1R01CA292649-02A2", 2023, 20),
                          (14, SECOND, 2023, 20), (16, "3R01CA292649-03S1", 2024, 200),
                          (17, "5R01CA292649-04X1", 2025, 300)]:
        record(con, i, n, fy, app)
    # Neither a subproject nor an older object that dated the number differently sets the year.
    con.execute("""INSERT INTO feed SELECT full_project_num,2030,1000,1,'part',_metadata,NULL FROM feed WHERE application_id=5""")
    con.execute("""INSERT INTO feed SELECT full_project_num,2030,1000,1,NULL,
        {'file_modification_time':TIMESTAMP '2026-11-01','file_path':'nov.parquet'},NULL FROM feed WHERE application_id=5""")
    rows = batch(con)
    assert [(r[0], r[1]) for r in rows] == [(i, 11) for i in (12, 13, 14, 15, 16, 17)]
    assert {json.loads(r[4])["title_from"] for r in rows} == {SECOND.upper()}
    batch_table(con, rows)
    assert not any(gates(con).values())


def test_first_listing_waits_for_a_direct_dated_year_and_skips_lower_ids_that_cannot_survive():
    con = duck()
    record(con, 10, "3r01ca292649-01s1", 2027)
    record(con, 11, "5r01ca292649-03", None)
    record(con, 12, "5r01ca292649-04", 2028)
    con.execute(f"UPDATE {ENTITIES} SET entity_kind='SHELL' WHERE stable_id=12")
    assert batch(con) == []
    record(con, 14, SECOND, 2026)
    record(con, 13, FIRST, 2025)
    # Display uses all members. The append recovers the supplement's number before checking year_record().
    assert publish(con) == {10: CORE, 11: "5r01ca292649-03", 12: "5r01ca292649-04", 13: FIRST, 14: SECOND}
    rows = batch(con)
    assert [(r[0], r[1]) for r in rows] == [(i, 13) for i in (10, 11, 12, 14)]
    assert json.loads(rows[0][4])["loser_award_id"] == "3r01ca292649-01s1"
    assert {json.loads(r[4])["title_from"] for r in rows} == {SECOND.upper()}
    batch_table(con, rows)
    assert not any(gates(con).values())


def test_held_numbers_neither_fold_nor_change_names():
    con = duck()
    held = [f"5{code}CA123456-{y}" for code in ("N01", "N02", "N43", "N44") for y in ("01", "02")]
    held += ["n01ag062109-000", "n01ag062109-001", "75n90022c00017-p00005-9999-1", "hhsp23320095607wc-01",
             "y1ai0606-1-0-1", "261200700005c-1-0-0", FIRST + ":xyz", SECOND + ":9001", SECOND + "; 5r01ca123456-01",
             SECOND + ", CA123456"]
    for i, n in enumerate(held):
        record(con, i, n, 2025)
    record(con, 101, FIRST, 2025)
    record(con, 102, SECOND, 2026, provenance="crossref_work")
    record(con, 103, SECOND, 2026, funder=OTHER)
    record(con, 104, SECOND, 2026, status="REDIRECTED")
    assert batch(con) == []
    assert publish(con) == {**dict(enumerate(held)), 101: CORE, 102: SECOND, 103: SECOND}
    assert con.execute("SELECT * FROM nih_alternate_ids").fetchall() == [(101, [FIRST])]


def test_both_list_ends_and_undo_are_excluded_and_any_live_nih_row_reserves_the_core():
    con = duck()
    con.execute(f"INSERT INTO {M} VALUES (1, 2, 'PUBLIC_SHELL_FUNDER_TWIN', 'other', '{{}}', NULL)")
    for i in (1, 2, 3, 4):
        record(con, i, f"5r01ca292649-0{i}", 2020 + i)
    con.execute("INSERT INTO openalex.awards.award_state_transitions VALUES ('undo:test', 3, 'ACTIVE')")
    assert batch(con) == []
    assert publish(con) == {1: "5r01ca292649-01", 2: SECOND, 3: "5r01ca292649-03", 4: CORE}
    for target in (5, 6):
        con.execute(f"INSERT INTO {M} VALUES (?, ?, ?, 'old', ?, NULL)",
                    [target + 10, target, nih_fold.NIH_CLASS, ev(CORE, CORE, SECOND, FAM)])
    record(con, 7, "5r01ca292649-07", 2027)
    assert batch(con) == []  # even two free years cannot start a new listing for an ambiguous listed core
    assert publish(con) == {i: f"5r01ca292649-0{i}" for i in (1, 2, 3, 4, 7)}


def test_no_guess_at_a_survivor_for_mixed_funders_supplements_or_reused_numbers():
    con = duck()
    record(con, 1, FIRST, 2025)
    record(con, 2, SECOND, 2026, funder=PARENT)
    record(con, 3, "3R01CA111111-01S1", 2024)
    record(con, 4, "3R01CA111111-02S1", 2025)
    record(con, 5, "1Z01DK000111-09", 1987, support=9)
    record(con, 6, "1Z01DK000111-01", 2001, support=1)
    assert batch(con) == []


def test_a_support_year_restart_in_feed_history_holds_the_project_even_when_the_old_id_is_gone():
    con = duck()
    record(con, 1, "1Z01DK000111-01", 2001, support=1)
    record(con, 2, "5Z01DK000111-02", 2002, support=2)
    assert [r[:2] for r in batch(con)] == [(2, 1)]
    con.execute("""INSERT INTO feed SELECT '1Z01DK000111-09',1987,99,9,NULL,_metadata,'Z01DK000111' FROM feed LIMIT 1""")
    assert batch(con) == []


def test_a_year_without_a_support_year_between_two_eras_still_holds_the_project():
    con = duck()
    record(con, 1, "1Z01DK000111-01", 2001, support=1)
    record(con, 2, "5Z01DK000111-02", 2002, support=2)
    con.execute("""INSERT INTO feed SELECT '1Z01DK000111-09',1987,99,9,NULL,_metadata,'Z01DK000111' FROM feed LIMIT 1""")
    con.execute("""INSERT INTO feed SELECT '5Z01DK000111-10',1995,98,NULL,NULL,_metadata,'Z01DK000111' FROM feed LIMIT 1""")
    assert batch(con) == []  # the restart is read across the year that gives no support year


def test_a_supplement_at_the_same_support_year_a_decade_later_is_not_a_restart():
    con = duck()  # K22LM008573: years 1-3 in 2004-06, then 3K22LM008573-03S1 in FY2018 at support year 3
    record(con, 1, "1K22LM000111-01", 2004, support=1)
    record(con, 2, "5K22LM000111-02", 2005, support=2)
    record(con, 3, "5K22LM000111-03", 2006, support=3)
    con.execute("""INSERT INTO feed SELECT '3K22LM000111-03S1',2018,97,3,NULL,_metadata,NULL FROM feed LIMIT 1""")
    assert [r[:2] for r in batch(con)] == [(2, 1), (3, 1)]


def test_each_append_gate_rejects_a_bad_first_listing():
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 102, SECOND, 2026)
    record(con, 103, "3R01CA292649-03S1", 2027)
    record(con, 104, FIRST, 2025, provenance="crossref_work")
    record(con, 105, FIRST, 2025, status="REDIRECTED")
    con.execute(f"INSERT INTO {M} VALUES (11, 10, 'OTHER', 'other', '{{}}', NULL)")
    con.execute(f"INSERT INTO {M} VALUES (21, 20, ?, 'old', ?, NULL)",
                [nih_fold.NIH_CLASS, ev("R01DK133243", "R01DK133243", "5R01DK133243-03", FAM)])
    good, supplement = batch(con)
    batch_table(con, [good, supplement])
    assert not any(gates(con).values())
    bad = {
        "ONE_ROW_PER_LOSER": [good, good],
        "ALREADY_A_LOSER": [(11, *good[1:])],
        "LOSER_ALREADY_A_TARGET": [(10, *good[1:])],
        "TARGET_NOT_A_LISTED_NIH_SURVIVOR": [(103, 102, *supplement[2:])],  # newest year is the title source only
        "NOT_ACTIVE": [(105, *good[1:])],
        "NUMBER_NOT_THE_CORE": [(*good[:4], good[4].replace(SECOND, "1r01ca111111-01"))],
        "LOSER_NOT_THE_NIH_FEED": [(104, *good[1:])],
        "FUNDER_NOT_THE_TARGETS": [(*good[:4], good[4].replace(str(FAM), str(PARENT)))],
    }
    assert set(bad) == set(gates(con))
    for name, rows in bad.items():
        batch_table(con, rows)
        assert gates(con)[name] > 0, name
    batch_table(con, [good, (*supplement[:4], supplement[4].replace(SECOND.upper(), FIRST.upper()))])
    assert gates(con)["TARGET_NOT_A_LISTED_NIH_SURVIVOR"] == 1  # one good row cannot vouch for another
    batch_table(con, [(*good[:4], good[4].replace("earliest_served", "newest"))])
    assert gates(con)["TARGET_NOT_A_LISTED_NIH_SURVIVOR"] == 1
    batch_table(con, [(102, 20, *good[2:])])
    assert gates(con)["TARGET_NOT_A_LISTED_NIH_SURVIVOR"] == 1  # another core's listed survivor
    batch_table(con, [good, supplement])
    record(con, 100, "1r01ca292649-01", 2024)
    assert gates(con)["TARGET_NOT_A_LISTED_NIH_SURVIVOR"] == 1  # re-read the inputs, including the lower ID


def test_first_and_existing_listings_share_one_fuse_and_one_insert():
    con = duck()
    record(con, 101, FIRST, 2025)
    record(con, 102, SECOND, 2026)
    record(con, 103, "5r01dk133243-04", 2026)
    con.execute(f"INSERT INTO {M} VALUES (11,10,?,'old',?,NULL)",
                [nih_fold.NIH_CLASS, ev("R01DK133243", "R01DK133243", "5R01DK133243-03", FAM)])
    con.execute(f"INSERT INTO {ENTITIES} VALUES (10,'ACTIVE',?,NULL,'DIRECT')", [FAM])
    with pytest.raises(RuntimeError, match="FUSE: 2 rows"):
        nih_years_append.run(DuckSpark(con), max_rows=1, clock=at(22, 30))
    assert con.execute(f"SELECT count(*) FROM {M}").fetchone()[0] == 1
    spark = DuckSpark(con)
    out = nih_years_append.run(spark, max_rows=2, clock=at(22, 30))
    assert out["written"] == 2 and out["examples"] == [(102, 101), (103, 10)]
    assert sum(s.startswith("INSERT") for s in spark.statements) == 1


def test_backlog_size_passes_and_the_default_fuse_stops_50001_first_listing_rows():
    # Synthetic projects at STEP1's size. A third year on 1,057 of them gives 7,622 losers.
    con = duck()

    def add_projects(start, stop, third_years=0):
        con.execute(f"""CREATE OR REPLACE TABLE incoming AS
            SELECT 10*i+y id,'5r01ca'||lpad(i::VARCHAR,6,'0')||'-0'||y num,y
            FROM range({start},{stop}) p(i) CROSS JOIN range(1,4) years(y) WHERE y<3 OR i<={third_years}""")
        con.execute(f"INSERT INTO {AWARDS} SELECT id,{FAM},num,'nih_exporter',10 FROM incoming")
        con.execute(f"INSERT INTO {ENTITIES} SELECT id,'ACTIVE',{FAM},num,'DIRECT' FROM incoming")
        con.execute("""INSERT INTO feed SELECT num,2023+y,id,y,NULL,
            {'file_modification_time':TIMESTAMP '2026-12-01','file_path':'one'},substr(num,2,11) FROM incoming""")

    add_projects(1, 6566, third_years=1057)
    out = nih_years_append.run(DuckSpark(con), dry_run="true", clock=at(22, 30))
    assert (out["projects"], out["rows"], out["written"]) == (6565, 7622, 0)
    add_projects(6566, 6566 + 50001 - 7622)
    with pytest.raises(RuntimeError, match="FUSE: 50001 rows today, more than max_rows 50000"):
        nih_years_append.run(DuckSpark(con), clock=at(22, 30))
    assert con.execute(f"SELECT count(*) FROM {M}").fetchone()[0] == 0
