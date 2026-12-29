"""Offline contract checks for the Funders daily loop and the one-time seed (no warehouse access)."""
import json
import re
import sqlite3
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
NB = ROOT / 'notebooks/funders/CreateOrUpdateFunders.ipynb'
SEED_NB = ROOT / 'notebooks/funders/SeedFunders.ipynb'
CELLS = [''.join(c['source']) for c in json.loads(NB.read_text(encoding='utf-8'))['cells']]
SEED = [''.join(c['source']) for c in json.loads(SEED_NB.read_text(encoding='utf-8'))['cells']]
REGISTRY = ('funder', 'funder_id', 'funder_source_record', 'funder_decision', 'f_ids_ever_issued')
WRITE = re.compile(r"(?:MERGE\s+INTO|INSERT\s+INTO|INSERT\s+OVERWRITE|UPDATE|DELETE\s+FROM)\s+IDENTIFIER\(trim\(:prefix\)\s*\|\|\s*'(\w+)'\)")
LIMIT = "coalesce(try_cast(nullif(trim(:max_mints), '') AS BIGINT), 200)"


def cell(tag):
    hits = [i for i, s in enumerate(CELLS) if tag in s]
    assert len(hits) == 1, (tag, hits)
    return hits[0]


def registry_writes(s):
    return [t for t in WRITE.findall(s) if t in REGISTRY]


def test_mint_fuse_precedes_first_registry_write():
    first = min(i for i, s in enumerate(CELLS) if registry_writes(s))
    assert first == cell('-- promote_stage:') == cell('-- mint_fuse:')       # the one fuse opens the first writing cell
    s = CELLS[first]
    assert s.index('-- mint_fuse:') < s.index(LIMIT) < s.index('MERGE INTO')
    assert sum(LIMIT in c for c in CELLS) == 1, 'exactly one mint fuse'
    assert cell('-- never_issued') < first
    # Cells before the fuse write stage copies only; the stage is built before the first of them.
    stage = cell('-- fuse_stage:')
    assert stage < cell('-- Apply reviewed edits') < cell('-- upsert_sources') < cell('-- Future-only successor plan') < cell('-- decide') < first
    for i in range(stage, first):
        assert not registry_writes(CELLS[i]), i
    assert "'fuse_stage_funder')" in CELLS[cell('-- decide')]
    assert "'fuse_stage_funder_source_record')" in CELLS[cell('-- decide')]


def test_promote_rechecks_fuse_before_writing():
    s = CELLS[cell('-- promote_stage:')]
    assert s.index('-- mint_fuse:') < s.index('MERGE INTO')
    for t in ('funder_source_record', 'funder', 'funder_id'):
        assert f"USING IDENTIFIER(trim(:prefix) || 'fuse_stage_{t}')" in s
    assert "'ror_successor'" in s and "'ror_successor'" not in CELLS[cell('-- Future-only successor plan')]


def test_max_mints_zero_means_zero():
    assert LIMIT in CELLS[cell('-- promote_stage:')]
    assert not any('nullif(CAST(:max_mints' in s for s in CELLS)
    # Same expression in SQLite (try_cast -> CAST; cell 0 already rejects non-integers).
    expr = LIMIT.replace('try_cast', 'CAST').replace(':max_mints', '?').replace('BIGINT', 'INTEGER')
    db = sqlite3.connect(':memory:')
    got = {v: db.execute('SELECT ' + expr, (v,)).fetchone()[0] for v in ('0', '', ' ', None, '150', '200')}
    assert got == {'0': 0, '': 200, ' ': 200, None: 200, '150': 150, '200': 200}


def test_propagation_covers_every_unpropagated_merge():
    plan = cell('-- propagation_map')
    record = cell('-- propagation_record:')
    publish = cell('-- publish_compat')
    prop = [i for i, s in enumerate(CELLS) if s.startswith('%sql\n-- propagation_')]
    assert prop[0] == plan and prop[-1] == record and record == publish - 1
    for i in prop:
        assert "IDENTIFIER(trim(:prefix) || 'funders_propagation')" in CELLS[i], i
        assert "run_id=('fd' || trim(:run_id))" not in CELLS[i], i
        assert "LEFT ANTI JOIN IDENTIFIER(trim(:prefix) || 'funders_propagated')" in CELLS[i], i
    assert 'funders_propagation_' not in ''.join(CELLS)
    assert 'run_id' not in CELLS[plan]
    assert "WHERE f.status IN ('merged','withdrawn')" in CELLS[plan]
    assert "INSERT INTO IDENTIFIER(trim(:prefix) || 'funders_propagated')" in CELLS[record]
    # Ledger exists (baseline from the pinned pre-run registry) before any registry write.
    ledger = CELLS[cell('-- fuse_stage:')]
    assert "CREATE TABLE IF NOT EXISTS IDENTIFIER(trim(:prefix) || 'funders_propagated') AS" in ledger
    assert 'FROM registry_prev_funder' in ledger


def test_propagation_retry_rebuilds_pending_work_and_records_it_once():
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')

    def statement(tag, start):
        s = CELLS[cell(tag)]
        q = s[s.index(start):].split(';')[0]
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', q)
        return sqlglot.parse_one(q.replace("trim(:run_id)", "'42'"), read='spark').sql(dialect='duckdb')

    assert "CREATE OR REPLACE TABLE IDENTIFIER(trim(:prefix) || 'funders_propagation') AS" in CELLS[cell('-- propagation_map')]
    plan = statement('-- propagation_map', 'CREATE ')
    record = statement('-- propagation_record:', 'INSERT INTO')
    db = duckdb.connect()
    db.execute("CREATE TABLE funder AS SELECT * FROM (VALUES (1,'merged',2),(3,'withdrawn',NULL)) f(funder_id,status,merged_into_id)")
    db.execute("CREATE TABLE registry_edits AS SELECT 3 funder_id, 'withdraw' AS action")
    db.execute("CREATE TABLE funders_propagated AS SELECT *, 'old' run_id, now() propagated_at FROM funder WHERE false")
    db.execute(plan)
    db.execute(plan)  # retry before the ledger write
    assert db.execute('SELECT funder_id FROM funders_propagation ORDER BY 1').fetchall() == [(1,), (3,)]
    db.execute(record)
    db.execute(plan)  # retry after the ledger write only replays the reviewed edit
    assert db.execute('SELECT funder_id FROM funders_propagation').fetchall() == [(3,)]
    db.execute(record)
    assert db.execute('SELECT funder_id,run_id FROM funders_propagated ORDER BY 1').fetchall() == [(1, 'fd42'), (3, 'fd42')]


def test_cell0_guard_unchanged():
    assert "(trim(:prefix)='openalex.funders.' AND trim(:allow_prod)=trim(:prefix))" in CELLS[0]
    assert "assert_true(try_cast(:max_mints AS BIGINT)>=0,'invalid mint fuse')" in CELLS[0]


def test_daily_yaml_is_production_unpaused():
    job = yaml.safe_load((ROOT / 'jobs/create_or_update_funders.yaml').read_text())['resources']['jobs']['Create_Or_Update_Funders']
    assert job['max_concurrent_runs'] == 1  # the propagation table is shared between runs
    ror = yaml.safe_load((ROOT / 'jobs/ror_load.yaml').read_text())['resources']['jobs']['ROR_Load']
    assert 'schedule' not in job   # daily, started by the job ROR once the day's ROR is loaded (Casey's review, 3 Dec)
    assert ror['schedule'] == {'quartz_cron_expression': '0 35 18 * * ?', 'timezone_id': 'UTC', 'pause_status': 'UNPAUSED'}
    assert [t['run_job_task']['job_id'] for t in ror['tasks'] if 'run_job_task' in t] == ['${resources.jobs.Create_Or_Update_Funders.id}', '${resources.jobs.Institutions.id}']
    task = job['tasks'][0]['notebook_task']
    assert task['notebook_path'] == 'notebooks/funders/CreateOrUpdateFunders'
    p = task['base_parameters']
    assert set(p) == {'prefix', 'allow_prod', 'run_id', 'max_mints'}, p   # no mode, no seed parameters: the job runs only the daily loop
    assert p['prefix'] == p['allow_prod'] == 'openalex.funders.'
    assert p['max_mints'] == '280' and p['run_id'] == '{{job.run_id}}'
    assert job['tags'] == {'area': 'funding', 'stage': 'funders'}   # the funding jobs' one tag scheme: area + stage (1 Dec; no source, 4 Dec)


# --- NIH identity guard and name-lookup re-sign (funders-daily-on-resign, 10-14) ---------------------------------------
NIH_IDS = {4320332161, 4320337611, 4320337356, 4320337376, 4320337472, 4320337358, 4320337593, 4320337375, 4320337355,
           4320337362, 4320337363, 4320337364, 4320337365, 4320337357, 4320337361, 4320337354, 4320337346, 4320337359,
           4320337353, 4320337337, 4320337330, 4320337352, 4320337347, 4320337534, 4320337372, 4320337351, 4320337374,
           4320337350, 4320337338, 4320337348}   # grants-roadmap/nih-port/ship/s0b_funder_identity_post_switch.sql
SIGNATURE = ("concat(count(*), char(58), cast(sum(cast(xxhash64(funder_id,display_name,alternate_titles,ror_id,doi,crossref_id,"
             "merge_into_id) AS DECIMAL(38,0))) AS STRING))")
LOOKUP = ("IDENTIFIER(CASE WHEN trim(:prefix) = 'openalex.funders.' THEN 'openalex.funders.funder_name_lookup' "
          "ELSE trim(:prefix) || 'signed_name_lookup' END)")


def nih_list(s):
    m = re.search(r'explode\(array\(([0-9,]+)\)\) funder_id', s)
    return {int(x) for x in m.group(1).split(',')}


def test_nih_guard_runs_before_first_registry_write_and_writes_nothing():
    guard, pin, promote = cell('-- nih_identity_guard'), cell('-- name_lookup_resign_pin:'), cell('-- promote_stage:')
    assert cell('-- never_issued') < guard < pin < promote == guard + 2
    s = CELLS[guard]
    assert nih_list(s) == NIH_IDS and len(NIH_IDS) == 30
    assert not registry_writes(s) and not re.search(r'\b(MERGE|INSERT|UPDATE|DELETE)\b', s)
    for t in ('fuse_stage_funder', 'fuse_stage_funder_id', 'ror_successor_plan', 'funder_decision_tonight'):
        assert f"IDENTIFIER(trim(:prefix) || '{t}')" in s, t
    assert "action='AUTO_MERGE_ROR_SUCCESSOR'" in s and "action='ATTACH_ROR'" in s
    assert s.count('assert_true(') == 7


def test_nih_recheck_after_registry_writes_before_propagation():
    recheck = cell('-- nih_identity_recheck')
    last_write = max(i for i, s in enumerate(CELLS) if registry_writes(s))
    assert last_write < recheck == cell('-- propagation_map') - 1
    s = CELLS[recheck]
    assert 'registry_prev_funder' in s and 'nih_guard_ids' in s and not registry_writes(s)


def nih_guard_merges():
    m = re.search(r'CREATE OR REPLACE TEMP VIEW nih_guard_merges AS SELECT \* FROM VALUES ((?:\(\d+L,\d+L\),?)+) AS t\(funder_id,merged_into_id\);',
                  CELLS[cell('-- nih_identity_guard')])
    return [(int(a), int(b)) for a, b in re.findall(r'\((\d+)L,(\d+)L\)', m.group(1))] if m else []


def test_edits_never_trip_the_nih_guard():
    """oxjob #2373, 11 Dec (outside review): the guard stops the whole run when a night changes status, merge or ror_id on or into a
    pinned NIH funder. A reviewed edits.csv row that does so (set_ror, clear_ror or withdraw on a pinned id, or a merge into one
    outside nih_guard_merges) would stop every Funders run from the push on; it fails here instead of in production."""
    import csv
    edits = list(csv.DictReader((ROOT / 'notebooks/funders/edits.csv').open(newline='', encoding='utf-8')))
    allowed = set(nih_guard_merges())
    bad = [(r['action'], r['funder_id'], r['target']) for r in edits
           if (r['action'] in ('set_ror', 'clear_ror', 'withdraw') and int(r['funder_id']) in NIH_IDS)
           or (r['action'] == 'merge' and int(r['target']) in NIH_IDS and (int(r['funder_id']), int(r['target'])) not in allowed)]
    assert not bad, f"edits.csv rows the NIH guard stops on: {bad}"


def test_nih_guard_allows_exactly_the_reviewed_merges_of_pinned_ids():
    """oxjob #2373, 8 Dec: an NIH institute's old record merges into its current record through edits.csv. The guard allows exactly
    those merges (a pinned loser into its own survivor, nothing else about it changing) and every other pinned check stays."""
    import csv
    edits = list(csv.DictReader((ROOT / 'notebooks/funders/edits.csv').open(newline='', encoding='utf-8')))
    pinned = sorted((int(r['funder_id']), int(r['target'])) for r in edits if r['action'] == 'merge' and int(r['funder_id']) in NIH_IDS)
    allowed = nih_guard_merges()
    assert sorted(allowed) == pinned and len(set(a for a, _ in allowed)) == len(allowed)
    assert all(w in NIH_IDS and w != l for l, w in allowed)
    guard, recheck = CELLS[cell('-- nih_identity_guard')], CELLS[cell('-- nih_identity_recheck')]
    if allowed:
        # the allowance is used by the before/stage counts, the change check and the recheck, always as a whole merge into its survivor
        assert guard.count('LEFT JOIN nih_guard_merges m ON m.funder_id=') == 3
        assert guard.count("(f.status='merged' AND f.merged_into_id=m.merged_into_id)") == 1
        assert guard.count("(s.status='merged' AND s.merged_into_id=m.merged_into_id)") == 1
        assert "AND NOT coalesce(s.status='merged' AND s.merged_into_id=m.merged_into_id AND s.ror_id <=> f.ror_id, false))=0" in guard
        assert 'LEFT JOIN nih_guard_merges m ON m.funder_id=f.funder_id' in recheck
        assert "AND NOT coalesce(f.status='merged' AND f.merged_into_id=m.merged_into_id AND f.ror_id <=> p.ror_id, false);" in recheck
    else:
        assert 'nih_guard_merges' not in guard and 'nih_guard_merges' not in recheck


def test_pin_reads_lookup_only_through_execute_immediate():
    s = CELLS[cell('-- name_lookup_resign_pin:')]
    assert not registry_writes(s)
    before_exec = s[:s.index('EXECUTE IMMEDIATE')]
    assert 'FROM ' + LOOKUP not in before_exec          # an absent lookup is never analyzed
    assert 'lookup_signature=pre_signature' in s


def switch_lookup_sql():
    rel = json.loads((ROOT / 'notebooks/funders/PublishFunderNameRelease.ipynb').read_text(encoding='utf-8'))['cells']
    src = next(''.join(c['source']) for c in rel if "'lookup_rows') AS" in ''.join(c['source']))
    head = "CREATE TABLE IDENTIFIER(:release_prefix || 'lookup_rows') AS\n"
    return src[src.index(head) + len(head):src.index(';\nEND IF;')]


def test_resign_reuses_the_switch_lookup_build_sql():
    s = CELLS[cell('-- resign_name_lookup:')]
    body = switch_lookup_sql()
    compat = "IDENTIFIER(trim(:prefix) || 'funders_compat')"
    for a, b in {
        "IDENTIFIER(:release_prefix || 'catalogue_after')": compat,
        "IDENTIFIER(:release_prefix || 'identifiers')": f"(SELECT 'ror' id_type,ror_id id_value,funder_id,funder_id origin_funder_id FROM {compat} WHERE ror_id IS NOT NULL)",
        "IDENTIFIER(:release_prefix || 'merges')": "(SELECT CAST(NULL AS BIGINT) loser_id,CAST(NULL AS BIGINT) survivor_id WHERE false)",
        "IDENTIFIER(:release_prefix || 'aliases')": "(SELECT CAST(NULL AS STRING) rule,CAST(NULL AS STRING) name_key,CAST(NULL AS BIGINT) funder_id WHERE false)",
    }.items():
        assert a in body
        body = body.replace(a, b)
    assert "CREATE OR REPLACE TABLE IDENTIFIER(trim(:prefix) || 'name_lookup_resign_rows') AS\n" + body + ';\n' in s
    # The switch defers every twin merge; the empty merge relation must stay in step with it.
    rel = (ROOT / 'notebooks/funders/release/integrated/044_name_stage.sql').read_text()
    assert 'SELECT CAST(NULL AS BIGINT) loser_id,CAST(NULL AS BIGINT) survivor_id WHERE false' in rel


def test_resign_follows_publish_compat_and_gates_before_replacing():
    compat, resign = cell('-- publish_compat'), cell('-- resign_name_lookup:')
    assert resign == compat + 1
    s = CELLS[resign]
    assert "IF (SELECT count(*) FROM IDENTIFIER(trim(:prefix) || 'name_lookup_resign_pin') WHERE run_id = ('fd' || trim(:run_id)) AND lookup_rows > 0) = 1 THEN" in s
    replace = s.index('CREATE OR REPLACE TABLE ' + LOOKUP)
    assert s.index('resign_gates_ok') < replace < s.index('funder_names_active')
    assert 'DEEP CLONE' not in s                         # rollback = RESTORE ... VERSION AS OF, no per-run copy
    for msg in ('duplicate lookup key', 'not an unmerged catalogue funder', 'unchanged funder was altered or lost',
                'did not mint', 'more than one signature'):
        assert msg in s[:replace], msg
    assert "m.created_by='mint_ror'" in s and 'LEFT ANTI JOIN ' + LOOKUP + ' l ON l.rule=r.rule AND l.name_key=r.name_key' in s
    assert not registry_writes(s)


def test_resign_signs_exactly_as_the_readers_check():
    s = CELLS[cell('-- resign_name_lookup:')]
    assert SIGNATURE in s
    assert SIGNATURE.replace('char(58)', "':'") in s     # the signature written equals the one checked (char(58) = ':')
    for nb in ('CreateCrossrefWorkFunders', 'CreateDataCiteWorkFunders', 'CreateFunderReportedWorkFunders'):
        reader = ''.join(''.join(c['source']) for c in json.loads((ROOT / f'notebooks/awards/{nb}.ipynb').read_text())['cells'])
        assert 'WHERE catalogue_signature = (SELECT ' + SIGNATURE + ' FROM openalex.funders.funders)' in reader, nb
    assert "THEN 'openalex.funders.funders' ELSE trim(:prefix) || 'funders_compat' END" in s


# --- Daily/seed split (funders-daily-split, 10-15) --------------------------------------------------------------------------
PARAM = re.compile(r'(?<![?\w:]):([a-z_]+)\b')   # SQL named parameters (not (?:...) groups or URLs)
STATEMENT_START = re.compile(r'^(?:BEGIN|IF|END|DECLARE|SET|EXECUTE|FOR|SELECT|CREATE|INSERT|MERGE|UPDATE|DELETE|WITH|--)')


def test_daily_has_no_mode_and_no_seed():
    for i, s in enumerate(CELLS):
        assert ':mode' not in s and ':seed_source' not in s and ':seed_version' not in s, i
        assert 'registry_seed_funders' not in s and 'seed_v41' not in s.replace("'seed_v41_merged'", ''), i
        assert not re.search(r'\bCREATE TABLE IDENTIFIER\(', s), i          # the daily never creates the registry tables
    assert {p for s in CELLS for p in PARAM.findall(s)} == {'prefix', 'allow_prod', 'run_id', 'max_mints'}
    # one job, daily only: nothing in jobs/ runs the seed
    assert not [p.name for p in (ROOT / 'jobs').glob('*.yaml') if re.search(r'notebook_path:\s*\S*SeedFunders', p.read_text())]


def test_daily_dead_branches_stay_removed():
    text = '\n'.join(CELLS)
    for dead in ("'MINT_WITH_ROR'", "'MINT_ROR_DATACITE'", "'IGNORE_MINT_OFF'", "('ATTACH_ROR', 'ATTACH_ROR')", 'crossref_registry',
                 "ELSE 'fundref:' END", "LIKE 'REVIEW%'", "LIKE 'IGNORE%'", 'true AND', 'withdraw_unlinked', 'publish_names'):
        assert dead not in text, dead
    assert "SELECT 'ror' source, rid source_key, action," in CELLS[cell('-- decide')]   # why 'fundref:' keys cannot occur
    # dev harness, informational before-counts and the duplicate fuse are gone (round 2)
    assert "trim(:prefix) <> 'openalex.funders.'" not in text and "'funders_api" not in text and 'funder_name_twin_merges' not in text
    assert not [s for s in CELLS if s.startswith('%sql\n-- propagation_before_')]
    assert 'mint_fuse_recheck' not in text


def test_daily_collections_are_ordered():
    # Every collect_list/collect_set is array_sort-ed, except the switch's verbatim lookup SQL, which reads its two unsorted
    # sets only through size(targets)=1 and get(targets,0) (order-free).
    order_free = {cell('-- resign_name_lookup:')}
    for i, s in enumerate(CELLS):
        for m in re.finditer(r'(?i)collect_(?:list|set)\(', s):
            before = re.sub(r'\s+', '', s[max(0, m.start() - 60):m.start()].lower())
            if re.search(r'(array_sort|sort_array)\((flatten\(|transform\(filter\()?$', before):
                continue
            assert i in order_free, (i, s[m.start() - 60:m.start() + 60])
    for i in order_free:
        s = CELLS[i]
        assert 'get(targets,0) FROM normalized_names WHERE size(targets)=1' in s and 'get(targets,0) FROM twin_names WHERE size(targets)=1' in s


def test_seed_is_create_if_absent_and_fill_if_empty():
    assert SEED[0].count('assert_true(') == 4 and 'openalex.funders.' not in SEED[0].split('SELECT', 1)[1].split('seed_source')[0]   # dev prefixes only
    assert all(c.startswith('%sql') for c in SEED) and all(':mode' not in c for c in SEED)
    text = '\n'.join(SEED)
    assert not re.search(r'CREATE OR REPLACE TABLE|MERGE INTO|UPDATE IDENTIFIER|DELETE FROM|INSERT OVERWRITE', text)
    assert not re.search(r'CREATE TABLE IDENTIFIER', text)                  # every CREATE TABLE is IF NOT EXISTS
    inserts = 0
    for s in SEED:
        for m in re.finditer(r"INSERT INTO IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", s):
            inserts += 1
            guard = f"IF (SELECT count(*) FROM IDENTIFIER(trim(:prefix) || '{m.group(1)}')) = 0 THEN"
            assert guard in s[:m.start()], m.group(1)
    assert inserts == 4
    # the seed's first catalogue is the daily's publish_compat SELECT, byte for byte
    daily_pub = CELLS[cell('-- publish_compat')]
    seed_pub = next(s for s in SEED if '-- publish_compat' in s)
    assert daily_pub[daily_pub.index('\nSELECT '):] == seed_pub[seed_pub.index('\nSELECT '):]
    assert "CREATE TABLE IF NOT EXISTS IDENTIFIER(trim(:prefix) || 'funders_compat') AS" in seed_pub


def test_prefix_guards():
    g = "SELECT assert_true((trim(:prefix)='openalex.funders.' AND trim(:allow_prod)=trim(:prefix)) OR\n (trim(:prefix) RLIKE '^openalex_dev[.]rohan_lab[.]ff1013_[A-Za-z0-9_]*_$' AND trim(:allow_prod)=''),'unapproved registry prefix'),"
    assert g in CELLS[0]
    # the seed never runs on prod: the prod registry was created by the switch packet
    assert "SELECT assert_true(trim(:prefix) RLIKE '^openalex_dev[.]rohan_lab[.]ff1013_[A-Za-z0-9_]*_$' AND trim(:allow_prod)=''," in SEED[0]
    assert not re.search(r'\btrue AND\b|\bAND true\b', '\n'.join(SEED))


def test_seed_checks_are_the_daily_checks_without_never_deleted():
    daily_chk, seed_chk = CELLS[cell('-- checks\n')], next(s for s in SEED if s.startswith('%sql\n-- checks'))
    never = ("  assert_true((SELECT count(*) FROM (SELECT funder_id FROM registry_prev_funder EXCEPT SELECT funder_id FROM IDENTIFIER(trim(:prefix) || 'funder'))) = 0,\n"
             "    'an issued F id disappeared') c_never_deleted,\n")
    assert never in daily_chk
    assert daily_chk[daily_chk.index('\nSELECT\n'):].replace(never, '') == seed_chk[seed_chk.index('\nSELECT\n'):]
    state = next(s for s in SEED if '-- seed_state:' in s)
    assert SEED.index(state) < min(i for i, s in enumerate(SEED) if 'INSERT INTO' in s)


def test_log_decisions_is_retry_safe():
    s = CELLS[cell('-- log_decisions')]
    assert 'WHERE NOT EXISTS' in s and 'd.run_id = n.run_id AND d.source = n.source AND d.source_key = n.source_key AND d.action = n.action' in s


def test_open_items_log_once_by_content():
    # unchanged held successors and open observations are logged once, not every run (keyed on content, not run_id)
    promote, observe = CELLS[cell('-- promote_stage:')], CELLS[cell('-- observe_open_items')]
    assert "ON d.source='ror_successor' AND d.source_key=concat(p.predecessor_rid,':',p.funder_id) AND d.action=p.action;" in promote
    assert "d.source='observation' AND d.source_key=c.source_key AND d.action=c.action;" in observe
    assert "d.run_id=('fd'" not in promote and "d.run_id=('fd'" not in observe


def test_propagation_keeps_remap_and_residue_per_target():
    names = [s.split('\n')[1] for s in CELLS if s.startswith('%sql\n-- propagation_')]
    targets = [n[len('-- propagation_after_'):] for n in names if n.startswith('-- propagation_after_')]
    assert len(targets) == 9   # anr and hakai left with their legs (retired 24 Nov, no reader since)
    for t in targets:
        assert any(n in names for n in (f'-- propagation_remap_{t}', f'-- propagation_delete_{t}')), t


def test_award_id_junctions_fold_onto_the_winner_then_delete():
    names = [s.split('\n')[1] for s in CELLS if s.startswith('%sql\n-- propagation_')]
    for t in ('europepmc', 'datacite', 'kaken'):
        insert, delete, after = (names.index(f'-- propagation_{step}_awards_{t}_work_funders') for step in ('insert', 'delete', 'after'))
        assert insert + 1 == delete == after - 1, t
        s = CELLS[cell(f'-- propagation_insert_awards_{t}_work_funders')]
        assert "WHERE m.status='merged' GROUP BY t.work_id, m.merged_into_id" in s and 'WHEN NOT MATCHED THEN INSERT' in s
        assert 'funder_id=m.merged_into_id' not in s.replace(' ', ''), 'a re-key leaves two rows for one (work, funder)'


def test_crossref_junction_keeps_a_merged_funders_rows():
    # The Crossref reader mints a grant row per (funder, number) from this table: a re-stamped number is a second grant.
    names = [s.split('\n')[1] for s in CELLS if s.startswith('%sql\n-- propagation_')]
    assert '-- propagation_insert_awards_crossref_work_funders' not in names and '-- propagation_remap_awards_crossref_work_funders' not in names
    delete = CELLS[cell('-- propagation_delete_awards_crossref_work_funders')]
    assert "WHEN MATCHED AND m.status='withdrawn' THEN DELETE;" in delete and 'merged_into_id' not in delete.split('MERGE INTO')[1]
    assert "WHERE m.status='withdrawn';" in CELLS[cell('-- propagation_after_awards_crossref_work_funders')]


def test_no_per_run_backup_copies():
    # NEXT.md item 1 (10-16): rollback is Delta history (RESTORE TABLE ... VERSION AS OF), so no run writes *_before_fd<run> copies.
    assert not any('_before_fd' in s for s in CELLS)
    assert [i for i, s in enumerate(CELLS) if 'DEEP CLONE' in s] == [cell('-- fuse_stage:')]   # the stage copies, not backups


def test_seed_ranking_is_built_once():
    rank = next(s for s in SEED if '-- seed_ranking:' in s)
    assert rank.count('CREATE OR REPLACE TEMP VIEW') == 2 and 'shared_dec AS (' in rank
    fills = [s for s in SEED if 'INSERT INTO' in s]
    assert len(fills) == 4 and all('tier AS (' not in s and 'rorx AS (' not in s for s in fills)
    assert SEED.index(rank) < SEED.index(fills[0])
    assert "created_by LIKE 'mint%'" not in next(s for s in SEED if '-- create_ever_issued' in s)


def test_funders_api_roles_are_sorted():
    # funders-api-roles-sort (10-15): the content hash that drives funders_api.updated_date covers TO_JSON(roles), so the
    # roles array must not depend on COLLECT_LIST order. The daily has no copy of this build (prod API = CreateFundersAPI).
    api = ''.join(''.join(c['source']) for c in json.loads((ROOT / 'notebooks/funders/CreateFundersAPI.ipynb').read_text())['cells'])
    assert 'ARRAY_SORT(COLLECT_LIST(STRUCT(role, id, works_count))) AS roles' in api
    assert not any('-- funders_api_1' in s for s in CELLS)


def rename_sql(tag, end):
    s = CELLS[cell('-- Apply reviewed edits')]
    return s[s.index(tag):s.index(end, s.index(tag))]


def test_rename_is_set_based_and_writes_only_name_fields():
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "FOR edit AS SELECT * FROM registry_edits WHERE action NOT IN ('rename', 'drop_alias', 'add_alias', 'set_ror', 'clear_ror', 'set_country') ORDER BY row_no DO" in s   # not looped row by row
    assert "edit.action = 'rename'" not in s
    assert s.index('END FOR;') < s.index('-- edit_rename_check') < s.index('-- edit_rename:') < s.rindex('END;')
    u = rename_sql('-- edit_rename:', '-- edit_drop_alias_check')
    assert u.count('MERGE INTO') == 1 and "MERGE INTO IDENTIFIER(trim(:prefix) || 'fuse_stage_funder') f" in u   # stage copy, before the fuse
    assert 'NOT MATCHED' not in u and 'DELETE' not in u
    assert set(re.findall(r'f\.(\w+) = ', u.split('UPDATE SET', 1)[1])) == {'alt_names', 'display_name', 'updated_date', 'run_id'}
    # A rename never reaches propagation: only merge/withdraw edits make a propagation plan.
    assert "registry_edits WHERE action IN ('merge','withdraw')" in CELLS[cell('-- propagation_map')]


def test_rename_behaviour():
    """edit_rename_check and edit_rename, transpiled to DuckDB on a toy stage table. The new name is shown and the old one kept as an
    alternate (never the new name itself); other funders and fields are untouched; a second run changes nothing. The check passes a funder
    merged after its rename and stops on one merged before it, on a ROR-minted funder and on a blank name."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')

    def sql(tag, end):
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql(tag, end).split('\n') if not l.startswith('--')))
        q = sqlglot.parse_one(q.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb')
        return re.sub(r'(SET |, )f\.(\w+) =', r'\1\2 =', q)    # DuckDB takes unqualified SET targets; the right-hand sides stay qualified
    check, merge = sql('-- edit_rename_check', '-- edit_rename:'), sql('-- edit_rename:', '-- edit_drop_alias_check')

    def stage(extra=()):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, ror_id VARCHAR, display_name VARCHAR, '
                    'alt_names VARCHAR[], created_by VARCHAR, updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'active', 'r1', 'Consejo Nacional de Ciencia y Tecnología', ['CONACYT', 'SECIHTI'], "
                    "'seed_v41', TIMESTAMP '2026-01-01', 'old'), (2, 'active', 'r2', 'Other', NULL, 'seed_v41', TIMESTAMP '2026-01-01', 'old'), "
                    "(3, 'merged', NULL, 'Renamed earlier', ['x'], 'seed_v41', TIMESTAMP '2026-01-01', 'old')")
        rows = [(0, 'rename', 1, 'SECIHTI'), (1, 'rename', 3, 'Renamed earlier')] + list(extra)
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?)', rows)

    stage()
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        con.execute(merge)
        rows = {r[0]: r[1:] for r in con.execute('SELECT funder_id, status, ror_id, display_name, alt_names, run_id FROM fuse_stage_funder').fetchall()}
        status, ror, name, alts, run_id = rows[1]
        assert (status, ror, name, run_id) == ('active', 'r1', 'SECIHTI', 'fdt1')
        assert sorted(alts) == ['CONACYT', 'Consejo Nacional de Ciencia y Tecnología'], (run, alts)
        assert rows[2] == ('active', 'r2', 'Other', None, 'old') and rows[3] == ('merged', None, 'Renamed earlier', ['x'], 'old')
    for bad in ((2, 'rename', 3, 'Never shown'), (2, 'rename', 9, 'Missing'), (2, 'rename', 2, ' ')):
        stage([bad])
        assert con.execute(check).fetchone()[0] is False, bad
    stage(); con.execute("UPDATE fuse_stage_funder SET created_by = 'mint_ror' WHERE funder_id = 1")
    assert con.execute(check).fetchone()[0] is False


def test_drop_alias_is_set_based_and_writes_only_alt_names():
    """oxjob #2373 (funder-catalogue fix 1): a reviewed alias drop is one check and one MERGE after the renames, on the stage copy,
    writing only alt_names and the audit fields. It never reaches propagation (only merge/withdraw edits do)."""
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "edit.action = 'drop_alias'" not in s
    assert s.index('-- edit_rename:') < s.index('-- edit_drop_alias_check') < s.index('-- edit_drop_alias:') < s.rindex('END;')
    u = rename_sql('-- edit_drop_alias:', '-- edit_add_alias_check')
    assert u.count('MERGE INTO') == 1 and "MERGE INTO IDENTIFIER(trim(:prefix) || 'fuse_stage_funder') f" in u
    assert 'NOT MATCHED' not in u and 'DELETE' not in u
    assert set(re.findall(r'f\.(\w+) = ', u.split('UPDATE SET', 1)[1])) == {'alt_names', 'updated_date', 'run_id'}
    assert "created_by IS DISTINCT FROM 'mint_ror'" in rename_sql('-- edit_drop_alias_check', '-- edit_drop_alias:')
    assert "registry_edits WHERE action IN ('merge','withdraw')" in CELLS[cell('-- propagation_map')]


def test_drop_alias_behaviour():
    """edit_drop_alias_check and edit_drop_alias, transpiled to DuckDB on a toy stage table. The reviewed alias leaves the record and
    every other alias, name, ROR and funder stays; a second run writes nothing. The check stops on a ROR-minted funder (its ROR sync
    would put the name back), on the name the funder shows, on a funder not in the registry and on a blank alias."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')

    def sql(tag, end):
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql(tag, end).split('\n') if not l.startswith('--')))
        q = sqlglot.parse_one(q.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb')
        return re.sub(r'(SET |, )f\.(\w+) =', r'\1\2 =', q)
    check, merge = sql('-- edit_drop_alias_check', '-- edit_drop_alias:'), sql('-- edit_drop_alias:', '-- edit_add_alias_check')

    def stage(extra=()):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, ror_id VARCHAR, display_name VARCHAR, '
                    'alt_names VARCHAR[], created_by VARCHAR, updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'active', NULL, 'Iowa Department of Health and Human Services', "
                    "['Department of Health and Human Services', 'IDHHS', 'Iowa HHS'], 'seed_v41', TIMESTAMP '2026-01-01', 'old'), "
                    "(2, 'active', 'r2', 'U.S. Department of Health and Human Services', ['HHS', 'Department of Health and Human Services'], "
                    "'seed_v41', TIMESTAMP '2026-01-01', 'old'), (3, 'merged', NULL, 'Old twin', [' Generic Phrase '], 'seed_v41', TIMESTAMP '2026-01-01', 'old')")
        rows = [(0, 'drop_alias', 1, 'Department of Health and Human Services'), (1, 'drop_alias', 3, 'Generic Phrase')] + list(extra)
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?)', rows)

    stage()
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        con.execute(merge)
        rows = {r[0]: r[1:] for r in con.execute('SELECT funder_id, status, ror_id, display_name, alt_names, run_id FROM fuse_stage_funder').fetchall()}
        assert rows[1] == ('active', None, 'Iowa Department of Health and Human Services', ['IDHHS', 'Iowa HHS'], 'fdt1'), (run, rows[1])
        assert rows[2] == ('active', 'r2', 'U.S. Department of Health and Human Services', ['HHS', 'Department of Health and Human Services'], 'old')
        assert rows[3] == ('merged', None, 'Old twin', [], 'fdt1')     # a merged record's names go to its survivor in the matcher
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 2
    con.execute("UPDATE fuse_stage_funder SET run_id = 'old'"); con.execute(merge)
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0   # nothing left to drop
    for bad in ((2, 'drop_alias', 2, 'U.S. Department of Health and Human Services'), (2, 'drop_alias', 9, 'Missing'), (2, 'drop_alias', 2, ' ')):
        stage([bad])
        assert con.execute(check).fetchone()[0] is False, bad
    stage(); con.execute("UPDATE fuse_stage_funder SET created_by = 'mint_ror' WHERE funder_id = 1")
    assert con.execute(check).fetchone()[0] is False


def test_add_alias_is_set_based_and_writes_only_alt_names():
    """oxjob #2373 (funder-catalogue): a reviewed own name the record lacks (NIADDK for NIDDK; a Horizon Europe programme code) is one
    check and one MERGE after the drops, on the stage copy, writing only alt_names and the audit fields."""
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "edit.action = 'add_alias'" not in s
    assert s.index('-- edit_drop_alias:') < s.index('-- edit_add_alias_check') < s.index('-- edit_add_alias:') < s.rindex('END;')
    u = rename_sql('-- edit_add_alias:', 'END;')
    assert u.count('MERGE INTO') == 1 and 'NOT MATCHED' not in u and 'DELETE' not in u
    assert set(re.findall(r'f\.(\w+) = ', u.split('UPDATE SET', 1)[1])) == {'alt_names', 'updated_date', 'run_id'}


def test_add_alias_behaviour():
    """edit_add_alias_check and edit_add_alias on DuckDB: the name is added once (a second run writes nothing, an alias already there
    is not doubled); the check stops on a ROR-minted or inactive funder, a blank name, and a name another active funder shows."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')

    def sql(tag, end):
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql(tag, end).split('\n') if not l.startswith('--')))
        q = sqlglot.parse_one(q.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb')
        return re.sub(r'(SET |, )f\.(\w+) =', r'\1\2 =', q)
    check, merge = sql('-- edit_add_alias_check', '-- edit_add_alias:'), sql('-- edit_add_alias:', 'END;')

    def stage(extra=()):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, ror_id VARCHAR, display_name VARCHAR, '
                    'alt_names VARCHAR[], created_by VARCHAR, updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'active', 'r1', 'National Institute of Diabetes and Digestive and Kidney Diseases', "
                    "['NIDDK'], 'seed_v41', TIMESTAMP '2026-01-01', 'old'), (2, 'active', 'r2', 'Other', NULL, 'seed_v41', TIMESTAMP '2026-01-01', 'old'), "
                    "(3, 'merged', NULL, 'Merged one', NULL, 'seed_v41', TIMESTAMP '2026-01-01', 'old')")
        rows = [(0, 'add_alias', 1, 'National Institute of Arthritis, Diabetes, and Digestive and Kidney Diseases'), (1, 'add_alias', 1, 'NIADDK'),
                (2, 'add_alias', 1, 'NIDDK'), (3, 'add_alias', 2, 'HORIZON.1.2')] + list(extra)
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?)', rows)

    stage()
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        con.execute(merge)
        rows = {r[0]: r[1:] for r in con.execute('SELECT funder_id, display_name, alt_names, run_id FROM fuse_stage_funder').fetchall()}
        assert rows[1][0] == 'National Institute of Diabetes and Digestive and Kidney Diseases'
        assert sorted(rows[1][1]) == ['NIADDK', 'NIDDK', 'National Institute of Arthritis, Diabetes, and Digestive and Kidney Diseases'], (run, rows[1])
        assert rows[2][1] == ['HORIZON.1.2'] and rows[3] == ('Merged one', None, 'old')
    con.execute("UPDATE fuse_stage_funder SET run_id = 'old'"); con.execute(merge)
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0   # nothing left to add
    for bad in ((4, 'add_alias', 3, 'X'), (4, 'add_alias', 9, 'X'), (4, 'add_alias', 2, ' '), (4, 'add_alias', 2, 'national institute of diabetes and digestive and kidney diseases')):
        stage([bad])
        assert con.execute(check).fetchone()[0] is False, bad
    stage(); con.execute("UPDATE fuse_stage_funder SET created_by = 'mint_ror' WHERE funder_id = 1")
    assert con.execute(check).fetchone()[0] is False
    # a funder merged after its row: the check passes once it carries the name (nothing left to add), and stops while it does not
    stage(); con.execute(merge); con.execute("UPDATE fuse_stage_funder SET status = 'merged' WHERE funder_id = 2")
    assert con.execute(check).fetchone()[0] is True
    stage(); con.execute("UPDATE fuse_stage_funder SET status = 'merged' WHERE funder_id = 2")
    assert con.execute(check).fetchone()[0] is False


def test_step7_decide_attaches_by_name_and_country_never_by_crossref_id():
    """oxjob #2373 purge step 7 (funder-catalogue): decide reads no Crossref funder ID and keeps its order of outcomes: one funder
    with the name in the country attaches; two funders, a funder already on a ROR, or a funder whose names sit on several free
    records hold; then a non-funder record is ignored; a withdrawn funder's name, an alternate-name match or a near name holds a
    would-be mint; only then a mint."""
    s = CELLS[cell('-- decide')]
    assert not re.search(r'(?i)fundref_ids|fid_fr|allfr|fr_rors|fundref_tombstone|\br_t\b', s)
    order = ["'NO_ATTACH_NAME_MULTI_FUNDER'", "'NO_ATTACH_FUNDER_HAS_OTHER_ROR'", "'NO_ATTACH_FUNDER_MULTI_ROR'", "'ATTACH_ROR'", "'IGNORE'",
             "'NO_ATTACH_NAME_OF_WITHDRAWN'", "'NO_ATTACH_ALIAS_ONLY_MATCH'", "'NO_ATTACH_NEAR_NAME'", "'NO_ATTACH_MINT_INCOMPLETE'",
             "'NO_ATTACH_ID_COLLISION'", "'MINT_ROR'"]
    case = s[s.index('    CASE\n'):s.index(' END action')]
    assert [case.index(a) for a in order] == sorted(case.index(a) for a in order)
    # the attach side: the funder's own names only (alternate names only ever hold), ROR's names without acronyms
    own = s[s.index('own AS ('):s.index('fk AS (')]
    assert 'alt_names' not in own
    assert s.count("NOT array_contains(coalesce(") >= 2 and "'acronym')" in s
    # the last line: only records whose fingerprint changed are decided
    assert s.rstrip().endswith("AND src.fingerprint IS DISTINCT FROM src.decided_fingerprint));")


def test_no_python_udf_inside_a_lambda():
    """Databricks refuses a Python UDF inside a higher-order function's lambda (UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_EXTERNAL_UDF,
    found by the step 7 dev run, 30 Nov): every funder_name_key call sits outside any `->` lambda body."""
    for i, s in enumerate(CELLS):
        for m in re.finditer(r'openalex\.funders\.funder_name_key\(', s):
            line = s[s.rfind('\n', 0, m.start()) + 1:m.start()]
            assert '->' not in line, (i, line.strip()[:120])


def test_step7_feed_takes_no_crossref_funder_id():
    """upsert_sources keeps no Crossref ID: no bridge, no Crossref-cited or crosswalk intake, DataCite-cited by ROR id only; the
    fingerprint is built as before so an unchanged ROR record is not decided again."""
    s = CELLS[cell('-- upsert_sources')]
    assert 'fundref_predecessor_bridge' not in s and "'crossref_cited'," not in s.split('WHEN NOT MATCHED BY SOURCE')[0]
    assert "sha2(concat(j, '[]'), 256) fingerprint" in s and "CAST(NULL AS ARRAY<STRING>) fundref_ids" in s
    assert not [c for c in CELLS if c.startswith(('%sql\n-- fundref_multi_keeper', '%sql\n-- remove_nonseed_fundref_keys', '%sql\n-- no_nonseed_fundref_keys'))]


def test_publish_compat_serves_the_registry_ror():
    """oxjob #2373 (funder-catalogue, kit C): a seed funder's served ror_id is the registry's. The seed's exact bytes are kept when
    both name the same ROR record, so a funder nothing changed is byte-identical; a reviewed set_ror / clear_ror or step 7's attach
    reaches the served catalogue (before, publish_compat served the 16 Oct seed's ROR and hid every registry change)."""
    s = CELLS[cell('-- publish_compat')]
    assert ("CASE WHEN v41.j IS NOT NULL AND lower(regexp_extract(get_json_object(v41.j, '$.ror_id'), '([0-9a-z]{9})/*$', 1)) <=> "
            "lower(regexp_extract(f.ror_id, '([0-9a-z]{9})/*$', 1)) THEN get_json_object(v41.j, '$.ror_id') ELSE f.ror_id END ror_id") in s
    assert "CASE WHEN v41.j IS NOT NULL THEN get_json_object(v41.j, '$.ror_id') ELSE f.ror_id END ror_id" not in s


def test_set_ror_is_set_based():
    """oxjob #2373 (funder-catalogue, kit C): set_ror rows are one check and four statements after the loop, not five statements a
    row inside it (228 rows took ~25 minutes a night in the kit C rehearsal)."""
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "edit.action = 'set_ror'" not in s
    assert s.index('END FOR;') < s.index('-- edit_set_ror_check') < s.index('-- edit_clear_ror:') < s.index('-- edit_set_ror:') < s.index('-- edit_set_ror_demote') \
        < s.index('-- edit_set_ror_old') < s.index('-- edit_set_ror_id') < s.index('-- edit_set_country_check') < s.index('-- edit_rename_check')
    assert rename_sql('-- edit_set_ror:', '-- edit_set_country_check').count('MERGE INTO') == 4


def test_set_ror_behaviour():
    """The set-based set_ror, transpiled to DuckDB on toy stage tables: the funder takes the reviewed ROR as primary, another funder
    that carried it as primary keeps it as secondary, the funder's old ROR id becomes cleared history, the ROR id row moves to the
    funder (or is added); a second run writes nothing. The check stops on an inactive funder, a funder or ROR named twice, and a
    funder that a clear_ror row also names."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')

    def sql(tag, end):
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql(tag, end).split('\n') if not l.startswith('--')))
        out = []
        for st in [x for x in q.split(';') if x.strip()]:
            t = sqlglot.parse_one(st.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb')
            out.append(re.sub(r'(SET |, )[fi]\.(\w+) =', r'\1\2 =', t))
        return out
    check = sql('-- edit_set_ror_check', '-- edit_clear_ror:')[0]
    writes = sql('-- edit_clear_ror:', '-- edit_set_country_check')

    def stage(extra=()):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, ror_id VARCHAR, ror_primary BOOLEAN, '
                    'updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'active', 'https://ror.org/oldrid111', true, TIMESTAMP '2026-01-01', 'old'), "
                    "(2, 'active', 'https://ror.org/newrid111', true, TIMESTAMP '2026-01-01', 'old'), (3, 'active', NULL, NULL, TIMESTAMP '2026-01-01', 'old'), "
                    "(4, 'merged', NULL, NULL, TIMESTAMP '2026-01-01', 'old')")
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder_id (id_type VARCHAR, id_value VARCHAR, funder_id BIGINT, origin_funder_id BIGINT, '
                    'is_primary BOOLEAN, source VARCHAR, added_at TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder_id VALUES ('ror', 'oldrid111', 1, 1, true, 'seed', TIMESTAMP '2026-01-01', 'old'), "
                    "('ror', 'newrid111', 2, 2, true, 'seed', TIMESTAMP '2026-01-01', 'old'), ('name', 'x', 1, 1, false, 'seed', TIMESTAMP '2026-01-01', 'old')")
        rows = [(0, 'set_ror', 1, None, 'newrid111'), (1, 'set_ror', 3, None, 'freerid33')] + list(extra)
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR, ror_rid VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?, ?)', rows)

    stage()
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        for w in writes:
            con.execute(w)
        f = {r[0]: r[1:] for r in con.execute('SELECT funder_id, ror_id, ror_primary FROM fuse_stage_funder').fetchall()}
        assert f[1] == ('https://ror.org/newrid111', True) and f[2] == ('https://ror.org/newrid111', False), (run, f)
        assert f[3] == ('https://ror.org/freerid33', True) and f[4] == (None, None)
        ids = sorted(con.execute('SELECT id_type, id_value, funder_id FROM fuse_stage_funder_id').fetchall())
        assert ids == [('name', 'x', 1), ('ror', 'freerid33', 3), ('ror', 'newrid111', 1), ('ror_cleared', 'oldrid111:1', 1)], (run, ids)
        if run == 1:
            con.execute("UPDATE fuse_stage_funder SET run_id = 'old'"); con.execute("UPDATE fuse_stage_funder_id SET run_id = 'old'")
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0     # second run: nothing
    assert con.execute("SELECT count(*) FROM fuse_stage_funder_id WHERE run_id = 'fdt1'").fetchone()[0] == 0
    for bad in ([(2, 'set_ror', 4, None, 'otherrid1')], [(2, 'set_ror', 1, None, 'otherrid1')], [(2, 'set_ror', 2, None, 'freerid33')],
                [(2, 'clear_ror', 3, None, None)], [(2, 'merge', 1, '3', None)], [(2, 'withdraw', 3, None, None)]):
        stage(bad)
        assert con.execute(check).fetchone()[0] is False, bad


def test_set_country_behaviour():
    """oxjob #2279 (quick-wins, kit C): set_country rows are one check and one MERGE after the ROR edits, transpiled to DuckDB on a
    toy stage table. The funder shows the reviewed code and nothing else on it changes; a funder merged after its row that already
    shows the code passes; a second run writes nothing. The check stops on a missing or inactive funder, a ROR-minted funder, a
    funder named twice, a code that is not two capital letters, and a funder a merge or withdraw row names."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "edit.action = 'set_country'" not in s
    assert s.index('-- edit_set_ror_id') < s.index('-- edit_set_country_check') < s.index('-- edit_set_country:') < s.index('-- edit_rename_check')
    assert rename_sql('-- edit_set_country:', '-- edit_rename_check').count('MERGE INTO') == 1
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')

    def sql(tag, end):
        q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql(tag, end).split('\n') if not l.startswith('--')))
        return [re.sub(r'(SET |, )[fi]\.(\w+) =', r'\1\2 =', sqlglot.parse_one(x.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb'))
                for x in q.split(';') if x.strip()]
    check, = sql('-- edit_set_country_check', '-- edit_set_country:')
    writes = sql('-- edit_set_country:', '-- edit_rename_check')

    def stage(rows):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, created_by VARCHAR, country_code VARCHAR, '
                    'display_name VARCHAR, updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'active', 'seed_v41', 'GB', 'SPIE', TIMESTAMP '2026-01-01', 'old'), "
                    "(2, 'active', 'seed_v41', 'MY', 'Faculty of Public Health', TIMESTAMP '2026-01-01', 'old'), "
                    "(3, 'merged', 'seed_v41', 'CA', 'Orthopaedics', TIMESTAMP '2026-01-01', 'old'), "
                    "(4, 'merged', 'seed_v41', 'CH', 'Council', TIMESTAMP '2026-01-01', 'old'), "
                    "(5, 'active', 'mint_ror', 'FR', 'Minted', TIMESTAMP '2026-01-01', 'old'), "
                    "(6, 'active', 'seed_v41', 'CH', 'FBRC', TIMESTAMP '2026-01-01', 'old')")
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR, ror_rid VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?, ?)', rows)

    good = [(0, 'set_country', 1, 'US', None), (1, 'set_country', 2, 'TH', None), (2, 'set_country', 3, 'CA', None)]
    stage(good)
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        for w in writes:
            con.execute(w)
        assert con.execute('SELECT funder_id, status, country_code, display_name FROM fuse_stage_funder ORDER BY 1').fetchall() == [
            (1, 'active', 'US', 'SPIE'), (2, 'active', 'TH', 'Faculty of Public Health'), (3, 'merged', 'CA', 'Orthopaedics'),
            (4, 'merged', 'CH', 'Council'), (5, 'active', 'FR', 'Minted'), (6, 'active', 'CH', 'FBRC')], run
        if run == 1:
            assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 2   # 1 and 2 only
            con.execute("UPDATE fuse_stage_funder SET run_id = 'old'")
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0          # second run: nothing
    stage(good + [(3, 'set_country', 6, 'NZ', None)])
    assert con.execute(check).fetchone()[0] is True                                       # funder 6 itself is fine; only its bad codes stop
    for bad in ([(3, 'set_country', 4, 'NZ', None)], [(3, 'set_country', 9, 'NZ', None)], [(3, 'set_country', 5, 'DE', None)],
                [(3, 'set_country', 1, 'GB', None)], [(3, 'set_country', 6, 'nz', None)], [(3, 'set_country', 6, 'NZL', None)],
                [(3, 'set_country', 6, None, None)], [(3, 'merge', 1, '2', None)], [(3, 'withdraw', 2, None, None)]):
        stage(good + bad)
        assert con.execute(check).fetchone()[0] is False, bad


def test_clear_ror_is_set_based_behaviour():
    """oxjob #2373 (funder-catalogue, kit C): clear_ror rows are two MERGEs after the check, before set_ror (the loop's row order had
    them first too): the funder keeps no ROR, its ROR ids become cleared history; a second run writes nothing."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    s = CELLS[cell('-- Apply reviewed edits')]
    assert "edit.action = 'clear_ror'" not in s
    con = duckdb.connect()
    q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in rename_sql('-- edit_clear_ror:', '-- edit_set_ror:').split('\n') if not l.startswith('--')))
    writes = [re.sub(r'(SET |, )[fi]\.(\w+) =', r'\1\2 =', sqlglot.parse_one(x.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb'))
              for x in q.split(';') if x.strip()]
    con.execute('CREATE TABLE fuse_stage_funder (funder_id BIGINT, ror_id VARCHAR, ror_primary BOOLEAN, updated_date TIMESTAMP, run_id VARCHAR)')
    con.execute("INSERT INTO fuse_stage_funder VALUES (1, 'https://ror.org/aaaaaaaa1', true, TIMESTAMP '2026-01-01', 'old'), (2, 'https://ror.org/bbbbbbbb2', true, TIMESTAMP '2026-01-01', 'old')")
    con.execute('CREATE TABLE fuse_stage_funder_id (id_type VARCHAR, id_value VARCHAR, funder_id BIGINT, run_id VARCHAR)')
    con.execute("INSERT INTO fuse_stage_funder_id VALUES ('ror', 'aaaaaaaa1', 1, 'old'), ('ror', 'bbbbbbbb2', 2, 'old'), ('name', 'x', 1, 'old')")
    con.execute('CREATE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR, ror_rid VARCHAR)')
    con.execute("INSERT INTO registry_edits VALUES (0, 'clear_ror', 1, NULL, NULL)")
    for run in (1, 2):
        for w in writes:
            con.execute(w)
        assert con.execute('SELECT funder_id, ror_id, ror_primary FROM fuse_stage_funder ORDER BY 1').fetchall() == [(1, None, None), (2, 'https://ror.org/bbbbbbbb2', True)]
        assert sorted(con.execute('SELECT id_type, id_value, funder_id FROM fuse_stage_funder_id').fetchall()) == [('name', 'x', 1), ('ror', 'bbbbbbbb2', 2), ('ror_cleared', 'aaaaaaaa1:1', 1)]
        if run == 1:
            con.execute("UPDATE fuse_stage_funder SET run_id = 'old'"); con.execute("UPDATE fuse_stage_funder_id SET run_id = 'old'")
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM fuse_stage_funder_id WHERE run_id = 'fdt1'").fetchone()[0] == 0


def test_step7_company_country_record_is_held_not_minted():
    """oxjob #2373 (funder-catalogue, kit C): a company's country record in ROR ("Mars (United States)", "Sandoz Group AG
    (Switzerland)") whose company is one of our funders in any country is held, never minted (on 1 Dec's registry the hold took
    the would-be mints from 23 to 16: AT&T, Medtronic Ireland, Aso Group, Sandoz, Mettler-Toledo, AES Brazil, Mars). The bracket
    must hold a lowercase letter: a country, not an acronym ("Anusandhan National Research Foundation (ANRF)" still mints)."""
    s = CELLS[cell('-- decide')]
    assert 'r_brand AS (' in s and "LATERAL VIEW explode(ws) t AS w WHERE sub" in s
    assert "e.value RLIKE '\\\\([^()]*[a-z][^()]*\\\\)\\\\s*$' sub" in s
    assert "FROM (SELECT * FROM r_near UNION ALL SELECT * FROM r_brand) GROUP BY rid) rnn ON rnn.rid = r1.rid" in s


def test_reask_new_names_after_the_catalogue_is_published():
    """oxjob #2373 (funder-catalogue, kit C; cos-1130 1 Dec): the names of every funder the registry changed tonight (mint, attach,
    reviewed edit) lose their stored no-answer in the matcher's answers table, so Funder Names (19:30 UTC) asks them again that night;
    counted first, a fuse stops the run above 5,000 pairs. On a dev prefix it touches only the prefix's copy of the answers table."""
    k, d = cell('-- funder_reask_names'), cell('-- reask_new_names')
    resign = max(i for i, c in enumerate(CELLS) if '-- resign_name_lookup' in c.split('\n', 2)[1] or c.split('\n', 1)[0].endswith('-- resign_name_lookup:'))
    assert resign < k < d < cell('-- Nightly counts.')
    s = CELLS[d]
    assert "IDENTIFIER(trim(:prefix) || 'funder_name_answers')" in s and 'openalex.funders.funder_name_answers' not in s
    assert '<= 2000' in s and 'rn = 1' in s and "<> 'held_reviewed'" in s and "NOT context_key LIKE 's:%'" in s
    assert s.index('assert_true(') < s.index('DELETE FROM')
    assert "run_id = ('fd' || trim(:run_id)) AND status = 'active'" in CELLS[k]


def test_reask_new_names_behaviour():
    """The pair selection and DELETE, transpiled to DuckDB: a key whose newest row names no funder is asked again (all its rows go);
    an older held row under a newer served answer is kept (matcher-max's case: verified answers stacked over held rows); a reviewed
    hold and a paper-text sentence key are left out; a key that is not one of tonight's names is untouched."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    s = CELLS[cell('-- reask_new_names')]
    body = '\n'.join(l for l in s.split('\n') if not l.startswith('--') and l.strip() not in ('BEGIN', 'END;', '%sql'))
    body = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'dev_\1', body)   # a dev prefix, as a rehearsal names the tables
    stmts = [sqlglot.parse_one(x, read='spark').sql(dialect='duckdb') for x in body.split(';') if x.strip()]
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')
    con.execute('CREATE TABLE dev_funder_reask_names (run_id VARCHAR, name_key VARCHAR)')
    con.execute("INSERT INTO dev_funder_reask_names VALUES ('fdt', 'served over held'), ('fdt', 'newest empty'), ('fdt', 'reviewed'), ('fdt', 'sentence')")
    con.execute('CREATE TABLE dev_funder_name_answers (name_key VARCHAR, context_key VARCHAR, funder_ids BIGINT[], llm_ids BIGINT[], decider VARCHAR, run_at TIMESTAMP)')
    con.execute("""INSERT INTO dev_funder_name_answers VALUES
      ('served over held', '*', [], [5], 'llm', TIMESTAMP '2026-11-30'), ('served over held', '*', [5], [5], 'llm+opus-verified-1201', TIMESTAMP '2026-12-01'),
      ('newest empty', '*', [7], [7], 'llm', TIMESTAMP '2026-11-30'), ('newest empty', '*', [], [], 'none', TIMESTAMP '2026-12-01'),
      ('reviewed', '*', [], [], 'held_reviewed', TIMESTAMP '2026-12-01'), ('sentence', 's:abc', [], [], 'none', TIMESTAMP '2026-12-01'),
      ('not tonight', '*', [], [], 'none', TIMESTAMP '2026-12-01')""")
    for st in stmts:
        con.execute(st)
    left = sorted(con.execute('SELECT name_key, context_key, decider FROM dev_funder_name_answers').fetchall())
    assert left == [('not tonight', '*', 'none'), ('reviewed', '*', 'held_reviewed'), ('sentence', 's:abc', 'none'),
                    ('served over held', '*', 'llm'), ('served over held', '*', 'llm+opus-verified-1201')], left


def test_stored_name_answers_follow_a_merge():
    """oxjob #667: an answer naming a merged funder takes its survivor (also one merged on an earlier night), in place and once; every
    other answer is untouched. One that rests on a name a drop_alias row takes off the merged record goes, so the matcher asks it again.
    Runs after the catalogue is published and before the names are asked again."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    i = cell('-- merged_name_answers'); assert cell('-- publish_compat') < i < cell('-- funder_reask_names')
    body = '\n'.join(l for l in CELLS[i].split('\n') if not l.startswith('--') and l.strip() not in ('BEGIN', 'END;', '%sql'))
    body = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'dev_\1', body)
    drop, merge, check = [x for x in body.split(';') if x.strip()]
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')
    con.execute('CREATE MACRO try_element_at(m, k) AS element_at(m, k)[1]' if con.execute("SELECT typeof(element_at(MAP {1: 2}, 1))").fetchone()[0].endswith('[]')
                else 'CREATE MACRO try_element_at(m, k) AS element_at(m, k)')
    con.execute('CREATE TABLE dev_funder (funder_id BIGINT, status VARCHAR, merged_into_id BIGINT)')
    con.execute("INSERT INTO dev_funder VALUES (1, 'merged', 2), (3, 'merged', 2), (2, 'active', NULL), (5, 'active', NULL)")
    con.execute('CREATE TABLE dev_funder_name_answers (name_key VARCHAR, name VARCHAR, funder_ids BIGINT[])')
    con.execute("INSERT INTO dev_funder_name_answers VALUES ('a', 'A', [1]), ('b', 'B', [5, 3]), ('c', 'C', [1, 2]), ('d', 'D', [5]), ('e', 'E', []), ('f', 'F', NULL), "
                "('g', ' xyz', [1]), ('h', 'XYZ', [5])")
    # 'XYZ' leaves the merged record 1 (its answer goes), and is another funder's name too (that answer stays); 5 is not merged (its answer stays)
    con.execute("CREATE TABLE registry_edits AS SELECT * FROM (VALUES ('drop_alias', 1, 'XYZ'), ('drop_alias', 5, 'D'), ('merge', 1, '2')) t(action, funder_id, target)")
    sql = lambda x: sqlglot.parse_one(x, read='spark').sql(dialect='duckdb')
    assert con.execute(sql(check)).fetchall() == [(False,)]
    con.execute(sql(drop)); con.execute(sql(merge))
    assert con.execute(sql(check)).fetchall() == [(True,)]
    # sorted: Spark's array_distinct keeps the stored order, DuckDB's does not
    assert con.execute('SELECT name_key, list_sort(funder_ids) FROM dev_funder_name_answers ORDER BY 1').fetchall() == [
        ('a', [2]), ('b', [2, 5]), ('c', [2]), ('d', [5]), ('e', []), ('f', None), ('h', [5])]


def test_reviewed_ror_mints_cell():
    """oxjob #667: reviewed_ror_mints is a temp view of ROR records a person approved as funders of their own (ZD 27161: Global Water
    Futures Observatories, ROR 028n22487, typed 'education', whose name holds every word of our Global Water Futures). It is built and
    checked after the edits mirror and before upsert_sources, writes nothing, and each row is a well-formed ROR id with its review."""
    i = cell('-- reviewed_ror_mints (oxjob #667)')
    assert cell('-- registry_edits:') < i < cell('-- upsert_sources') < cell('-- decide')
    s = CELLS[i]
    assert not registry_writes(s) and not WRITE.search(s)
    assert 'CREATE OR REPLACE TEMP VIEW reviewed_ror_mints AS SELECT * FROM VALUES' in s and 'AS t(rid, reviewed);' in s
    assert s.index('AS t(rid, reviewed);') < s.index('-- reviewed_ror_mints_check') < s.index('assert_true(')
    rows = re.findall(r"^  \('([^']*)', '([^']*)'\)$", s, re.M)
    assert rows and len({r for r, _ in rows}) == len(rows), rows
    assert all(re.fullmatch(r'0[0-9a-z]{8}', r) and len(why) > 20 for r, why in rows), rows
    assert ('028n22487' in dict(rows)) and ';' not in ''.join(why for _, why in rows)
    assert "r.rid IN (SELECT rid FROM reviewed_ror_mints)" in CELLS[cell('-- upsert_sources')]


def test_reviewed_mint_lifts_only_the_type_and_near_name_holds():
    """oxjob #667: decide's CASE, transpiled to DuckDB on toy rows. A reviewed record that ROR does not type 'funder' mints, and so does
    one with a near name; unreviewed, the same records are ignored or held as before. A reviewed record is still held by every other
    rule (exact-name candidates, a withdrawn funder's name, an alternate name, no name or country, an id collision)."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    s = CELLS[cell('-- decide')]
    assert "  LEFT JOIN reviewed_ror_mints rm ON rm.rid = r1.rid\n)" in s and 'rm.rid IS NOT NULL reviewed_mint' in s
    assert "'reviewed_mint', reviewed_mint)) evidence" in s
    case = s[s.index('    CASE\n'):s.index(' END action') + len(' END')]
    assert case.count('rm.rid') == 2                                    # the type hold and the near-name hold, nothing else
    assert "WHEN NOT r1.is_funder AND rm.rid IS NULL THEN 'IGNORE'" in case
    assert "WHEN size(coalesce(rnn.ids, array())) > 0 AND rm.rid IS NULL THEN 'NO_ATTACH_NEAR_NAME'" in case
    case = re.sub(r'--[^\n]*', '', case)
    q = sqlglot.parse_one('SELECT ' + case + ' AS action FROM r1 LEFT JOIN g ON g.k = r1.k LEFT JOIN fn ON fn.k = r1.k '
                          'LEFT JOIN rw ON rw.k = r1.k LEFT JOIN ra ON ra.k = r1.k LEFT JOIN rnn ON rnn.k = r1.k '
                          'LEFT JOIN e ON e.k = r1.k LEFT JOIN rm ON rm.k = r1.k', read='spark').sql(dialect='duckdb')
    con = duckdb.connect()

    def action(is_funder=False, reviewed=False, cands=None, free=None, n_rors=None, withdrawn=None, alias=None, near=None,
               name='Global Water Futures Observatories', country='CA', collision=False):
        con.execute('CREATE OR REPLACE TABLE r1 AS SELECT 1 k, ?::BOOLEAN is_funder, ?::VARCHAR name, ?::VARCHAR country', [is_funder, name, country])
        con.execute('CREATE OR REPLACE TABLE g AS SELECT 1 k, ?::BIGINT[] cands, ?::BIGINT[] cands_free', [cands, free])
        con.execute('CREATE OR REPLACE TABLE fn AS SELECT 1 k, ?::BIGINT n_rors', [n_rors])
        for t, v in (('rw', withdrawn), ('ra', alias), ('rnn', near)):
            con.execute(f'CREATE OR REPLACE TABLE {t} AS SELECT 1 k, ?::BIGINT[] ids', [v])
        con.execute('CREATE OR REPLACE TABLE e AS SELECT 1 k, ?::BIGINT funder_id', [7 if collision else None])
        con.execute('CREATE OR REPLACE TABLE rm AS SELECT 1 k, ?::VARCHAR rid', ['028n22487' if reviewed else None])
        return con.execute(q).fetchone()[0]

    gwf = [4320336032]
    assert action() == 'IGNORE' and action(reviewed=True) == 'MINT_ROR'                      # typed 'education' by ROR
    assert action(near=gwf) == 'IGNORE' and action(near=gwf, reviewed=True) == 'MINT_ROR'    # ZD 27161's record
    assert action(is_funder=True, near=gwf) == 'NO_ATTACH_NEAR_NAME' and action(is_funder=True, near=gwf, reviewed=True) == 'MINT_ROR'
    assert action(is_funder=True) == 'MINT_ROR'                                              # unchanged: a funder-typed record mints
    for held, want in ((dict(cands=[1, 2], free=[1, 2]), 'NO_ATTACH_NAME_MULTI_FUNDER'), (dict(cands=[1], free=[]), 'NO_ATTACH_FUNDER_HAS_OTHER_ROR'),
                       (dict(cands=[1], free=[1], n_rors=2), 'NO_ATTACH_FUNDER_MULTI_ROR'), (dict(cands=[1], free=[1], n_rors=1), 'ATTACH_ROR'),
                       (dict(withdrawn=[5]), 'NO_ATTACH_NAME_OF_WITHDRAWN'), (dict(alias=gwf), 'NO_ATTACH_ALIAS_ONLY_MATCH'),
                       (dict(country=None), 'NO_ATTACH_MINT_INCOMPLETE'), (dict(name=None), 'NO_ATTACH_MINT_INCOMPLETE'),
                       (dict(collision=True), 'NO_ATTACH_ID_COLLISION')):
        assert action(reviewed=True, near=gwf, **held) == want, held
        assert action(is_funder=True, **held) == want, held


FIELD_ROW = r"^  \((\d+)L, '([^']*)', '([^']*)', '([^']*)'\),?$"   # a reviewed_funder_fields row: funder_id, field, value, reviewed


def test_reviewed_funder_fields_cell():
    """oxjob #3472 (ZD 29910): reviewed_funder_fields corrects a seed funder's homepage and Wikidata item that the seed copied from the
    ROR record it held before a reviewed set_ror moved it (F4320318735, NIPER Ahmedabad, showed NIPER Kolkata's). It runs after the
    reviewed edits and before the source upserts, writes only the stage copy, and each row is a well-formed value with its review."""
    i = cell('-- reviewed_funder_fields (oxjob #3472)')
    assert cell('-- Apply reviewed edits') < i < cell('-- upsert_sources') < cell('-- promote_stage')
    s = CELLS[i]
    assert not registry_writes(s) and set(WRITE.findall(s)) == {'fuse_stage_funder'} and len(WRITE.findall(s)) == 2
    assert 'CREATE OR REPLACE TEMP VIEW reviewed_funder_fields AS SELECT * FROM VALUES' in s
    assert s.index('AS t(funder_id, field, value, reviewed);') < s.index('-- reviewed_funder_fields_check') < s.index('assert_true(') \
        < s.index('-- reviewed_funder_homepage:') < s.index('-- reviewed_funder_wikidata:')
    rows = re.findall(FIELD_ROW, s, re.M)
    assert rows and s.count("L, '") == len(rows), rows
    assert len({(f, k) for f, k, _, _ in rows}) == len(rows) and {k for _, k, _, _ in rows} <= {'homepage_url', 'wikidata_id'}
    assert all(re.fullmatch(r'https?://[A-Za-z0-9-]+([.][A-Za-z0-9-]+)+(/[^ "<>]*)?', v) for _, k, v, _ in rows if k == 'homepage_url')
    items = [v for _, k, v, _ in rows if k == 'wikidata_id']
    assert all(re.fullmatch(r'https://www[.]wikidata[.]org/entity/Q[1-9][0-9]*', v) for v in items) and len(set(items)) == len(items)
    assert all(len(why) > 40 and ';' not in why for *_, why in rows)
    assert {(int(f), k): v for f, k, v, _ in rows} == {
        (4320318735, 'homepage_url'): 'https://niperahm.ac.in', (4320318735, 'wikidata_id'): 'https://www.wikidata.org/entity/Q16939054',
        (7078112826, 'homepage_url'): 'https://niperkolkata.edu.in', (7078112826, 'wikidata_id'): 'https://www.wikidata.org/entity/Q6973689'}
    import csv
    edits = list(csv.DictReader((ROOT / 'notebooks/funders/edits.csv').open(newline='')))
    assert {(r['action'], r['funder_id'], r['target']) for r in edits if r['funder_id'] in ('4320318735', '7078112826')} == {
        ('set_ror', '4320318735', '01dphnv87'), ('set_ror', '7078112826', '04t67vr60')}   # each funder's own ROR record


def test_reviewed_funder_fields_behaviour():
    """oxjob #3472: the check and both MERGEs, transpiled to DuckDB on a toy stage table. The funder shows the reviewed homepage and
    item and nothing else on it changes; an item moves between two funders when both have rows; a funder merged after its row that
    already shows the value passes; a second run writes nothing. The check stops on a missing, inactive or ROR-minted funder, a field
    named twice for a funder, a malformed URL or item, an unknown field, a row without its review, an item named twice or still shown
    by another active funder, and a funder an edits.csv merge or withdraw row names."""
    import pytest
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    s = CELLS[cell('-- reviewed_funder_fields (oxjob #3472)')]
    s = s[s.index('-- reviewed_funder_fields_check'):]
    q = re.sub(r"IDENTIFIER\(trim\(:prefix\) \|\| '(\w+)'\)", r'\1', '\n'.join(l for l in s.split('\n') if not l.startswith('--')))
    check, *writes = [re.sub(r'(SET |, )[fi]\.(\w+) =', r'\1\2 =', sqlglot.parse_one(x.replace("trim(:run_id)", "'t1'"), read='spark').sql(dialect='duckdb'))
                      for x in q.split(';') if x.strip()]
    assert len(writes) == 2
    con = duckdb.connect()
    con.execute('CREATE MACRO assert_true(c, m) AS c')
    wd = 'https://www.wikidata.org/entity/'

    def stage(rows, edits=()):
        con.execute('CREATE OR REPLACE TABLE fuse_stage_funder (funder_id BIGINT, status VARCHAR, created_by VARCHAR, homepage_url VARCHAR, '
                    'wikidata_id VARCHAR, display_name VARCHAR, updated_date TIMESTAMP, run_id VARCHAR)')
        con.execute(f"INSERT INTO fuse_stage_funder VALUES (1, 'active', 'seed_v41', 'http://example.com/old', '{wd}Q100', 'Ahmedabad', TIMESTAMP '2026-01-01', 'old'), "
                    "(2, 'active', 'seed_v41', NULL, NULL, 'Kolkata', TIMESTAMP '2026-01-01', 'old'), "
                    "(3, 'merged', 'seed_v41', 'https://example.com/three', NULL, 'Merged, shows it', TIMESTAMP '2026-01-01', 'old'), "
                    "(4, 'merged', 'seed_v41', NULL, NULL, 'Merged', TIMESTAMP '2026-01-01', 'old'), "
                    "(5, 'active', 'mint_ror', 'https://example.com/minted', NULL, 'Minted', TIMESTAMP '2026-01-01', 'old'), "
                    f"(6, 'active', 'seed_v41', NULL, '{wd}Q600', 'Other', TIMESTAMP '2026-01-01', 'old')")
        con.execute('CREATE OR REPLACE TABLE reviewed_funder_fields (funder_id BIGINT, field VARCHAR, value VARCHAR, reviewed VARCHAR)')
        con.executemany('INSERT INTO reviewed_funder_fields VALUES (?, ?, ?, ?)', rows)
        con.execute('CREATE OR REPLACE TABLE registry_edits (row_no INT, action VARCHAR, funder_id BIGINT, target VARCHAR, ror_rid VARCHAR)')
        con.executemany('INSERT INTO registry_edits VALUES (?, ?, ?, ?, ?)', [(0, 'set_ror', 1, None, 'aaaaaaaa1')] + list(edits))

    good = [(1, 'homepage_url', 'https://example.org/a', 'r'), (1, 'wikidata_id', f'{wd}Q200', 'r'),
            (2, 'homepage_url', 'https://www.example.org', 'r'), (2, 'wikidata_id', f'{wd}Q100', 'r'),
            (3, 'homepage_url', 'https://example.com/three', 'r')]
    stage(good)
    assert con.execute(check).fetchone()[0] is True
    for run in (1, 2):
        for w in writes:
            con.execute(w)
        assert con.execute('SELECT funder_id, status, homepage_url, wikidata_id, display_name FROM fuse_stage_funder ORDER BY 1').fetchall() == [
            (1, 'active', 'https://example.org/a', f'{wd}Q200', 'Ahmedabad'), (2, 'active', 'https://www.example.org', f'{wd}Q100', 'Kolkata'),
            (3, 'merged', 'https://example.com/three', None, 'Merged, shows it'), (4, 'merged', None, None, 'Merged'),
            (5, 'active', 'https://example.com/minted', None, 'Minted'), (6, 'active', None, f'{wd}Q600', 'Other')], run
        if run == 1:
            assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 2   # 1 and 2 only
            con.execute("UPDATE fuse_stage_funder SET run_id = 'old'")
    assert con.execute("SELECT count(*) FROM fuse_stage_funder WHERE run_id = 'fdt1'").fetchone()[0] == 0          # second run: nothing
    stage(good + [(6, 'homepage_url', 'https://example.org/about', 'r')])
    assert con.execute(check).fetchone()[0] is True                                       # funder 6 itself is fine; only its bad rows stop
    for bad in ([(4, 'homepage_url', 'https://example.com/x', 'r')], [(9, 'homepage_url', 'https://example.com/x', 'r')],
                [(5, 'homepage_url', 'https://example.com/x', 'r')], [(5, 'wikidata_id', f'{wd}Q500', 'r')],
                [(1, 'homepage_url', 'https://example.com/other', 'r')], [(6, 'homepage_url', 'example.org', 'r')],
                [(6, 'homepage_url', 'https://bad host.org', 'r')], [(6, 'homepage_url', 'https://localhost', 'r')],
                [(6, 'homepage_url', None, 'r')], [(6, 'wikidata_id', 'Q300', 'r')], [(6, 'wikidata_id', f'{wd}Q0300', 'r')],
                [(6, 'wikidata_id', f'{wd}Q200', 'r')], [(6, 'country_code', 'US', 'r')], [(6, None, 'https://example.org/six', 'r')],
                [(6, 'homepage_url', 'https://example.org/six', ' ')], [(6, 'homepage_url', 'https://example.org/six', None)]):
        stage(good + bad)
        assert con.execute(check).fetchone()[0] is False, bad
    stage([r for r in good if r[:2] != (1, 'wikidata_id')])                              # Q100 would stay on active funder 1 too
    assert con.execute(check).fetchone()[0] is False
    for edit in ((1, 'merge', 1, '2', None), (1, 'withdraw', 2, None, None)):
        stage(good, [edit])
        assert con.execute(check).fetchone()[0] is False, edit
