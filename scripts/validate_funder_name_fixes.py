#!/usr/bin/env python3
"""Check the committed SQL/CSV contract without warehouse access.

Run from any directory: python scripts/validate_funder_name_fixes.py
Warehouse execution evidence lives in Rohan's funder-fixes-20261013 lane.
"""
import csv
import json
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FUNDER_DIR = ROOT / 'notebooks' / 'funders'


def sources(path):
    return [''.join(c['source']) for c in json.loads(path.read_text())['cells']]


SET_VAR_CELL = ["-- Top-level SET VAR (rejected inside BEGIN...END on the DBSQL warehouse). Same values as before.",
    "SET VAR funder_names_active = (SELECT EXISTS(SELECT 1 FROM funder_name_lookup_local));",
    "SET VAR funder_name_lookup = 'funder_name_lookup_local';"]


def validate():
    funders = sources(FUNDER_DIR / 'CreateOrUpdateFunders.ipynb')
    # The reviewed alias and twin-merge mirrors live in PublishFunderNameRelease (the lookup publisher); the daily has no
    # dev lookup copy any more (moved out of the repo with the rest of the dev harness).
    release = sources(FUNDER_DIR / 'PublishFunderNameRelease.ipynb')
    alias_cell = next(s for s in release if '-- name_aliases:' in s)
    aliases = list(csv.DictReader((FUNDER_DIR / 'name_aliases.csv').open(newline='')))
    csv_aliases = [(r['name_key'], int(r['funder_id']), r['rule']) for r in aliases]
    sql_aliases = [(bytes.fromhex(k).decode('utf-8'), int(fid), rule)
                   for k, fid, rule in re.findall(r"\('([0-9a-f]+)',(\d+)L,'(reviewed|programme)'\)", alias_cell)]
    assert csv_aliases == sql_aliases, 'SQL alias bytes/order differ from name_aliases.csv'
    assert Counter(r[2] for r in csv_aliases) == {'reviewed': 183, 'programme': 21}
    assert len({(r[0], r[2]) for r in csv_aliases}) == 204, 'Duplicate alias keys'
    assert all(k == k.strip().lower() and k for k, _, _ in csv_aliases)

    edits = list(csv.DictReader((FUNDER_DIR / 'edits.csv').open(newline='')))
    csv_merges = [(int(r['funder_id']), int(r['target'])) for r in edits if r['action'] == 'merge']
    twin_cell = next(s for s in release if '-- name_twin_merges:' in s)
    sql_merges = [(int(a), int(b)) for a, b in re.findall(r'\((\d+)L,(\d+)L\)', twin_cell)]
    # edits.csv merges are applied by the daily job alone; the name release, its lookup build and the reported reader stay merge-free
    # (the daily's re-sign carries lookup rows to the survivor, and its remap leaves no loser id in a source table).
    assert sql_merges == []
    deferred=list(csv.DictReader((FUNDER_DIR / 'deferred_merges.csv').open(newline='')))
    assert len(deferred)==59 and all(r['action']=='merge' for r in deferred)
    assert 'WHERE false' in twin_cell
    assert all(c.startswith('%sql') for c in funders), 'Registry notebook must be SQL only'
    assert all(c.startswith('%sql') for c in sources(FUNDER_DIR / 'SeedFunders.ipynb')), 'Seed notebook must be SQL only'
    assert not any(':mode' in s for s in funders), 'Daily notebook has no mode: the seed is SeedFunders.ipynb'
    edits_cell=next(s for s in funders if '-- registry_edits:' in s)
    assert [(int(a),int(b)) for a,b in re.findall(r"\(\d+L,'merge',(\d+)L,'(\d+)',CAST\(NULL AS STRING\)\)",edits_cell)] == csv_merges
    losers = {a for a, _ in csv_merges}
    assert len(losers) == len(csv_merges) and not losers.intersection(b for _, b in csv_merges), 'Merge chain/cycle'
    assert all(r['reviewed_by'] and r['reason'] for r in edits)
    # Reviewed renames: the mirror carries each new name as hex bytes, in CSV order; one per funder; never on a merged funder.
    csv_renames = [(int(r['funder_id']), r['target']) for r in edits if r['action'] == 'rename']
    sql_renames = [(int(a), bytes.fromhex(h).decode('utf-8')) for a, h in
                   re.findall(r"\(\d+L,'rename',(\d+)L,cast\(unhex\('([0-9a-f]+)'\) AS STRING\),CAST\(NULL AS STRING\)\)", edits_cell)]
    assert sql_renames == csv_renames, 'rename mirror differs from edits.csv'
    renamed = [f for f, _ in csv_renames]
    assert len(set(renamed)) == len(renamed) and not set(renamed) & (losers | {b for _, b in csv_merges}), 'rename twice or on a merge row'
    assert all(t and t == t.strip() and '\n' not in t for _, t in csv_renames)
    # Reviewed alias drops (oxjob #2373, funder-catalogue): same hex mirror, in CSV order; one row per (funder, alias); never on a
    # funder this CSV merges away (its names go to the survivor). Every action in the CSV is one the daily applies.
    csv_drops = [(int(r['funder_id']), r['target']) for r in edits if r['action'] == 'drop_alias']
    sql_drops = [(int(a), bytes.fromhex(h).decode('utf-8')) for a, h in
                 re.findall(r"\(\d+L,'drop_alias',(\d+)L,cast\(unhex\('([0-9a-f]+)'\) AS STRING\),CAST\(NULL AS STRING\)\)", edits_cell)]
    assert sql_drops == csv_drops, 'drop_alias mirror differs from edits.csv'
    assert len(set(csv_drops)) == len(csv_drops) and not {f for f, _ in csv_drops} & losers, 'alias dropped twice or on a merge loser'
    assert all(t and t == t.strip() and '\n' not in t for _, t in csv_drops)
    csv_adds = [(int(r['funder_id']), r['target']) for r in edits if r['action'] == 'add_alias']
    sql_adds = [(int(a), bytes.fromhex(h).decode('utf-8')) for a, h in
                re.findall(r"\(\d+L,'add_alias',(\d+)L,cast\(unhex\('([0-9a-f]+)'\) AS STRING\),CAST\(NULL AS STRING\)\)", edits_cell)]
    assert sql_adds == csv_adds, 'add_alias mirror differs from edits.csv'
    assert len(set(csv_adds)) == len(csv_adds) and not set(csv_adds) & set(csv_drops), 'alias added twice, or added and dropped'
    assert all(t and t == t.strip() and '\n' not in t for _, t in csv_adds)
    # ROR edits: the ROR id rides in ror_rid (9 characters), the target is NULL
    csv_ror = [(r['action'], int(r['funder_id']), r['target'] or None) for r in edits if r['action'] in ('set_ror', 'clear_ror')]
    sql_ror = [(a, int(f), rid or None) for a, f, rid in
               re.findall(r"\(\d+L,'(set_ror|clear_ror)',(\d+)L,CAST\(NULL AS STRING\),(?:'([0-9a-z]{9})'|CAST\(NULL AS STRING\))\)", edits_cell)]
    assert sql_ror == csv_ror, 'set_ror / clear_ror mirror differs from edits.csv'
    assert all(re.fullmatch(r'[0-9a-z]{9}', t) for a, _, t in csv_ror if a == 'set_ror') and all(t is None for a, _, t in csv_ror if a == 'clear_ror')
    # A ROR row on a funder a merge or withdraw row names stops the nightly run at its check (CreateOrUpdateFunders' edit_set_ror_check):
    # refuse it here, before a push.
    merged_away = {int(r['funder_id']) for r in edits if r['action'] in ('merge', 'withdraw')}
    assert not {f for _, f, _ in csv_ror} & merged_away, 'set_ror / clear_ror on a funder a merge or withdraw row names'
    # Country edits (oxjob #2279): the ISO 3166-1 alpha-2 code rides in target, ror_rid is NULL; one row per funder; never on a funder
    # a merge or withdraw row names (the daily's check refuses the same).
    csv_cc = [(int(r['funder_id']), r['target']) for r in edits if r['action'] == 'set_country']
    sql_cc = [(int(f), cc) for f, cc in re.findall(r"\(\d+L,'set_country',(\d+)L,'([A-Z]{2})',CAST\(NULL AS STRING\)\)", edits_cell)]
    assert sql_cc == csv_cc, 'set_country mirror differs from edits.csv'
    assert all(re.fullmatch(r'[A-Z]{2}', t) for _, t in csv_cc), 'set_country target is not two capital letters'
    gone = {int(r['funder_id']) for r in edits if r['action'] in ('merge', 'withdraw')}
    assert len({f for f, _ in csv_cc}) == len(csv_cc) and not {f for f, _ in csv_cc} & gone, 'set_country twice, or on a merged or withdrawn funder'
    assert {r['action'] for r in edits} <= {'merge', 'withdraw', 'set_ror', 'clear_ror', 'set_country', 'rename', 'drop_alias', 'add_alias'}, 'unknown edits.csv action'
    assert len(re.findall(r"\(\d+L,'\w+',\d+L,", edits_cell)) == len(edits), 'registry_edits mirror row count differs from edits.csv'

    merge = next(s for s in funders if '-- Apply reviewed edits' in s)
    merge = merge[merge.index('-- edit_merge:'):merge.index('-- edit_merge_ids')]
    fields = set(re.findall(r'f\.(\w+)\s*=', merge.split('UPDATE SET', 1)[1]))
    assert fields == {'status', 'merged_into_id', 'updated_date', 'run_id'}, fields
    rename = next(s for s in funders if '-- Apply reviewed edits' in s)
    rename, drop = rename[rename.index('-- edit_rename:'):rename.index('-- edit_drop_alias_check')], rename[rename.index('-- edit_drop_alias:'):rename.index('-- edit_add_alias_check')]
    assert set(re.findall(r'f\.(\w+) = ', rename.split('UPDATE SET', 1)[1])) == {'alt_names', 'display_name', 'updated_date', 'run_id'}
    assert set(re.findall(r'f\.(\w+) = ', drop.split('UPDATE SET', 1)[1])) == {'alt_names', 'updated_date', 'run_id'}
    assert not any("trim(:prefix) <> 'openalex.funders.'" in s for s in funders), 'No dev-only harness in the daily notebook'
    for s in (alias_cell, twin_cell):
        assert s.startswith("%sql\nBEGIN\nIF :phase = 'stage' THEN\n") and "CREATE TABLE IDENTIFIER(:release_prefix ||" in s
        assert not re.search(r'FROM\s+\S*nm1012_jev_', s, re.I)

    cr_cells = sources(ROOT / 'notebooks/awards/CreateCrossrefWorkFunders.ipynb')
    cr = next(s for s in cr_cells if 'CREATE OR REPLACE TABLE openalex.awards.crossref_work_funders' in s)
    candidates = next(s for s in cr_cells if 'CREATE OR REPLACE TEMP VIEW crossref_funder_name_candidates' in s)
    assert 'FROM openalex.awards.crossref_work_funder_evidence' in cr
    # oxjob #2373: the Crossref reader keeps no name ladder. It stages its mentions (StageCrossrefFunderMentions), the shared
    # resolver answers (notebooks/funders/FunderResolver, written from notebooks/funders/resolver/), and the reader reads that.
    st_cells = sources(ROOT / 'notebooks/awards/StageCrossrefFunderMentions.ipynb')
    resolver = (FUNDER_DIR / 'FunderResolver.sql').read_text()
    assert 'JOIN openalex.funders.funder_mention_resolution r ON r.mention_id=m.mention_id' in candidates
    assert "WHERE m.source='crossref' AND m.forward AND r.funder_id IS NOT NULL" in candidates
    assert 'funder_name_lookup_local e ON' not in candidates and 'reviewed_name_holds' not in candidates
    for text in (''.join(cr_cells), ''.join(st_cells), resolver, (FUNDER_DIR / 'resolver' / 'funder_resolver.sql').read_text()):
        assert not re.search(r'(?i)fundref|10\.13039|funder_doi|\bfk\b', text), 'A Crossref funder ID key is back'
    assert "CAST(NULL AS STRING) deposit_ror" in ''.join(st_cells), 'A Crossref deposit ROR is never staged'
    dc_cells = sources(ROOT / 'notebooks/awards/CreateDataCiteWorkFunders.ipynb')
    sd_cells = sources(ROOT / 'notebooks/awards/StageDataCiteFunderMentions.ipynb')
    dc = next(s for s in dc_cells if 'CREATE OR REPLACE TABLE openalex.awards.datacite_work_funder_evidence' in s)
    # oxjob #2373 (name-matcher-2): the DataCite reader keeps no name ladder either. It stages its mentions with the deposit's ROR
    # (StageDataCiteFunderMentions), the shared resolver answers, and the reader reads that.
    assert "LEFT JOIN openalex.funders.funder_mention_resolution x ON x.source='datacite'" in dc
    assert 'SELECT old.work_id,old.funder_id,' in dc
    assert "WHEN m.hold_reason IS NOT NULL THEN m.hold_reason ELSE 'accepted'" in dc
    assert "CASE WHEN m.number_kept AND m.usable" in dc
    assert 'openalex_dev.' not in dc and not re.search(r'FROM\s+\S*nm1012_jev_', dc, re.I)
    assert '10.13039' not in dc and 'FundRef' not in dc and 'funder_match_policy' not in dc and 'reviewed_name_holds' not in dc
    assert any("nullif(m.rk,'') deposit_ror" in c for c in sd_cells)
    holds = list(csv.DictReader((FUNDER_DIR / 'name_match_holds.csv').open(newline='')))
    # 100: the five 973 Program holds left when its names moved to its own record (funder-catalogue kit A2, oxjob #2373, 30 Nov)
    assert len(holds) == 100 and len({r['name_key'] for r in holds}) == 100
    expected_holds = [(r['name_key'], r['reason']) for r in holds]
    assert [(bytes.fromhex(k).decode('utf-8'), reason) for k, reason in re.findall(r"\('([0-9a-f]+)','(reviewed_generic_ambiguity|country_ambiguous_alias|predecessor_programme_scope)'\)", resolver)] == expected_holds, 'FunderResolver hold mirror differs from name_match_holds.csv'
    for cells in (cr_cells, dc_cells):
        assert any("funder_name_lookup STRING DEFAULT 'openalex.funders.funder_name_lookup'" in c for c in cells)
        assert any('assert_true(funder_names_active' in c for c in cells)
        cut = next(c for c in (st_cells if cells is cr_cells else sd_cells) if 'CREATE TABLE IF NOT EXISTS' in c and 'funder_reference_cut' in c)
        assert 'funder_reference_cut' in cut and 'CREATE OR REPLACE' not in cut
        gate = next(c for c in cells if '-- Resolve optional release' in c)
        assert 'system.information_schema.tables' in gate and 'EXECUTE IMMEDIATE' in gate
        assert 'WHERE false' in gate and 'catalogue_signature' in gate
        # DBSQL warehouses reject SET VAR inside BEGIN...END: set both variables top-level, right after the gate.
        assert 'SET VAR' not in gate and gate.rstrip().endswith('END;')
        assert cells[cells.index(gate)+1].splitlines()[1:] == SET_VAR_CELL
        assert not [c for c in cells if 'funder_fundref_owners' in c], 'The Crossref funder ID view is gone from both readers'
        deferred=list(csv.DictReader((FUNDER_DIR / 'deferred_merges.csv').open(newline='')))
    assert len(deferred)==59 and all(r['action']=='merge' for r in deferred)
    assert 'WHERE false' in twin_cell
    assert all(c.startswith('%sql') for c in cells if c.lstrip().startswith(('%python','%sql')))
    # Production lookup publication is PublishFunderNameRelease (stage/activate) plus the daily's own re-sign; the daily's
    # dev-only lookup cells never write the production lookup.
    assert [i for i, s in enumerate(funders) if 'openalex.funders.funder_name_lookup' in s] == \
        [i for i, s in enumerate(funders) if s.startswith(('%sql\n-- name_lookup_resign_pin:', '%sql\n-- resign_name_lookup:'))], \
        'Only the pin and the re-sign touch the production lookup'
    cr_refs = next(s for s in st_cells if 'CREATE OR REPLACE TEMP VIEW crossref_funder_references' in s)
    assert "sha2(to_json(named_struct('native_id',lower(lm.native_id),'name',f.name,'ror',f.ror,'awards',array_sort(f.awards))),256) reference_key" in cr_refs, 'Crossref reference_key must not change (immutable cut)'
    dc_refs = next(s for s in sd_cells if 'CREATE OR REPLACE TEMP VIEW datacite_funder_references' in s)   # moved to the DataCite stage
    assert "sha2(to_json(named_struct('native_id',native_id,'name',funder_name,'ror',rk,'award_number',award_number,'award_uri',award_uri)),256) reference_key" in dc_refs, 'DataCite reference_key must not change (immutable cut)'
    # the ROR-against-clean-name hold lives in the shared resolver now ('ror_and_name_disagree'); the reader holds the pair
    assert "hold_reason='ror_and_name_disagree'" in dc and "'ror_and_name_disagree'" in resolver
    cr_evidence = next(s for s in cr_cells if 'CREATE OR REPLACE TABLE openalex.awards.crossref_work_funder_evidence' in s)
    # Kyle's Crossref rule 1: crossref_trap_funders.csv (129 hard, 21 shared-name, 1 added) is mirrored exactly in the distrusted-links view,
    # keyed on OpenAlex funder ids (re-keyed from Crossref registry IDs 23 Nov 2026, oxjob #2373).
    traps = list(csv.DictReader((FUNDER_DIR / 'crossref_trap_funders.csv').open(newline='')))
    assert list(traps[0]) == ['distrusted_funder_id', 'twin_funder_ids', 'twin_countries', 'class']
    assert len(traps) == 151 and len({r['distrusted_funder_id'] for r in traps}) == 151
    assert [r['class'] for r in traps].count('hard') == 129 and [r['class'] for r in traps].count('shared') == 21 and [r['class'] for r in traps].count('added') == 1
    assert all(re.fullmatch(r'[0-9]+(\|[0-9]+)*', r['twin_funder_ids']) and re.fullmatch(r'[A-Z]{2}(\|[A-Z]{2})*', r['twin_countries']) for r in traps)
    trap_view = next(s for s in cr_cells if 'CREATE OR REPLACE TEMP VIEW crossref_distrusted_links' in s)
    assert re.findall(r"\(([0-9]+),'([A-Z|]+)'\)", trap_view) == [(r['distrusted_funder_id'], r['twin_countries']) for r in traps], 'SQL trap mirror differs from crossref_trap_funders.csv'
    assert 'f.funder_id=t.distrusted_funder_id' in trap_view and 'crossref_id' not in trap_view
    assert 'FROM openalex.awards.crossref_work_funder_evidence e' in trap_view and 'openalex_dev.' not in trap_view and '10.13039' not in trap_view
    trap_merge = next(s for s in cr_cells if 'USING crossref_distrusted_links d' in s)
    assert cr_cells.index(trap_view) == cr_cells.index(cr_evidence) + 1 and cr_cells.index(trap_merge) == cr_cells.index(trap_view) + 1
    assert "WHEN MATCHED THEN UPDATE SET e.disposition='distrusted'" in trap_merge
    test_merge = next(s for s in cr_cells if "SET e.disposition='crossref_test'" in s)   # Crossref's test/demo members (oxjob #2827)
    assert cr_cells.index(test_merge) == cr_cells.index(trap_merge) + 1 and cr_cells.index(cr) == cr_cells.index(test_merge) + 1
    assert cr.rstrip().endswith("WHERE disposition NOT IN ('distrusted','crossref_test')")
    assert 'crossref_no_doi_main_cut' in cr_evidence
    assert 'LEFT ANTI JOIN preserved old USING(work_id,funder_id)' in cr_evidence
    dc_junction = next(s for s in dc_cells if 'CREATE OR REPLACE TABLE openalex.awards.datacite_work_funders\n' in s)
    assert 'LEFT ANTI JOIN preserved p USING(work_id,funder_id)' in dc_junction
    assert 'SELECT * FROM preserved UNION ALL SELECT * FROM additions' in dc_junction
    release = sources(FUNDER_DIR / 'PublishFunderNameRelease.ipynb')
    release_aliases=next(s for s in release if '-- name_aliases:' in s)
    assert [(bytes.fromhex(k).decode('utf-8'),int(fid),rule) for k,fid,rule in re.findall(r"\('([0-9a-f]+)',(\d+)L,'(reviewed|programme)'\)",release_aliases)] == csv_aliases
    release_merges=next(s for s in release if '-- name_twin_merges:' in s)
    assert 'CAST(NULL AS BIGINT) loser_id' in release_merges and 'WHERE false' in release_merges
    assert not re.findall(r'\((\d+)L,(\d+)L\)',release_merges)
    activate = next(s for s in release if "IF :phase = 'activate'" in s)
    assert "MERGE INTO" not in activate
    assert "count(*)=0" in activate
    assert 'MERGE INTO IDENTIFIER(:catalogue)' not in activate
    assert (4320337364,4320337611) not in csv_merges
    assert "f.ror_id =" not in activate
    assert 'EXCEPT ALL' in activate
    assert "FROM IDENTIFIER(:release_prefix || 'registry_after')" in activate
    assert "FROM IDENTIFIER(:release_prefix || 'identifiers_after')" in activate
    assert not any('fr1006_' in s for s in release)
    import yaml
    job = yaml.safe_load((ROOT/'jobs/funder_name_release.yaml').read_text())['resources']['jobs']['Funder_Name_Release']
    assert 'schedule' not in job and 'trigger' not in job
    assert all(p['default'].startswith('openalex_dev.rohan_lab.ff1013_') for p in job['parameters'] if p['name']!='phase')
    reported = sources(ROOT / 'notebooks/awards/CreateFunderReportedWorkFunders.ipynb')
    reported_source = next(s for s in reported if 'WITH reviewed_merges AS' in s)
    reported_gate = next(c for c in reported if '-- Resolve optional release' in c)
    assert 'SET VAR' not in reported_gate and reported.index(reported_gate)+2 == reported.index(reported_source)
    assert reported[reported.index(reported_gate)+1].splitlines()[1:] == SET_VAR_CELL
    assert 'CAST(NULL AS BIGINT) loser_id' in reported_source and 'WHERE false' in reported_source
    assert not re.findall(r'\((\d+)L,(\d+)L\)',reported_source)
    assert 'CASE WHEN funder_names_active THEN coalesce(m.survivor_id,s.funder_id) ELSE s.funder_id END' in reported_source
    assert 'SELECT DISTINCT s.work_id' in reported_source
    assert not any('fundref' in c.lower() or '10.13039' in c for c in reported), 'FunderReported has no DOI input: no FundRef step'
    package=FUNDER_DIR/'release/integrated'
    manifest=json.loads((package/'steps.json').read_text())
    expected={f"{i:03d}_{step['phase'].lower()}.sql" for i,step in enumerate(manifest)}
    assert {p.name for p in package.glob('[0-9]*.sql')} == expected
    for i,step in enumerate(manifest):
        text=(package/f"{i:03d}_{step['phase'].lower()}.sql").read_text()
        assert text.endswith(step['sql'].strip().rstrip(';')+';\n')
    assert 'MERGE INTO openalex.funders.funders ' not in (package/'ROLLBACK.sql').read_text()
    assert 'MERGE INTO' not in (package/'ROLLBACK.sql').read_text(), 'Zero-merge inverse needs no registry DML'
    assert 'DROP VIEW openalex.funders.funders;' in (package/'ROLLBACK.sql').read_text()
    assert 'ALTER TABLE openalex.funders.funders_v41_table RENAME TO openalex.funders.funders;' in (package/'ROLLBACK.sql').read_text()
    assert 'early rollback forbidden' in (package/'ROLLBACK.sql').read_text()
    print(f'PASS: 151 Crossref trap funders (rule 1: 129 hard, 21 shared-name, 1 added), 204 aliases, {len(csv_merges)} active merges (59 listed as deferred), preserved fields, Crossref reader on the shared funder resolver and DataCite reader ROR -> names, no Crossref funder ID key in either (a DataCite ROR and a clean name that disagree are held), immutable reference cuts, literal history preservation, required catalogue-bound lookup, production-only publication, unscheduled dev-default release job')


if __name__ == '__main__':
    validate()
