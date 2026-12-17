"""CreatePubmedWorkFunders (oxjob #2544): PubMed's own GrantList -> pubmed_work_funders, a Nightly Grants leg, on the shared funder
name matcher (oxjob #2373): StagePubmedFunderMentions stages the agencies, the matcher names them, the leg reads its answers.

Contract tests, offline. The leg's behaviour on live data (pairs and shells before and after, a Nightly Grants check run) is
checked on dev copies before it ships; see oxjob #2373 (matcher-legs-1130/pubmed).
"""
import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/CreatePubmedWorkFunders.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
STAGE = (ROOT / 'notebooks/awards/StagePubmedFunderMentions.sql').read_text()
EPMC = (ROOT / 'notebooks/awards/CreateEuropePmcWorkFunders.py').read_text()
LEG, RAW = 'openalex.awards.pubmed_work_funders', 'openalex.awards.openalex_awards_raw'
PROVENANCE = 'pubmed_work_funders'


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def cell_of(text, needle):
    found = [c for c in text.split('-- COMMAND ----------') if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def squash(s):
    return ' '.join(s.split())


def job(name='Funder_Reported_Work_Funders', path='jobs/funder_reported_work_funders.yaml'):
    d = yaml.safe_load((ROOT / path).read_text())
    return {t['task_key']: t for t in d['resources']['jobs'][name]['tasks']}


def pubmed_job():
    return yaml.safe_load((ROOT / 'jobs/pubmed_work_funders.yaml').read_text())['resources']['jobs']['PubMed_Work_Funders']


def test_writes_only_its_leg_and_its_own_shells():
    writes = re.findall(r'\b(INSERT INTO|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)', code(SQL))
    assert writes == [('CREATE TABLE IF NOT EXISTS', 'IDENTIFIER(pwf_leg)'), ('MERGE INTO', 'IDENTIFIER(pwf_leg)'),
                      ('MERGE INTO', 'IDENTIFIER(pwf_raw)')], writes
    raw = squash(code(cell('MERGE INTO IDENTIFIER(pwf_raw)')))
    assert f"ON t.provenance = '{PROVENANCE}' AND t.id = s.id" in raw
    assert f"WHEN NOT MATCHED BY SOURCE AND t.provenance = '{PROVENANCE}' THEN DELETE" in raw   # never another source's rows
    assert raw.rstrip().endswith(f"WHEN NOT MATCHED BY SOURCE AND t.provenance = '{PROVENANCE}' THEN DELETE")
    assert "s.updated_date, 0)" in raw   # priority 0: a paper-side shell, never a registry (direct) record


def test_targets_are_production_or_its_own_scratch():
    guard = squash(code(CELLS[1]))
    assert f":leg_table = '{LEG}' AND :raw_table = '{RAW}'" in guard
    assert "RLIKE '^openalex[.]oxlane[.]oxjob2544_[a-z0-9_]+$'" in guard
    task = job('PubMed_Work_Funders', 'jobs/pubmed_work_funders.yaml')['create_pubmed_work_funders']
    assert task['notebook_task']['notebook_path'] == 'notebooks/awards/CreatePubmedWorkFunders'
    assert task['notebook_task']['base_parameters'] == {'leg_table': LEG, 'raw_table': RAW, 'first_fill_max': '1500000'}


def test_scope_is_set_where_the_mentions_are_staged():
    """Pre-PMC Public Health Service grants (#2544's v1 scope), set once, in the stage; the leg reads every staged PubMed mention."""
    stage = squash(code(STAGE))
    assert "lm.provenance = 'pubmed' AND lm.work_id IS NOT NULL" in stage
    assert 'lm.published_date < make_date(CAST(:before_year AS INT), 1, 1)' in stage
    assert "trim(agency) RLIKE '(HHS| VA)$'" in stage
    for scope in ('published_date', 'before_year', 'pwf_before', 'RLIKE \'(HHS', 'locations_mapped'):
        assert scope not in code(SQL), scope


def test_stage_task_runs_before_the_resolver():
    tasks = {}
    for y in sorted((ROOT / 'jobs').glob('*.yaml')):
        for j in (yaml.safe_load(y.read_text()).get('resources', {}).get('jobs') or {}).values():
            tasks.update({(y.name, t['task_key']): t for t in j['tasks']})
    stage = [k for k, t in tasks.items() if t.get('notebook_task', {}).get('notebook_path') == 'notebooks/awards/StagePubmedFunderMentions']
    assert len(stage) == 1, stage
    job, key = stage[0]
    assert tasks[stage[0]]['notebook_task']['base_parameters'] == {'before_year': '2000'}
    resolver = [k for k, t in tasks.items() if k[0] == job and t.get('notebook_task', {}).get('notebook_path') == 'notebooks/funders/FunderResolver']
    assert len(resolver) == 1 and {'task_key': key} in tasks[resolver[0]]['depends_on'], resolver


def test_stage_writes_only_pubmed_mentions_and_numbers():
    writes = re.findall(r'\b(INSERT INTO|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)', code(STAGE))
    assert writes == [('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mentions'),
                      ('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mention_numbers'),
                      ('INSERT INTO', 'openalex.funders.funder_mentions'), ('INSERT INTO', 'openalex.funders.funder_mention_numbers')], writes
    assert squash(code(STAGE)).count("REPLACE WHERE source = 'pubmed'") == 2   # never another source's partition
    ddl = lambda t: sorted(squash(x) for x in re.findall(r'CREATE TABLE IF NOT EXISTS openalex\.funders\.funder_mention\w*\s*\([^)]*\)[^\n]*', t))
    for other in ('StageCrossrefFunderMentions', 'StageDataCiteFunderMentions'):
        nb = json.loads((ROOT / f'notebooks/awards/{other}.ipynb').read_text())
        assert ddl(code(STAGE)) == ddl(''.join(''.join(c['source']) + '\n' for c in nb['cells'])), other   # one shape of the shared tables


def test_stage_splits_packed_grant_strings_and_keeps_only_usable_ones():
    numbers = squash(code(STAGE).split('INSERT INTO openalex.funders.funder_mention_numbers', 1)[1])
    assert "explode(split(g.grant_id, '[,;]'))" in numbers   # "CA11051, CA11198" packs two
    assert "trim(a) <> '' AND openalex.common.is_usable_award_id(trim(a))" in numbers
    mentions = squash(code(STAGE).split('INSERT INTO openalex.funders.funder_mentions', 1)[1].split('INSERT INTO', 1)[0])
    assert 'CAST(NULL AS STRING) deposit_ror, true forward' in mentions   # no ROR read; the leg rebuilds from the whole scope
    refs = squash(code(cell_of(STAGE, 'CREATE OR REPLACE TEMPORARY VIEW pubmed_funder_references')))
    assert "concat(work_id, ':', native_id, ':', sha2(trim(agency), 256)) mention_id" in refs   # one per (record, agency)
    assert 'GROUP BY work_id, native_id, trim(agency)' in refs


def test_stage_keeps_the_last_list_of_a_record_pubmed_empties():
    """A link we serve stays when PubMed empties the record's whole GrantList, and leaves when the record names someone else (oxjob #2014).
    By record: a merged paper follows its record, and one record's empty list neither hides nor keeps another's. The view itself runs here."""
    duckdb, sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
    view = cell_of(STAGE, 'CREATE OR REPLACE TEMPORARY VIEW pubmed_funder_references').split('VIEW pubmed_funder_references AS')[1]
    sql = sqlglot.transpile(view.replace(':before_year', "'2000'").replace('xxhash64', 'hash'), read='databricks', write='duckdb')[0]
    db = duckdb.connect()
    db.execute("ATTACH ':memory:' AS openalex; CREATE SCHEMA openalex.works; CREATE SCHEMA openalex.pubmed")
    db.execute("""CREATE TABLE openalex.works.locations_mapped (work_id BIGINT, native_id VARCHAR, provenance VARCHAR, published_date DATE, funders STRUCT(name VARCHAR, awards VARCHAR[])[]);
        CREATE TABLE openalex.pubmed.pubmed_items (MedlineCitation STRUCT(PMID STRUCT(_VALUE BIGINT), DateRevised STRUCT("Year" INT, "Month" INT, "Day" INT),
          Article STRUCT(GrantList STRUCT("Grant" STRUCT(Agency VARCHAR, GrantID VARCHAR)[]))), ingested_at TIMESTAMP)""")
    nci, nia, wt = ('NCI NIH HHS', 'R01 CA1'), ('NIA NIH HHS', 'R01 AG2'), ('Wellcome Trust', '3')
    now = {  # PMID: (work, year, what the record lists now)
        1: (1, 1990, [nci]), 2: (20, 1990, []), 3: (3, 1990, [nia]), 4: (4, 1990, []), 5: (5, 1990, None), 6: (6, 1990, []),
        7: (7, 1990, []), 8: (7, 1990, [wt]), 9: (9, 2005, []), 10: (10, 1990, [])}
    for pmid, (work, year, grants) in now.items():
        db.execute('INSERT INTO openalex.works.locations_mapped VALUES (?, ?, ?, ?, ?)', [work, str(pmid), 'pubmed', f'{year}-01-01',
                   None if grants is None else [{'name': a, 'awards': [g]} for a, g in grants]])
    old, new = '2026-04-28', '2026-12-12'
    versions = [(1, 2020, old, [nci]), (2, 2020, old, [nci, nia]), (2, 2026, new, None), (3, 2020, old, [nci]), (3, 2026, new, [nia]), (4, 2020, old, None),
                (5, 2019, old, [nia]), (5, 2020, old, [nci]), (5, 2026, new, None), (6, 2020, old, [nci]), (6, 2026, '2026-11-22', None), (6, 2026, new, None),
                (7, 2020, old, [nci]), (7, 2026, new, None), (8, 2020, old, [nia]), (8, 2026, new, [wt]), (9, 2020, old, [nci]), (9, 2026, new, None),
                (10, 2018, old, None), (10, 2020, old, [nci]), (10, 2026, new, None)]
    for pmid, rev, arrived, grants in versions:
        db.execute('INSERT INTO openalex.pubmed.pubmed_items VALUES (?, ?)', [{'PMID': {'_VALUE': pmid}, 'DateRevised': {'Year': rev, 'Month': 12, 'Day': 1},
                   'Article': {'GrantList': {'Grant': None if grants is None else [{'Agency': a, 'GrantID': g} for a, g in grants]}}}, arrived])
    rows = db.execute(sql).fetchall()
    got = {(pmid, agency): awards for _, pmid, agency, awards, _ in rows}
    assert got == {('1', 'NCI NIH HHS'): ['R01 CA1'],                                         # still listed
                   ('2', 'NCI NIH HHS'): ['R01 CA1'], ('2', 'NIA NIH HHS'): ['R01 AG2'],      # emptied: its last list stays
                   ('3', 'NIA NIH HHS'): ['R01 AG2'],                                         # names someone else now: NCI leaves
                   ('5', 'NCI NIH HHS'): ['R01 CA1'],                                         # the last list, not an older one
                   ('7', 'NCI NIH HHS'): ['R01 CA1'],                                         # beside record 8, whose NIA was corrected away
                   ('10', 'NCI NIH HHS'): ['R01 CA1']}                                        # once empty, then listed, then emptied
    assert {pmid: work for work, pmid, *_ in rows} == {'1': 1, '2': 20, '3': 3, '5': 5, '7': 7, '10': 10}   # 2's paper was merged into W20
    # 4 never listed a grant; 6 was emptied before this source's first night; 9 is outside the years staged


def test_nightly_reads_the_leg_like_europe_pmc():
    nightly = (ROOT / 'notebooks/awards/nightly_grants/lib/work_awards.py').read_text()
    epmc = re.search(r"\('europepmc_work_funders'(,[^)]*)\)", nightly).group(1)
    assert re.search(r"\('pubmed_work_funders'" + re.escape(epmc) + r"\)", nightly)   # same priority, sharp, mode
    runtime = (ROOT / 'notebooks/awards/nightly_grants/lib/nightly_runtime.py').read_text()
    assert '"pubmed_work_funders"' in runtime.split('REQUIRED_INPUTS', 1)[1].split('}', 1)[0]
    config = json.loads((ROOT / 'notebooks/awards/nightly_grants/config.prod.json').read_text())
    assert config['inputs']['pubmed_work_funders'] == LEG


def test_every_deposited_list_names_the_leg():
    """Find paper-side lists regardless of order, including the generator and notebook code cells."""
    import ast
    import sys
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    from work_awards import DEPOSITED

    deposited = set(ast.literal_eval(DEPOSITED))
    assert {PROVENANCE, 'europepmc_work_funders'} <= deposited
    lists = re.compile(r"""[({\[]\s*(?:['"][\w.-]+['"]\s*,\s*)+['"][\w.-]+['"]\s*,?\s*[)}\]]""")
    copies, drift = [], []
    for top in ('notebooks', 'scripts'):
        for p in (ROOT / top).rglob('*'):
            if p.suffix not in ('.sql', '.py', '.ipynb') or 'tests' in p.parts:
                continue
            text = p.read_text()
            if '_work_funders' not in text:
                continue
            if p.suffix == '.ipynb':
                text = '\n'.join(''.join(c['source']) for c in json.loads(text)['cells'] if c['cell_type'] == 'code')
            for literal in lists.findall(text):
                names = set(ast.literal_eval(literal))
                # The Crossref-only and reader-only lists each share three names. The input inventory is much larger.
                shared = len(names & deposited)
                if shared >= 4 and shared > len(names) / 2:
                    copies.append(p.relative_to(ROOT).as_posix())
                    if names != deposited:
                        drift.append((copies[-1], names ^ deposited))
    assert not drift, drift
    assert copies.count('notebooks/funders/FunderResolver.sql') == 2
    assert 'scripts/build_funder_resolver_notebook.py' in copies


def test_union_reads_the_leg_after_it_is_rebuilt():
    union = (ROOT / 'notebooks/awards/CreateFunderReportedWorkFunders.ipynb').read_text()
    assert f"UNION SELECT work_id, funder_id, '{PROVENANCE}'    FROM {LEG}" in union
    tasks = job()
    assert tasks['create_funder_reported_work_funders']['depends_on'] == [   # the links it reads for ANR and Hakai (#2014)
        {'task_key': 'create_funder_reported_links'}]
    assert tasks['create_funder_reported_work_funders']['run_if'] == 'ALL_DONE'   # a failure there never stops the union
    assert 'create_pubmed_work_funders' not in tasks   # one reader job per source (Casey, 1 Dec): PubMed is its own job
    pub = pubmed_job()   # PubMed Work Funders runs first: 23:00 UTC, the union at 23:30, Nightly Grants at 00:00
    assert [t['task_key'] for t in pub['tasks']] == ['create_pubmed_work_funders']
    assert pub['schedule']['quartz_cron_expression'] == '0 0 23 * * ?' and pub['schedule']['timezone_id'] == 'UTC'
    assert pub['email_notifications']['on_failure'] == ['rohan@openalex.org']


def test_shells_are_minted_as_europe_pmc_mints_them():
    def select(text):
        body = squash(text.split('FROM guarded e JOIN funders f ON f.funder_id = e.funder_id', 1)[0])
        return body[body.index('guarded AS ('):]
    epmc_view = EPMC.split('CREATE OR REPLACE TEMPORARY VIEW europepmc_work_funder_awards AS', 1)[1].split('# COMMAND', 1)[0]
    epmc_view = re.sub(r'^# MAGIC ?', '', epmc_view, flags=re.M)
    epmc_view = '\n'.join(l for l in epmc_view.splitlines() if not l.strip().startswith('--'))
    mine = code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_shells'))
    expected = select(epmc_view).replace("'europepmc_work_funders' AS provenance", f"'{PROVENANCE}' AS provenance")
    expected = expected.replace('CAST(NULL AS INT) AS start_year, CAST(NULL AS INT) AS end_year',
                                'CAST(NULL AS BIGINT) AS start_year, CAST(NULL AS BIGINT) AS end_year')
    assert select(mine) == expected
    erc = lambda t: squash(t[t.index("WHERE NOT (coalesce(f.display_name"):]).split(' -- ')[0].rstrip(';')
    assert erc(mine) == erc(epmc_view)


def test_shells_only_for_grants_no_award_carries():
    """A shell for a grant that is already an award takes its paper links in Nightly's election and twins it (check run,
    oxjob #2544): shells come only from pwf_shell_spellings, which drops spellings another source already carries."""
    shells = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_shells')))
    assert 'FROM pwf_shell_spellings' in shells and 'pwf_candidate' not in shells
    spellings = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_shell_spellings')))
    assert f"FROM {RAW} r WHERE r.provenance <> 'pubmed_work_funders'" in spellings
    assert "LEFT ANTI JOIN (SELECT DISTINCT funder_id, gkey FROM keys WHERE side = 'other') o ON o.funder_id = l.funder_id AND o.gkey = l.gkey" in spellings
    assert "LEFT ANTI JOIN (SELECT DISTINCT gkey FROM keys WHERE side = 'other' AND fam) f ON l.fam AND f.gkey = l.gkey" in spellings
    assert "LEFT ANTI JOIN (SELECT DISTINCT nkey FROM keys WHERE side = 'other' AND nkey IS NOT NULL) n ON n.nkey = l.nkey" in spellings
    assert 'PARTITION BY CASE WHEN fam THEN 0 ELSE funder_id END, gkey ORDER BY mentions DESC' in spellings
    assert 'PARTITION BY nkey ORDER BY mentions DESC' in spellings


def test_shell_keys_match_nightly():
    import sys
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    import nih_fold
    from stable_award_ids import generic_sql
    spellings = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_shell_spellings')))
    assert squash(generic_sql('funder_award_id')) + ' gkey' in spellings
    families = re.findall(r'IN \((4320332161(?:, \d+)+)\)', spellings)
    assert len(families) == 2 and all(tuple(int(x) for x in f.split(', ')) == nih_fold.NIH_FAMILY for f in families)


def test_nih_key_is_nightlys_nih_parent_key():
    """The institute + serial is Nightly's sharp key for the NIH parent (AwardNormKey.sql, funder 4320332161): its paper-side
    regex, else its registry regex, on the same upper-cased, dash- and space-normalized text."""
    spellings = code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_shell_spellings'))
    norm_key = (ROOT / 'notebooks/awards/AwardNormKey.sql').read_text()
    deposited, registry = r"'([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)'", r"'([A-Z]{2}\\d{6})'"
    assert f"WHEN funder_id = 4320332161 THEN (NULLIF(regexp_extract(_n, {registry}, 1), ''))" in norm_key
    assert f"WHEN funder_id = 4320332161 THEN (CASE WHEN NULLIF(regexp_extract(_n, {deposited}, 1), '') IS NOT NULL" in norm_key
    assert f"regexp_extract(n, {deposited}, 1) <> ''" in spellings and f"nullif(regexp_extract(n, {registry}, 1), '')" in spellings
    assert spellings.index(deposited) < spellings.index(registry) < spellings.index(r"'(?<![A-Z])([A-Z]{2}) ?-?(\\d{4})(?!\\d)'")
    assert "upper(trim(funder_award_id))" in spellings
    assert "' ?- ?', '-'), '[(.]', ' '), '  +', ' '), '(?<=[A-Z]{2})O(?=[0-9])', '0'), '(?<=[A-Z]{2}[ -]?[0-9]{1,3})[ -](?=[0-9])', '') n" in spellings

    def nkey(s):
        n = re.sub('  +', ' ', s.strip().upper())
        n = re.sub('  +', ' ', re.sub(r'[(.]', ' ', re.sub(r' ?- ?', '-', n)))
        n = re.sub(r'(?<=[A-Z]{2}[ -][0-9])[ -](?=[0-9])|(?<=[A-Z]{2}[ -][0-9]{2})[ -](?=[0-9])|(?<=[A-Z]{2}[ -][0-9]{3})[ -](?=[0-9])'
                   r'|(?<=[A-Z]{2}[0-9])[ -](?=[0-9])|(?<=[A-Z]{2}[0-9]{2})[ -](?=[0-9])|(?<=[A-Z]{2}[0-9]{3})[ -](?=[0-9])', '',
                   re.sub(r'(?<=[A-Z]{2})O(?=[0-9])', '0', n))   # Python lookbehind is fixed-width: the SQL's one pattern, spelled out
        m = re.search(r'([A-Z]{2}) ?-?(\d{5,6})(?!\d)', n)
        if m:
            return m.group(1) + m.group(2).rjust(6, '0')
        m = re.search(r'([A-Z]{2}\d{6})', n)
        if m:
            return m.group(1)
        m = re.search(r'(?<![A-Z])([A-Z]{2}) ?-?(\d{4})(?!\d)', n)   # 4-digit serial, after Nightly's two forms
        return m.group(1) + m.group(2).rjust(6, '0') if m else None
    cases = {'5p60am022125-08': 'AM022125', 'AM 22125.': 'AM022125', 'AM-22125': 'AM022125', 'CA 11051': 'CA011051',
             '5R01CA011051-14': 'CA011051', '5R01CA01105114': 'CA011051', 'R01 DK026190': 'DK026190', 'HL-06825': 'HL006825',
             '1-KO-4 HD-00634': 'HD000634', 'AM-19920-4': 'AM019920', 'NIAMDD AM 18370': 'AM018370', 'BNS 13464': 'NS013464',
             'L.L.GM-27256': 'GM027256', '5k04am00504-2': 'AM000504', 'am 26481-phy': 'AM026481', 'EY0597': 'EY000597',
             'ey00597': 'EY000597', 'GCRC RR 0065': 'RR000065', '5R01 AI 1450-08': 'AI001450', 'R01EY6645-02': 'EY006645',
             'BNS 1234': None, '2-T32-AMO7055': 'AM007055', '2G08-LM0-4419': 'LM004419', '1 RO1 AM - 22036': 'AM022036',
             'NICHD(10570)': 'HD010570', 'HL 305-72-01': 'HL030572', 'RR-00-287-12': 'RR000287', '5 ROI GM19.536-08': 'GM019536',
             'CA0-07175': 'CA007175', '5R01 AI 1450-08': 'AI001450', 'unknown': None, '12345': None}
    assert {s: nkey(s) for s in cases} == cases


def test_agency_is_named_by_the_shared_matcher():
    """No name ladder of its own (#2373): the matcher's final answer, unheld, and the numbers the resolver keeps for it."""
    body = code(SQL)
    for ladder in ('nih_funder_map', 'pwf_nih_map', 'pwf_registry_names', 'pwf_agency_funder', 'deleted_funders', 'alternate_titles'):
        assert ladder not in body, ladder
    cand = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW pwf_candidate')))
    assert ("FROM openalex.funders.funder_mentions m JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = m.mention_id "
            "WHERE m.source = 'pubmed' AND r.funder_id IS NOT NULL AND r.hold_reason IS NULL") in cand
    # NLM pairs each GrantID with its agency: every staged number of an answered mention, no cross-listing hold
    assert "staged AS (SELECT mention_id, award_id FROM openalex.funders.funder_mention_numbers WHERE source = 'pubmed')" in cand
    assert 'funder_mention_number_resolution' not in cand
    assert 'LEFT JOIN staged n ON n.mention_id = a.mention_id' in cand   # an agency with no grant keeps its funder link


def test_gates_run_before_any_write():
    for gate in ('PWF_REGEX_MODE', 'PWF_ANSWERS_STALE', 'PWF_NULL_KEY', 'PWF_FUNDER_NOT_LIVE', 'PWF_SHRINK_GUARD', 'PWF_GROWTH_CEILING', 'PWF_SHELL_CEILING'):
        assert SQL.index(gate) < SQL.index('MERGE INTO IDENTIFIER(pwf_leg)'), gate
    assert SQL.index('MERGE INTO IDENTIFIER(pwf_leg)') < SQL.index('MERGE INTO IDENTIFIER(pwf_raw)')


def test_regex_backslashes_are_double_escaped_and_no_dollar_parameters():
    for body in (code(SQL), code(STAGE)):
        assert not re.search(r'(?<!\\)\\(?!\\)', body.replace('\\\\', '')), 'a single backslash in SQL'
        assert not re.search(r'\$(\d|[A-Za-z_{])', body), 'a dollar parameter a job run would blank'
