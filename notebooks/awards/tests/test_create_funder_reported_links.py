"""CreateFunderReportedLinks: the papers funders list for their own grants -> funder_reported_links, one table for every source.

The contract tests run anywhere. The behaviour tests run the whole notebook, cell by cell, on fixture rows; its writes need
Delta, so they run on Databricks Connect only: set DATABRICKS_CONFIG_PROFILE and LINKS_TEST_SCHEMA (a scratch schema such
as openalex_dev.<you>, where they create and drop frl_test_matches and frl_test_links). Elsewhere they skip.
"""
import csv
import json
import os
import re
import zlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/CreateFunderReportedLinks.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
PIN = 'max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path))'
MATCHES, LINKS = 'openalex.awards.funder_reported_link_matches', 'openalex.awards.funder_reported_links'
REFMATCH = 'openalex.awards.funder_reported_refmatch_picks'
NEARTITLE = 'openalex.awards.funder_reported_neartitle_picks'   # MatchNearTitles.py's decisions (oxjob #2632)
OVERRIDES = 'openalex.awards.funder_reported_links_gate_overrides'   # a dated, per-source pass of shrink and growth
CORDIS_DELIVERABLES = 'openalex.repo.cordis_deliverables_parsed'   # EU project deliverables loaded as works (#2943)
MERGED = 'openalex.works.merged_work_ids'   # a refmatch pick merged away moves to its survivor   # the reference matcher's decisions (MatchListedOutputs.py)
HELPERS = ('openalex.awards._funder_reported_input_versions', 'openalex.awards._funder_reported_listed_ids',
           'openalex.awards._funder_reported_candidates')   # step 2's helper tables, in the order built (oxjob #3100)
SOURCES = ('nwopen', 'fwf_open_api', 'anr_opendata', 'kaken', 'hakai_publications', 'nsf_award_search')
CREDIT_CHECKED = (('nsf_award_search', 'nsf'), ('cordis', 'eu'), ('erc', 'eu'))   # (source, family): their identifier links must
# also agree with the paper's own credit, and not show a grant the work shows already (step 3)
OBJECTS = {  # the object each mapping reads: a prefix's newest *.parquet, or one object
    'nwopen': 's3://openalex-ingest/awards/nwopen/*.parquet',
    'fwf_open_api': 's3://openalex-ingest/awards/fwf_open_api/*.parquet',
    'anr_opendata': 's3://openalex-ingest/awards/anr/anr_work_links.parquet',
    'kaken': 's3://openalex-ingest/awards/kaken_api/*.parquet',
    'hakai_publications': 's3://openalex-ingest/awards/hakai/hakai_outputs.parquet',
    'nsf_award_search': 's3://openalex-ingest/awards/nsf_par/*.parquet',   # NSF's award-to-paper lists, apart from its grants feed (awards/nsf/)
}
# what step 3 reads to learn a paper's own credit: every funder leg except the funders' lists, and its parsed funding text
CREDIT_EVIDENCE = {'openalex.awards.crossref_work_funders', 'openalex.awards.datacite_work_funders', 'openalex.awards.europepmc_work_funders',
                   'openalex.awards.pubmed_work_funders', 'openalex.mid.work_funder', 'openalex.pdf.grobid_award_matches',
                   'openalex.awards.funder_reported_work_funders', 'openalex.pdf.grobid_funder_sections', 'openalex.funders.funders',
                   'openalex.awards.work_funding_links'}   # and the grants each work is served with (yesterday's Nightly Grants)
HAL, KAKEN_OLD = 'openalex.awards.hal_anr_work_links', 'openalex.awards.kaken_work_funders'
HAL_EU, HAL_LOCS = 's3://openalex-ingest/awards/hal_eu/*.parquet', 'openalex.works.location_work_ids'   # HAL EU links its text confirms (#2594)
HAL_SOURCES = ('cordis', 'erc')   # European project numbers a HAL deposit declares: grants under these provenances in raw
CORDIS_PUBS = 's3://openalex-ingest/awards/cordis_publications/*.parquet'   # the publications EU projects reported (#2951)
REPO_DECLARED = 'openalex.awards.repo_declared_links'   # grants repositories declare and the papers print: a frozen list (#3341)
REPO_SOURCES = ('aris_ecris', 'portal_fis_isciii', 'rscf')
COLUMNS = ['award_id', 'funder_id', 'output_key', 'doi', 'pmid', 'work_id', 'title', 'year', 'volume', 'first_page', 'output_type',
           'surnames', 'object']


def code(text):
    # comment lines out, then trailing ' -- ...' comments (no SQL string here holds ' -- ')
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def squash(s):
    return ' '.join(s.split())


def step2_sql():
    # oxjob #3100: step 2 is its helper tables and the statement that reads them, whose head has comment lines before WITH
    own = [c for c in CELLS if f'CREATE OR REPLACE TABLE {MATCHES} USING delta AS\nWITH' in code(c)]
    assert len(own) == 1, len(own)
    return squash(code('\n'.join([cell(f'CREATE OR REPLACE TABLE {h} AS') for h in HELPERS] + own)))


def rows_read(text):
    # oxjob #3100: the input-version guard reads each input's history, not its rows: not counted as a read of the table
    return re.sub(r"(?:UNION ALL )?SELECT '([\w.]+)'(?: AS tbl)?, max\(version\)(?: AS v)? FROM \(DESCRIBE HISTORY \1\)", '',
                  squash(text))


# ---------------------------------------------------------------- contract

def test_paths_shared_with_the_awards_job_match():
    with open(ROOT / 'notebooks/awards/sources.csv', newline='') as f:
        awards = {r['source']: r['s3_path'] for r in csv.DictReader(f)}
    assert set(SOURCES) - set(awards) == {'hakai_publications'}   # a source with grants is the provenance of its awards
    assert OBJECTS['nsf_award_search'] != awards['nsf_award_search'] + '*.parquet'   # NSF's paper lists are their own object, not its grants feed
    for s in ('nwopen', 'fwf_open_api'):   # one object for grants and outputs (ANR keeps its paper links apart)
        assert OBJECTS[s] == awards[s] + '*.parquet', s
    # kaken reads the API fetch (awards/kaken_api/); sources.csv says awards/kaken/ until the KAKEN grants feed's push moves it


def test_each_source_has_one_mapping_reading_its_path():
    union = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_listed')))
    for s in SOURCES:
        mapping = squash(code(cell(f'CREATE OR REPLACE TEMP VIEW {s}_listed AS')))
        assert re.findall(r"read_files\('([^']+)'", mapping) == [OBJECTS[s]], s
        if OBJECTS[s].endswith('/*.parquet'):   # a prefix: its newest object, the Awards job's pin
            assert f'WHERE _metadata.file_path = (SELECT {PIN} FROM objects)' in mapping, s
        assert f"SELECT '{s}'" in union and f'FROM {s}_listed' in union, s
    assert code(SQL).count('read_files(') == len(SOURCES) + 2   # and HAL's verified European links and CORDIS's publication
    # lists (#2951), each read once for cordis and erc


def test_reads_the_newest_object_like_the_awards_job():
    awards_job = (ROOT / 'notebooks/awards/CreateOrUpdateAwards.sql').read_text()
    for s in ('nwopen', 'fwf_open_api'):
        assert f"SELECT '{s}' AS source, {PIN} AS object\n FROM read_files('{OBJECTS[s]}'" in awards_job, s


def test_one_matching_path_with_no_per_source_code():
    shared = code(SQL.split('CREATE OR REPLACE TEMP VIEW link_listed', 1)[1].split('-- COMMAND ----------', 1)[1])   # after the union cell
    for s in SOURCES + HAL_SOURCES + REPO_SOURCES:
        assert s not in shared, s
    assert 'CASE source' not in code(SQL) and 'CASE l.source' not in code(SQL)


def test_tables_read_and_written():
    tables = set(re.findall(r'\bopenalex\.\w+\.\w+', code(SQL)))
    assert tables == {MATCHES, LINKS, REFMATCH, NEARTITLE, OVERRIDES, HAL, KAKEN_OLD, 'openalex.awards.openalex_awards_raw', 'openalex.works.openalex_works',
                      'openalex.works.location_work_match_keys', MERGED, HAL_LOCS, CORDIS_DELIVERABLES, REPO_DECLARED} | CREDIT_EVIDENCE | set(HELPERS), tables
    step3 = code(cell('DECLARE EXIT HANDLER FOR SQLEXCEPTION'))
    assert CREDIT_EVIDENCE == set(re.findall(r'\bopenalex\.\w+\.\w+', step3)) - {MATCHES, 'openalex.awards.openalex_awards_raw'}   # read there only
    assert code(SQL).count(f'FROM {HAL_LOCS}') == 2   # one view reads HAL, one CORDIS's deliverables (#2943); cordis and erc read both
    assert CORDIS_DELIVERABLES in cell('CREATE OR REPLACE TEMP VIEW cordis_deliverables_listed')
    assert HAL in cell('CREATE OR REPLACE TEMP VIEW anr_opendata_listed')
    assert KAKEN_OLD in cell('CREATE OR REPLACE TEMP VIEW kaken_listed')
    writes = re.findall(r'\b(CREATE TABLE IF NOT EXISTS|CREATE OR REPLACE TABLE|INSERT INTO|MERGE INTO|DELETE FROM|UPDATE)\s+(\w+\.\w+\.\w+)',
                        code(SQL))
    # the matches table holds what each source lists (read once), then those outputs with their candidates; one write to the links
    # (a third write of the matches table adds each link's credit columns: step 3); step 2 builds its helper tables first (#3100)
    assert writes == [('CREATE TABLE IF NOT EXISTS', LINKS), ('CREATE TABLE IF NOT EXISTS', OVERRIDES), ('CREATE TABLE IF NOT EXISTS', REFMATCH), ('CREATE TABLE IF NOT EXISTS', NEARTITLE), ('CREATE OR REPLACE TABLE', MATCHES),
                      *[('CREATE OR REPLACE TABLE', h) for h in HELPERS],
                      ('CREATE OR REPLACE TABLE', MATCHES), ('CREATE OR REPLACE TABLE', MATCHES), ('CREATE OR REPLACE TABLE', MATCHES), ('MERGE INTO', LINKS)], writes   # step 3 twice: its write and its handler's
    assert SQL.index(f'CREATE TABLE IF NOT EXISTS {LINKS}') < SQL.index('LINKS_REGEX_MODE')   # its readers always have their input
    assert SQL.index(f'CREATE TABLE IF NOT EXISTS {REFMATCH}') < SQL.index('LINKS_REGEX_MODE')
    # created if missing, then read by refmatch_picks (in the listed_ids helper and in step 2: #3100); only the matcher writes it
    assert rows_read(code(SQL)).count(REFMATCH) == 3
    assert SQL.index(f'CREATE TABLE IF NOT EXISTS {NEARTITLE}') < SQL.index('LINKS_REGEX_MODE')
    assert rows_read(code(SQL)).count(NEARTITLE) == 2   # created if missing, then read once (neartitle_picks); only MatchNearTitles writes it
    # one read for every source's candidates, and one for KAKEN's 8 Jul links (dropped on a paper with no DOI now, or a PMID's copy)
    assert rows_read(step2_sql()).count('openalex.works.openalex_works') == 1
    assert code(cell('CREATE OR REPLACE TEMP VIEW kaken_listed')).count('openalex.works.openalex_works') == 1
    assert rows_read(code(SQL)).count('openalex.works.openalex_works') == 2


def test_hal_sources_read_the_text_verified_links_once_and_only_grants_raw_holds():
    view = squash(code(cell('CREATE OR REPLACE TEMP VIEW hal_eu_listed AS')))
    assert re.findall(r"read_files\('([^']+)'", view) == [HAL_EU]
    assert f'WHERE _metadata.file_path = (SELECT {PIN} FROM objects)' in view   # the newest object, as every source
    assert f'FROM {HAL_LOCS}' in view and "native_id LIKE 'oai:HAL:%'" in view and 'work_id IS NOT NULL' in view
    assert "FROM openalex.awards.openalex_awards_raw WHERE provenance IN ('cordis', 'erc')" in view
    sources = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_sources AS')))
    union = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_listed')))
    for s in HAL_SOURCES:
        # the deposit names its work (as given); its text names the grant. A DOI the project listed must look like it (#2951)
        assert f"('{s}', 'work,doi', 'title_or_author')" in sources, s
        mapping = squash(code(cell(f'CREATE OR REPLACE TEMP VIEW {s}_listed AS')))
        assert f"FROM hal_eu_listed WHERE source = '{s}'" in mapping and 'surnames, object FROM' in mapping, s
        assert f"SELECT '{s}', * FROM {s}_listed" in union, s
        # refmatch (on for every source) takes any listed row with a title and an output type, ungraded: HAL rows carry the
        # deposit's work and neither, so a later edit cannot send them to the reference matcher by accident
        assert 'CAST(NULL AS STRING) AS title' in mapping and 'CAST(NULL AS STRING) AS output_type' in mapping, s
    assert 'hal_tei' not in SQL   # HAL's declared projects alone are not links (66/100 graded right, 25 Nov)


def test_cordis_publication_lists_link_by_doi_beside_the_other_branches_and_never_reach_the_matchers():
    view = squash(code(cell('CREATE OR REPLACE TEMP VIEW cordis_publications_listed AS')))
    assert re.findall(r"read_files\('([^']+)'", view) == [CORDIS_PUBS]
    assert f'WHERE _metadata.file_path = (SELECT {PIN} FROM objects)' in view   # the newest object, as every source
    assert 'AND doi IS NOT NULL' in view   # DOI links only
    assert "FROM openalex.awards.openalex_awards_raw WHERE provenance IN ('cordis', 'erc')" in view   # grants raw holds
    for s in HAL_SOURCES:
        mapping = squash(code(cell(f'CREATE OR REPLACE TEMP VIEW {s}_listed AS')))
        # its own branch beside HAL's (#2594) and the deliverables' (#2943), not instead of them
        for branch in ('hal_eu_listed', 'cordis_deliverables_listed', 'cordis_publications_listed'):
            assert f"FROM {branch} WHERE source = '{s}'" in mapping, (s, branch)
        # the listed title and author words for the title_or_author check; no output type, so the reference matcher and the
        # near-title matcher (they take only outputs with one) never see these rows
        assert ('title, CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), surnames, object '
                f"FROM cordis_publications_listed WHERE source = '{s}'") in mapping, s
    step2 = step2_sql()
    # under title_or_author a work link (HAL, the deliverables) is taken as given: the list names the work, nothing to compare
    assert "ELSE x.check = 'none' OR x.tier = 'work' OR coalesce(CASE x.tier" in step2


def test_repository_declared_grants_read_one_object_and_take_the_records_work_as_given():
    view = squash(code(cell('CREATE OR REPLACE TEMP VIEW repo_declared_listed AS')))
    assert 'read_files(' not in view and f'FROM {REPO_DECLARED} d' in view and code(SQL).count(REPO_DECLARED) == 1   # read once, never written
    assert "FROM openalex.awards.openalex_awards_raw WHERE provenance IN ('aris_ecris', 'portal_fis_isciii', 'rscf')" in view
    assert 'JOIN awards a ON a.source = d.source AND a.award_id = d.award_id' in view   # raw holds the grant under that source
    sources = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_sources AS')))
    union = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_listed')))
    checked = squash(code(cell('CREATE OR REPLACE TEMP VIEW credit_checked_sources AS')))
    for s in REPO_SOURCES:
        # the record names the paper, its text prints the grant (graded blind, 23 Dec): a work link, as given, never credit-checked
        assert f"('{s}', 'work', 'none')" in sources and f"'{s}'" not in checked, s
        mapping = squash(code(cell(f'CREATE OR REPLACE TEMP VIEW {s}_listed AS')))
        assert f"FROM repo_declared_listed WHERE source = '{s}'" in mapping and 'surnames, object FROM' in mapping, s
        assert 'CAST(NULL AS STRING) AS title' in mapping and 'CAST(NULL AS STRING) AS output_type' in mapping, s   # never refmatch's
        assert f"SELECT '{s}', * FROM {s}_listed" in union, s
    # Nightly reads them from the links table only, never through the additive union, so a link dropped here stops being served
    assert not any(s in (ROOT / 'notebooks/awards/CreateFunderReportedWorkFunders.ipynb').read_text() for s in REPO_SOURCES)


def test_gates_are_frozen_before_the_one_merge_and_the_run_fails_after_it():
    order = ['LINKS_REGEX_MODE', f'CREATE OR REPLACE TABLE {MATCHES}', 'SET VAR link_results', 'SELECT inline(session.link_results)',
             f'MERGE INTO {LINKS}', "raise_error('LINKS_GATES"]
    assert [SQL.index(x) for x in order] == sorted(SQL.index(x) for x in order)
    gates = squash(code(cell('SET VAR link_results')))
    for rule in ("WHEN listed = 0 OR award_ids_in_raw < 0.99 * award_ids THEN 'kept: coverage'",
                 "WHEN links < 0.95 * links_now THEN 'kept: shrink'",
                 "WHEN links_now > 0 AND links > 1.25 * links_now THEN 'kept: growth'"):
        assert rule in gates, rule
    merge = squash(code(cell(f'MERGE INTO {LINKS}')))
    assert "WHEN NOT MATCHED BY SOURCE AND NOT exists(session.link_results, r -> r.source = t.source AND r.state <> 'written') THEN DELETE" in merge


def test_an_override_row_passes_shrink_and_growth_for_one_source_on_one_day():
    gates = squash(code(cell('SET VAR link_results')))
    assert gates.index('WHEN overridden THEN') > gates.index("THEN 'kept: coverage'")   # coverage is never overridden
    assert gates.index('WHEN overridden THEN') < gates.index("THEN 'kept: shrink'") < gates.index("THEN 'kept: growth'")
    assert ('SELECT DISTINCT source FROM ' + OVERRIDES + ' WHERE run_date = current_date()') in gates   # that day only


def test_refmatch_is_a_last_tier_that_needs_the_title_guard():
    sources = re.findall(r"\('(\w+)', '([a-z,]+)', '(\w+)'\)", cell('CREATE OR REPLACE TEMP VIEW link_sources'))
    tiers = {s: t.split(',') for s, t, _ in sources}
    assert not any('refmatch' in t for t in tiers.values())   # one setting, not a per-source list: on for every source,
    step2 = step2_sql()
    # after every identifier tier; only a source's neartitle (oxjob #2632) comes after it. Both CTEs below are in the
    # listed_ids helper and again in step 2's own statement (#3100): each copy must hold the rule
    assert step2.count("concat(filter(split(s.tiers, ','), t -> t <> 'neartitle'), array('refmatch'), "
                       "filter(split(s.tiers, ','), t -> t = 'neartitle')) AS tiers") == 2
    assert step2.count('refmatch_picks AS ( SELECT p.source, p.listed_key, p.guard_key, coalesce(m.winner_work_id, p.work_id) AS work_id, p.score '
                       'FROM (SELECT * FROM ' + REFMATCH + ' WHERE linked QUALIFY row_number() OVER (PARTITION BY source, listed_key ORDER BY '
                       'decided_at DESC) = 1) p LEFT JOIN (SELECT loser_work_id, max(winner_work_id) AS winner_work_id FROM ' + MERGED
                       + ' GROUP BY 1) m ON m.loser_work_id = p.work_id )') == 2
    # a pick is keyed by the output as listed (title and surnames; FWF renumbers its output ids), and accepted only when the
    # work's title is the listed one (the guard)
    assert 'JOIN refmatch_picks p ON p.source = l.source AND p.listed_key = listed_key(l.title, l.surnames)' in step2
    key = squash(code(cell('CREATE OR REPLACE TEMPORARY FUNCTION listed_key')))
    assert key == ("CREATE OR REPLACE TEMPORARY FUNCTION listed_key(title STRING, surnames ARRAY<STRING>) RETURNS STRING RETURN "
                   "concat_ws('|', match_text(title), match_text(array_join(array_sort(array_distinct(transform(coalesce(surnames, array()), "
                   "x -> lower(x)))), ' ')));")
    assert 'coalesce(cjk_key(d.title_key) = cjk_key(p.guard_key), false) AS refmatch_title_equal' in step2   # either width, both sides
    assert ('size(coalesce(l.surnames, array())) > 0 OR l.year IS NULL OR d.year IS NULL OR abs(d.year - l.year) <= 1 '
            'AS refmatch_year_ok') in step2   # a title-only pick (no surnames) also needs the year
    assert "THEN x.refmatch_title_equal AND x.refmatch_year_ok" in step2
    assert 'coalesce(abs(d.year - l.year) <= 1 OR d.volume = l.volume OR d.first_page = l.first_page, false) AS year_or_numbers_agree' in step2   # a year apart
    assert ("coalesce(l.output_type = 'book' AND d.type IN ('dissertation', 'book-chapter') AND size(coalesce(l.surnames, array())) = 0, "
            "false) AS authorless_book_held") in step2   # one rule, read by refmatch and neartitle
    assert ("x.work_id IS NOT NULL AND x.funder_id IS NOT NULL AND CASE WHEN x.tier = 'refmatch' THEN x.refmatch_title_equal AND x.refmatch_year_ok "
            "AND NOT coalesce(array_contains(r.held_work_types, x.work_type) AND x.output_type IN ('article', 'book', 'thesis'), false) "
            "AND NOT x.authorless_book_held "
            "WHEN x.tier = 'neartitle' THEN NOT coalesce(array_contains(r.held_work_types, x.work_type), false) "
            "AND (size(coalesce(x.surnames, array())) = 0 OR x.author_on_work) AND NOT x.authorless_book_held "
            "ELSE x.check = 'none' OR x.tier = 'work' OR coalesce(CASE x.tier") in step2   # the title tier's held records; never NULL
    assert ("AND NOT (array_contains(r.held_work_types, x.work_type) AND coalesce(x.output_type IN ('article', 'book', 'thesis'), "
            "false))") in step2   # the title tier's own rule, unchanged
    # FWF marks its publications, the only outputs the matcher decides
    fwf = squash(code(cell('CREATE OR REPLACE TEMP VIEW fwf_open_api_listed AS')))
    assert "CASE WHEN o.category = 'publications' THEN CASE o.type WHEN 'Journal Article' THEN 'article' WHEN 'Preprint' THEN 'article'" in fwf


def test_neartitle_is_after_refmatch_for_a_source_that_sets_it_and_reads_one_pick_per_title_and_year():
    sources = re.findall(r"\('(\w+)', '([a-z,]+)', '(\w+)'\)", cell('CREATE OR REPLACE TEMP VIEW link_sources'))
    assert [s for s, t, _ in sources if 'neartitle' in t.split(',')] == ['nwopen', 'fwf_open_api', 'kaken']
    assert all(t.split(',')[-1] == 'neartitle' for s, t, _ in sources if 'neartitle' in t)   # a source's last listed tier
    step2 = step2_sql()
    assert ('neartitle_picks AS ( SELECT p.source, p.title_key, p.year, coalesce(m.winner_work_id, p.work_id) AS work_id '
            "FROM (SELECT * FROM " + NEARTITLE + " WHERE status = 'linked' QUALIFY row_number() OVER (PARTITION BY source, "
            'title_key, year ORDER BY decided_at DESC) = 1) p LEFT JOIN (SELECT loser_work_id, max(winner_work_id) AS '
            'winner_work_id FROM ' + MERGED + ' GROUP BY 1) m ON m.loser_work_id = p.work_id )') in step2
    assert ("JOIN neartitle_picks p ON p.source = l.source AND p.title_key = l.title_key AND p.year <=> l.year "
            "WHERE array_contains(l.tiers, 'neartitle')") in step2
    # the notebook that writes the picks reads its sources and cjk_key from here (one place each)
    nt = (ROOT / 'notebooks/awards/MatchNearTitles.py').read_text()
    assert "open(os.path.join(os.getcwd(), 'CreateFunderReportedLinks.sql')" in nt and "if 'neartitle' in t.split(',')" in nt
    assert 'CREATE OR REPLACE TEMPORARY FUNCTION cjk_key' in nt and 'def cjk_key' not in nt
    assert "AND NOT (m.output_type = 'book' AND size(coalesce(m.surnames, array())) = 0)" in nt   # books listed without authors: not graded
    assert "ORDER BY source = 'kaken', xxhash64(source, title_key, year) LIMIT {max_per_run}" in nt and "('max_per_run', '150000')" in nt
    assert "HAVING count(DISTINCT k.id) > {max_same_title}" in nt and "('max_same_title', '50')" in nt   # generic titles, as the matcher
    job = (ROOT / 'jobs/funder_reported_work_funders.yaml').read_text()
    task = job.split('- task_key: match_near_titles', 1)[1].split('\n        - task_key:', 1)[0]   # to the next task
    assert 'notebook_path: notebooks/awards/MatchNearTitles' in task and '- task_key: match_listed_outputs' in task   # its no_candidates first
    # only outputs the reference matcher found no same-title work for: a pick it judged is never second-guessed
    assert ("QUALIFY row_number() OVER (PARTITION BY source, listed_key ORDER BY decided_at DESC) = 1 AND status = 'no_candidates') r\n"
            "  ON r.source = m.source AND r.listed_key = listed_key(m.title, m.surnames)") in nt
    assert 'run_if: ALL_DONE' in task   # a failure here never stops the links task


def test_match_text_is_location_work_match_keys_nt():
    keys = squash((ROOT / 'notebooks/location_matching/sql/keys.sql').read_text())
    nt = re.search(r"trim\(regexp_replace\(lower\(translate\(regexp_replace\(coalesce\(title, ''\).*?' '\)\) AS nt", keys).group(0)[:-len(' AS nt')]
    fn = squash(code(cell('CREATE OR REPLACE TEMPORARY FUNCTION match_text')))
    assert fn == f"CREATE OR REPLACE TEMPORARY FUNCTION match_text(s STRING) RETURNS STRING RETURN nullif({nt.replace('coalesce(title', 'coalesce(s')}, '');"
    cjk = re.search(r'CREATE OR REPLACE TEMPORARY FUNCTION cjk_key\(.*?;', SQL, re.S).group(0)
    assert code(SQL.replace(cjk, '')).count('translate(') == 1   # titles and names are folded only there (cjk_key: widths)


def test_one_statement_per_cell_double_escaped_regex_and_no_semicolon_in_strings():
    body = code(SQL)
    assert not re.search(r'(?<!\\)\\(?!\\)', body.replace('\\\\', '')), 'a single backslash in SQL'
    for literal in re.findall(r"'((?:[^']|'')*)'", body):
        assert ';' not in literal, literal   # statement splitters cut on ';'
    for c in CELLS:
        body = code(c).strip().rstrip(';')
        if body.startswith('BEGIN'):   # a compound statement is the only statement in its cell, and ends it
            assert body.endswith('END') and c is cell('DECLARE EXIT HANDLER FOR SQLEXCEPTION'), c[:80]
        else:
            assert body.count(';') == 0, c[:80]


def test_the_daily_job_runs_it_next_to_the_union():
    job = (ROOT / 'jobs/funder_reported_work_funders.yaml').read_text()
    task = job.split('- task_key: create_funder_reported_links', 1)[1].split('git_source:', 1)[0]
    assert 'notebook_path: notebooks/awards/CreateFunderReportedLinks' in task
    assert 'source: GIT' in task and 'warehouse_id: 3996dc0a9b183ce3' in task
    assert 'timeout_seconds: 3600' in task
    assert '      email_notifications:\n        on_failure:\n          - rohan@openalex.org' in job   # one job-level failure email
    assert 'quartz_cron_expression: 0 30 23 * * ?' in job   # 23:30 UTC, before Nightly Grants (00:00)


# ---------------------------------------------------------------- behaviour: the whole notebook on fixture rows

@pytest.fixture(scope='module')
def spark():
    if not (os.environ.get('DATABRICKS_CONFIG_PROFILE') and os.environ.get('LINKS_TEST_SCHEMA')):
        pytest.skip('needs Databricks Connect and a scratch schema (DATABRICKS_CONFIG_PROFILE, LINKS_TEST_SCHEMA)')
    dc = pytest.importorskip('databricks.connect')
    s = dc.DatabricksSession.builder.profile(os.environ['DATABRICKS_CONFIG_PROFILE']).serverless(True).getOrCreate()
    yield s
    for t in (T_MATCHES, T_LINKS, T_REFMATCH, T_OVERRIDES, T_NEARTITLE, *T_HELPERS.values()):
        s.sql(f'DROP TABLE IF EXISTS {t}')


SCHEMA = os.environ.get('LINKS_TEST_SCHEMA', 'scratch')
T_MATCHES, T_LINKS, T_REFMATCH = f'{SCHEMA}.frl_test_matches', f'{SCHEMA}.frl_test_links', f'{SCHEMA}.frl_test_refmatch'
T_OVERRIDES = f'{SCHEMA}.frl_test_overrides'   # never the production table
T_NEARTITLE = f'{SCHEMA}.frl_test_neartitle'
T_HELPERS = {h: f'{SCHEMA}.frl_test' + h.split('_funder_reported', 1)[1] for h in HELPERS}   # step 2's helper tables (#3100), never prod
NWO_F, FWF_F, ANR_F, KAKEN_F, HAKAI_F = 4320321800, 4320321181, 4320320883, 4320334764, 4320334031
T = lambda k: f'{k} of the colloidal glass transition in long range systems'
ART, BOOK, PATENT, OTHER = 'Wetenschappelijk artikel', 'Boek', 'Octrooi', 'Overige Output'


def nwo(ptype, title, year, authors, url=None, volume=None, start=None):
    p = {'type': ptype, 'title': title, 'year': year, 'authors': [{'last_name': a, 'initials': 'X'} for a in authors]}
    p.update({k: v for k, v in (('url_open_access', url), ('edition', volume), ('start', start)) if v})
    return p


def fwf(oid, title, doi=None, pmid=None, surnames=('Heid',), category='publications', type='Journal Article'):
    return dict(output_id=oid, category=category, type=type, doi=doi, pmid=pmid, title=title, surnames=list(surnames))


NWO = {'P1': [nwo(ART, T('A study'), 2020, ['Linden'], url='https://doi.org/10.1000/ ABC.1'),                    # 0 DOI, salvaged
              nwo(ART, T('Unrelated'), 2020, ['Linden'], url='https://doi.org/10.1000/xyz.2'),                   # 1 DOI, another item
              nwo(ART, T('Crystal growth'), 2019, ['van der Linden']),                                           # 2 title, same year
              nwo(ART, T('Shear melting'), 2019, ['Linden']),                                                    # 3 title, year apart: kept
              nwo(ART, T('Hopping'), 2019, ['Linden'], volume='12', start='345'),                                # 4 year apart, page
              nwo(ART, T('Light scattering data'), 2018, ['Linden']),                                            # 5 a dataset record
              nwo(ART, T('Rheology'), 2017, ['Linden']),                                                         # 6 two same-title works
              nwo(PATENT, T('Crystal growth'), 2019, ['Linden']),                                                # 7 patents: no row
              nwo(ART, 'Short note', 2019, ['Linden']),                                                          # 8 too short
              nwo(ART, T('Sedimentation'), 2020, ['Linden'], url='https://dx.doi.org/10.1000/dup%281%29/full?via=x'),  # 9 shared DOI
              nwo(BOOK, T('Unrelated'), 2020, ['Linden'], url='https://doi.org/10.1000/xyz.2'),                  # 10 DOI decides
              nwo(OTHER, T('Survey data'), 2018, ['Linden']),                                                    # 11 untyped output
              nwo(ART, T('Inverted names'), 2016, ['Linden'])]}                                                  # 12 'Linden, M.'
NWO_OLD = {'P1': [nwo(ART, 'An old listing from last week of the glass transition', 2010, ['Linden'])]}
FWF = {'F1': [fwf('o-1', T('Charge transfer'), doi='10.1000/f.1'),                       # DOI, same title
              fwf('o-2', 'Ein deutscher Titel', pmid='333'),                             # PMID, other title, author on it
              fwf('o-3', 'Ein Konsortium', doi='10.1000/big.7'),                         # 101 authors: the title decides
              fwf('o-4', 'Anderer Titel', doi='10.1000/tm.8', surnames=('Thomas',)),     # a given name on the work, not a last name
              fwf('o-5', T('Diffusion'), doi='10.1000/b.5', pmid='555'),                 # the DOI's work is another item: PMID not tried
              fwf('o-6', T('Glass relaxation')),                                         # refmatch: the latest pick, the work's title is it
              fwf('o-7', T('Aging dynamics')),                                           # refmatch: the pick's title is another one
              fwf('o-8', T('Yielding')),                                                 # decided under an older title: not used
              fwf('o-9', T('Charge transfer'), doi='10.1000/f.1'),                       # a DOI and a pick: the DOI decides
              fwf('o-10', T('Nucleation') + '; In: A handbook of soft matter', type='Book Chapter'),   # a chapter: "; In:" cut
              fwf('o-11', T('Creep')),                                                   # in the reader's band, not linked: not used
              fwf('o-12', T('Glass relaxation'), category='science communication', type='A talk or presentation'),  # not a publication
              fwf('o-13', T('Glass relaxation')),                                        # o-6 renumbered: the same pick
              fwf('o-14', T('Gelation'), surnames=('Other',)),                          # a pick for another author list: not used
              fwf('o-15', T('Femtoscopy'), type='Preprint'),                             # a paper listed, the pick is a dataset: held
              fwf('o-16', T('Shear banding'), type='Conference Proceeding Abstract'),   # an abstract listed, an abstract record: kept
              fwf('o-17', T('Sol-gel transition'), surnames=('HEID',)),                 # the pick merged away: its survivor; case-blind key
              fwf('o-18', T('Thesis book'), type='Book'),                                # a book with its authors, a dissertation record: kept
              fwf('o-19', T('Viscous creep')),                                           # a near title, FWF's author on the work: kept
              fwf('o-20', T('Viscous flow'))]}                                           # a near title, no listed author on the work
ANR = ([('10.2000/a.1', ['ANR-2', 'ANR-1']),                # two grants: award_ids sorted
        ('10.2000/shared', ['ANR-1']),                      # a DOI two works hold: both linked
        ('10.2000/c.3', ['ANR-X']),                         # not an award in raw: not linked
        (' 10.2000/D.4 ', ['ANR-1']),                       # spaces and capitals around the DOI
        ('https://doi.org/10.2000/e.5', ['ANR-2'])]         # the DOI as a resolver URL
       + [(f'10.2000/none.{k}', [f'ANR-K{k}']) for k in range(120)])   # grants with unindexed papers: 122 of 123 grants are awards
BOOK, THESIS_BOOK = 'A history of the rice trade in early modern Osaka', 'Climate policy changes in Germany and Japan'
CHAPTER_BOOK = 'Feedback related negativity and its clinical implications'
NT_KAKEN, NT_HELD = 'Myo-inositol transport in the developing rat kidney cortex', 'Sediment cores from the Ariake Sea tidal flats'
JA_FULL, JA_HALF = '小学校社会科指導法に関する遠隔学修教材の作成（２）', '小学校社会科指導法に関する遠隔学修教材の作成 (2)'
KAKEN = {'K1': [{'type': 'journal_article', 'doi': '10.3000/k.1'}, {'type': 'presentation', 'title': 'A talk'},
                {'type': 'journal_article', 'title': JA_FULL, 'year': '2023'},    # its pick's work keys the title half-width
                {'type': 'journal_article', 'title': JA_FULL, 'year': '2015'},   # the same title, another year: not that paper
                {'type': 'book', 'title': BOOK, 'year': '2019'},                  # a book: its pick is the book record
                {'type': 'book', 'title': THESIS_BOOK, 'year': '2018'},           # a book whose pick is its author's thesis: held
                {'type': 'book', 'title': CHAPTER_BOOK, 'year': '2016'},          # a book whose pick is a same-title chapter: held
                {'type': 'journal_article', 'title': NT_KAKEN, 'year': '2022'},   # a near title: the work has a typo
                {'type': 'journal_article', 'title': NT_HELD, 'year': '2022'}]}   # a near title whose work is a dataset: held
KAKEN_LEGACY = [(301, KAKEN_F, ['K1']),          # also in the API's list: one link
                (302, KAKEN_F, ['K1']),          # the paper still has a DOI: kept
                (303, KAKEN_F, ['K1']),          # the paper is in OpenAlex with no DOI now: dropped
                (304, KAKEN_F, ['K1']),          # merged away or gone: kept as named (Nightly moves it to the survivor)
                (305, KAKEN_F, ['K1']),          # an old work whose id is 306's PMID, a copy of 306's row: dropped (#2875)
                (306, KAKEN_F, ['K1']),          # the paper whose PMID is 305: kept
                (308, KAKEN_F, ['K1'])]          # its id is 309's PMID, but 309 has no 8 Jul row: kept
HAKAI = ['https://doi.org/10.4000/h.1', 'https://doi.org/10.4000/unindexed']
EC_F, ERC_F = 4320320300, 4320338335
ARIS_F, ISCIII_F, RSCF_F = 4320322554, 4320334923, 4320324099
NSF_F, NSF_DIVISION_F = 4320306076, 4320337380   # NSF; its Division of Mathematical Sciences
G, SIBLING, OTHER_GRANT = '1234567', '2222222', '7654321'   # the listed NSF award, its collaborative sibling, another NSF award
J = lambda k: f'Jamming {k} of the colloidal glass transition in long range systems'
NSF_ROWS = [  # award_id, output_key, doi, title, year, volume, pages, surnames: what step 3 keeps is decided by the paper's own credit
    (G, 'n-1', '10.5000/n.1', J('one'), 2021, None, None, ['Linden']),     # a deposit names the grant, as 'DMS-1234567'
    (G, 'n-2', '10.5000/n.2', J('two'), 2021, None, None, ['Linden']),     # a deposit credits NSF and names no number
    (G, 'n-3', '10.5000/n.3', J('three'), 2021, None, None, ['Linden']),   # the paper names another NSF grant only: dropped
    (G, 'n-4', '10.5000/n.4', J('four'), 2021, None, None, ['Linden']),    # no funding evidence at all: dropped
    (G, 'n-5', '10.5000/n.5', J('five'), 2021, None, None, ['Linden']),    # names the collaborative sibling
    (G, 'n-6', '10.5000/n.6', J('six'), 2021, None, None, ['Linden']),     # only its parsed funding text names the grant
    (G, 'n-7', '10.5000/n.7', J('seven'), 2021, None, None, ['Linden']),   # the text has the digits but credits China's NSFC: dropped
    (G, 'n-8', '10.5000/n.8', J('eight'), 2021, None, None, ['Linden']),   # credits an NSF division, no number
    (G, 'n-9', None, J('nine'), 2021, None, None, ['Linden']),             # no DOI: not linked, though work 609 has that title and names the grant
    (G, 'n-10', '10.5000/n.10', J('eleven'), 2021, None, None, ['Linden']),  # another NSF grant, deposited as 'PHY-76-54321': dropped
    (G, 'n-11', '10.5000/n.11', J('thirteen'), 2021, None, None, ['Linden']),
    (G, 'n-12', '10.5000/n.12', J('fourteen'), 2021, None, None, ['Linden']),
    (G, 'n-13', '10.5000/n.13', J('fifteen'), 2021, None, None, ['Linden'])]   # names the grant; shown through a copy only: held  # NSF credited; its text has another funder's digits, no award of ours: kept  # an NSF number that is not one of this source's awards: dropped
RAW_TITLES = {G: 'Collaborative Research: Glass dynamics, far from equilibrium', SIBLING: 'CAREER: Collaborative Research: Glass dynamics far from equilibrium',
              OTHER_GRANT: 'Another project altogether'}
LEG_ROWS = [(601, NSF_F, ['DMS-1234567']), (602, NSF_F, []), (612, NSF_F, []),
            (608, NSF_DIVISION_F, []), (609, NSF_F, [G]), (610, NSF_F, ['PHY-76-54321']), (611, NSF_F, ['DMS-9999999', 'HRD-12345']),
            (604, NWO_F, ['1234567'])]            # another funder's credit, even with the same digits, is not NSF's
SECTION_ROWS = [(606, 'We thank the National Science Foundation (grant DMS-1234567).', None),
                (607, None, 'Supported by the National Natural Science Foundation of China (1234567).'),
                (612, None, 'Supported by the NSF and by the U.S. Department of Energy under DE-SC0012704.')]
FUNDER_ROWS = [(NSF_F, None), (NSF_DIVISION_F, None), (NWO_F, None), (EC_F, None), (ERC_F, None), (4320332999, None)]   # the last: Horizon 2020
EU_LEG_ROWS = [(701, EC_F, ['CLOVER (231940)']),   # the deposit names the listed grant inside a longer string
               (702, ERC_F, []),                   # credits the ERC, names no number
               (704, EC_F, ['231940']),            # names it, but the work is served it only through a copy (SERVED): held
               (705, EC_F, ['633053']),            # another EU grant only: dropped
               (613, NSF_DIVISION_F, ['DMS-1234567'])]   # NSF: names the grant, shown through a copy only: held
COPIES = [('CLOVER (231940)', 'crossref_work_funders', EC_F), ('DMS-1234567', 'crossref_work_funders', NSF_DIVISION_F),
          ('231940', 'crossref_work', 4320332999)]   # paper-side records of the same grants that no fold has merged
SERVED = [(701, '231940', 'cordis'), (701, 'CLOVER (231940)', 'crossref_work_funders'),   # its own record too: shows once already
          (704, '231940', 'crossref_work'), (613, 'DMS-1234567', 'crossref_work_funders'),
          (601, G, 'nsf_award_search'), (601, 'DMS-1234567', 'crossref_work_funders')]     # (work_id, funder_award_id, provenance)
rid = lambda award, provenance: zlib.crc32(f'{award}|{provenance}'.encode())   # an award record's id, stable whatever raw is passed


REPO_ROWS = [  # source, award_id, work_id, endpoint_id, native_id, as #3341's object.sql writes them
    ('aris_ecris', 'J1-1234', 801, 'ep-um', 'oai:dk.um.si:1'),
    ('aris_ecris', 'J1-1234', 802, 'ep-um', 'oai:dk.um.si:2'),                   # a second paper of the grant
    ('portal_fis_isciii', 'PI19/00001', 803, 'ep-isciii', 'oai:repisalud.isciii.es:3'),
    ('rscf', '19-42-06303', 804, 'ep-rsf', None),                               # no OAI id kept: still its work
    ('rscf', 'PI19/00001', 805, 'ep-rsf', 'oai:x:5'),                           # ISCIII's number under RSF: not listed
    ('rscf', '99-99-99999', 806, 'ep-rsf', 'oai:x:6')]                          # not an award in raw: not listed
HAL_EU_ROWS = [  # hal_id, grant_number, object (file name), as hal_eu_links_to_s3.py writes them
    ('hal-e1', '231940', 'hal_eu_links_2026-11-25.parquet'),     # FP7: cordis
    ('hal-e2', '340770', 'hal_eu_links_2026-11-25.parquet'),     # an ERC grant
    ('hal-e4', '999999', 'hal_eu_links_2026-11-25.parquet'),     # not an award in raw: not listed, so no coverage loss
    ('hal-e5', '340770', 'hal_eu_links_2026-11-25.parquet'),     # no OpenAlex work holds this deposit: not linked
    ('hal-e8', '231940', 'hal_eu_links_2026-11-25.parquet'),     # its only pin has no work yet: not linked
    ('hal-e2', 'ERC-340770', 'hal_eu_links_2026-11-25.parquet'),  # not a grant agreement number: not read
    ('hal-e9', '231940', 'hal_eu_links_2026-11-18.parquet')]     # an older object only: not read
CORDIS_PUB_ROWS = [  # output_key, project_id, doi, title, authors, object (file name), as cordis_publications_to_s3.py writes them
    ('231940_1_PUBLI', '231940', '10.6000/c.1', 'Robots that learn to grasp', 'Doe, J., Roe, R.', 'cordis_publications_2026-12-07.parquet'),
    ('231940_7_PUBLI', '231940', '10.6000/c.1', 'Robots that learn to grasp', 'J. Doe', 'cordis_publications_2026-12-07.parquet'),   # listed twice: one link
    ('340770_2_PUBLI', '340770', '10.6000/c.2', 'Protein folding at scale', 'Anna Smith; Bo Li', 'cordis_publications_2026-12-07.parquet'),
    ('231940_3_PUBLI', '231940', '10.6000/c.3', 'Robots that walk on ice', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('999999_4_PUBLI', '999999', '10.6000/c.1', 'Robots that learn to grasp', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('231940_5_PUBLI', '231940', None, 'A paper with no DOI listed', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('340770_8_PUBLI', '340770', '10.6000/c.404', 'Not in OpenAlex', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('231940_6_PUBLI', '231940', '10.6000/c.6', 'Listed in an older object only', 'Doe, J.', 'cordis_publications_2026-11-05.parquet'),
    ('231940_9_PUBLI', '231940', '10.6000/c.4', 'Robots that learn to swim', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('231940_10_PUBLI', '231940', '10.6000/c.5', 'Robots that learn to fly', 'Doe, J.', 'cordis_publications_2026-12-07.parquet'),
    ('340770_11_PUBLI', '340770', '10.6000/c.7', 'Protein folding in silence', 'Anna Smith', 'cordis_publications_2026-12-07.parquet')]
HAL_LOC_ROWS = [('oai:HAL:hal-e1v2', 'repo', 501), ('oai:HAL:hal-e1v1', 'repo_backfill', 501),   # two versions, one work: one link
                ('oai:HAL:hal-e2v1', 'repo', 502), ('oai:HAL:hal-e4v1', 'repo', 504), ('oai:HAL:hal-e9v1', 'repo', 509),
                ('oai:HAL:hal-e8v1', 'repo', None),               # a pin with no work yet: never read
                ('oai:arXiv.org:hal-e5v1', 'repo', 505)]          # another repository's id: not HAL's
HAL_ROWS = [(205, ANR_F, 'ANR-1', 'hal-01'),       # a work with no DOI, named by HAL
            (99999, ANR_F, 'ANR-2', 'hal-02'),     # a work OpenAlex has merged away: passed through as named
            (201, ANR_F, 'ANR-1', 'hal-03')]       # the link the DOI also gives: one link
WORKS = [  # id, doi, pmid, type, title, year, volume, first page, author names
    (1, '10.1000/abc.1', None, 'article', T('A study'), 2020, None, None, ['M. Linden']),
    (2, '10.1000/xyz.2', None, 'article', 'Something else entirely', 2020, None, None, ['Q. Other']),
    (3, None, None, 'article', T('Crystal growth'), 2019, None, None, ['Marjolein van der Linden']),
    (4, None, None, 'preprint', T('Shear melting'), 2018, None, None, ['M. Linden']),
    (5, '10.1000/p.5', None, 'article', T('Hopping'), 2020, '12', '345-350', ['M. Linden']),
    (6, '10.1000/d.6', None, 'dataset', T('Light scattering data'), 2018, None, None, ['M. Linden']),
    (66, None, None, 'dataset', T('Survey data'), 2018, None, None, ['M. Linden']),
    (12, None, None, 'article', T('Inverted names'), 2016, None, None, ['Linden, M.']),
    (7, None, None, 'article', T('Rheology'), 2017, None, None, ['M. Linden']),
    (77, None, None, 'article', T('Rheology'), 2017, None, None, ['Z. Someone']),
    (8, None, None, 'article', T('Unrelated'), 2020, None, None, ['M. Linden']),            # outputs 1 and 10's title, never tried
    (9, None, None, 'article', 'An old listing from last week of the glass transition', 2010, None, None, ['M. Linden']),
    (21, '10.1000/dup(1)', None, 'article', T('Sedimentation'), 2020, None, None, ['M. Linden']),
    (22, '10.1000/dup(1)', None, 'article', 'A different record on that DOI', 2020, None, None, ['Q. Other']),
    (101, '10.1000/f.1', None, 'article', T('Charge transfer'), 2021, None, None, ['Elisa Heid']),
    (104, None, '333', 'article', 'Polarizable MD of ionic liquids', 2021, None, None, ['Elisa Heid', 'Christian Schroeder']),
    (106, '10.1000/big.7', None, 'article', 'A consortium paper', 2021, None, None, ['Elisa Heid'] + [f'Author {i}' for i in range(100)]),
    (107, '10.1000/tm.8', None, 'article', 'Something else', 2021, None, None, ['Thomas Schmidt']),
    (105, '10.1000/b.5', None, 'article', 'A different paper on that DOI', 2021, None, None, ['Q. Other']),
    (155, None, '555', 'article', T('Diffusion'), 2021, None, None, ['Elisa Heid']),
    (160, None, None, 'article', T('Glass relaxation'), 2021, None, None, ['Elisa Heid']),
    (165, None, None, 'preprint', T('Glass relaxation'), 2020, None, None, ['Elisa Heid']),
    (161, None, None, 'article', T('Aging dynamics in gels'), 2021, None, None, ['Elisa Heid']),
    (162, None, None, 'article', T('Yielding old'), 2021, None, None, ['Elisa Heid']),
    (163, None, None, 'book-chapter', T('Nucleation'), 2021, None, None, ['Elisa Heid']),
    (164, None, None, 'article', T('Creep'), 2021, None, None, ['Elisa Heid']),
    (166, None, None, 'dataset', T('Femtoscopy'), 2021, None, None, ['Elisa Heid']),
    (167, None, None, 'conference-abstract', T('Shear banding'), 2021, None, None, ['Elisa Heid']),
    (310, None, None, 'article', JA_HALF, 2023, None, None, ['吉永 潤']),   # KAKEN's paper, keyed half-width with a space
    (311, None, None, 'book', BOOK, 2019, None, None, ['Kenji Mori']),
    (312, None, None, 'dissertation', THESIS_BOOK, 2018, None, None, ['Rie Watanabe']),
    (313, None, None, 'book-chapter', CHAPTER_BOOK, 2016, None, None, ['Shuhei Yamaguchi']),
    (169, None, None, 'article', T('Sol-gel transition'), 2021, None, None, ['Elisa Heid']),   # 199 was merged into it
    (168, None, None, 'dissertation', T('Thesis book'), 2021, None, None, ['Elisa Heid']),
    (320, None, None, 'article', NT_KAKEN.replace('inositol', 'inositoi'), 2022, None, None, ['Taro Yamada']),
    (321, None, None, 'article', T('Viscous creeps'), 2021, None, None, ['Elisa Heid']),
    (322, None, None, 'article', T('Viscous flows'), 2021, None, None, ['John Smith']),
    (323, None, None, 'dataset', NT_HELD + ' (data)', 2022, None, None, ['Taro Yamada']),
    (201, '10.2000/a.1', None, 'article', 'ANR paper', 2015, None, None, ['A. B']),
    (202, '10.2000/shared', None, 'article', 'Shared one', 2015, None, None, ['A. B']),
    (203, '10.2000/shared', None, 'article', 'Shared two', 2015, None, None, ['A. B']),
    (204, '10.2000/c.3', None, 'article', 'Unknown grant', 2015, None, None, ['A. B']),
    (205, None, None, 'article', 'A HAL deposit', 2015, None, None, ['A. B']),
    (206, '10.2000/d.4', None, 'article', 'ANR paper four', 2015, None, None, ['A. B']),
    (207, '10.2000/e.5', None, 'article', 'ANR paper five', 2015, None, None, ['A. B']),
    (301, '10.3000/k.1', None, 'article', 'KAKEN one', 2015, None, None, ['A. B']),
    (302, '10.3000/k.2', None, 'article', 'KAKEN two', 2015, None, None, ['A. B']),
    (303, None, None, 'article', 'A record that lost its DOI', 2015, None, None, ['A. B']),
    (305, '10.3000/k.5', None, 'article', 'An old record whose id is a PMID', 1990, None, None, ['A. B']),
    (306, '10.3000/k.6', '305', 'article', 'KAKEN six', 2015, None, None, ['A. B']),
    (308, '10.3000/k.8', None, 'article', 'KAKEN eight', 2015, None, None, ['A. B']),
    (309, '10.3000/k.9', '308', 'article', 'KAKEN nine', 2015, None, None, ['A. B']),
    (401, '10.4000/h.1', None, 'article', 'Hakai paper', 2015, None, None, ['A. B']),
    (501, None, None, 'conference-paper', 'A HAL talk on robots', 2012, None, None, ['A. B']),
    (502, None, None, 'article', 'A HAL paper on proteins', 2016, None, None, ['A. B']),
    (504, None, None, 'article', 'Unknown project', 2016, None, None, ['A. B']),
    (509, None, None, 'article', 'Listed last week only', 2016, None, None, ['A. B']),
    (701, '10.6000/c.1', None, 'article', 'Robots that learn to grasp', 2020, None, None, ['J. Doe', 'R. Roe']),
    (702, '10.6000/c.2', None, 'article', 'Folding proteins: a different title', 2021, None, None, ['Anna Smith']),
    (703, '10.6000/c.3', None, 'book', 'Proceedings of the robotics congress', 2019, None, None, ['Q. Editor']),
    (706, '10.6000/c.6', None, 'article', 'Listed in an older object only', 2019, None, None, ['J. Doe']),
    (704, '10.6000/c.4', None, 'article', 'Robots that learn to swim', 2020, None, None, ['J. Doe']),
    (705, '10.6000/c.5', None, 'article', 'Robots that learn to fly', 2020, None, None, ['J. Doe']),
    (707, '10.6000/c.7', None, 'article', 'Protein folding in silence', 2021, None, None, ['Anna Smith']),
] + [(600 + k, f'10.5000/n.{k}', None, 'article', J(w), 2021, None, None, ['M. Linden'])
     for k, w in enumerate(('one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight'), 1)] + [
    (609, None, None, 'article', J('nine'), 2021, None, None, ['M. Linden']),
    (610, '10.5000/n.10', None, 'article', J('eleven'), 2021, None, None, ['M. Linden']),
    (611, '10.5000/n.11', None, 'article', J('thirteen'), 2021, None, None, ['M. Linden']),
    (612, '10.5000/n.12', None, 'article', J('fourteen'), 2021, None, None, ['M. Linden']),
    (613, '10.5000/n.13', None, 'article', J('fifteen'), 2021, None, None, ['M. Linden']),
]
RAW = ([('P1', 'nwopen', NWO_F), ('F1', 'fwf_open_api', FWF_F), ('ANR-1', 'anr_opendata', ANR_F), ('ANR-2', 'anr_opendata', ANR_F),
        ('ANR-X', 'crossref_work', ANR_F), ('K1', 'kaken', KAKEN_F),   # ANR-X: another source's award
        ('231940', 'cordis', EC_F), ('340770', 'erc', ERC_F),
        ('J1-1234', 'aris_ecris', ARIS_F), ('PI19/00001', 'portal_fis_isciii', ISCIII_F), ('19-42-06303', 'rscf', RSCF_F),
        (G, 'nsf_award_search', NSF_F), (SIBLING, 'nsf_award_search', NSF_F), (OTHER_GRANT, 'nsf_award_search', NSF_F)]
       + [(f'ANR-K{k}', 'anr_opendata', ANR_F) for k in range(120)])
LINKED = {  # source -> {(work_id, funder_id): award_ids}
    'nwopen': {(1, NWO_F): ['P1'], (3, NWO_F): ['P1'], (4, NWO_F): ['P1'], (5, NWO_F): ['P1'], (7, NWO_F): ['P1'], (21, NWO_F): ['P1'], (66, NWO_F): ['P1'],
               (12, NWO_F): ['P1']},
    'fwf_open_api': {(101, FWF_F): ['F1'], (104, FWF_F): ['F1'], (160, FWF_F): ['F1'], (163, FWF_F): ['F1'], (167, FWF_F): ['F1'],
                     (169, FWF_F): ['F1'], (168, FWF_F): ['F1'], (321, FWF_F): ['F1']},
    'anr_opendata': {(201, ANR_F): ['ANR-1', 'ANR-2'], (202, ANR_F): ['ANR-1'], (203, ANR_F): ['ANR-1'], (205, ANR_F): ['ANR-1'],
                     (99999, ANR_F): ['ANR-2'], (206, ANR_F): ['ANR-1'], (207, ANR_F): ['ANR-2']},
    'kaken': {(301, KAKEN_F): ['K1'], (302, KAKEN_F): ['K1'], (304, KAKEN_F): ['K1'], (306, KAKEN_F): ['K1'], (308, KAKEN_F): ['K1'],
              (310, KAKEN_F): ['K1'], (311, KAKEN_F): ['K1'], (320, KAKEN_F): ['K1']},
    'hakai_publications': {(401, HAKAI_F): []},
    'cordis': {(501, EC_F): ['231940'], (701, EC_F): ['231940']},   # 501: a HAL deposit (a work link: not credit-checked)
    'erc': {(502, ERC_F): ['340770'], (702, ERC_F): ['340770']},
    'nsf_award_search': {(w, NSF_F): [G] for w in (601, 602, 605, 606, 608, 612)},   # the links the paper's own credit agrees with
    'aris_ecris': {(801, ARIS_F): ['J1-1234'], (802, ARIS_F): ['J1-1234']},   # the records' works, as given (#3341)
    'portal_fis_isciii': {(803, ISCIII_F): ['PI19/00001']},
    'rscf': {(804, RSCF_F): ['19-42-06303']},
}


def nt(title):   # match_text: letters and digits of any script (\\p{L}\\p{N})
    return ' '.join(re.sub(r'[\W_]+', ' ', title.lower()).split())


def pick(oid, title, work, linked=True, guard=None, at='2026-12-01 03:00:00', surnames=('Heid',), source='fwf_open_api', guard_key=None):
    # one decision of MatchListedOutputs: (source, listed_key, output_key, title_key, guard_key, ..., work_id, ..., linked, ...)
    import datetime
    names = nt(' '.join(sorted({x.lower() for x in surnames})))
    listed = nt(title) + ('|' + names if names else '')   # listed_key: concat_ws skips the NULL of no surnames
    return (source, listed, oid, nt(title), guard_key or nt(guard or title), 'a text', 1, work, 0.99, 0.99, not linked, linked, 2,
            'linked' if linked else 'band', datetime.datetime.fromisoformat(at), 'r1')


NT_AT = __import__('datetime').datetime(2026, 12, 1, 3, 30)
NEARTITLE_ROWS = [('kaken', nt(NT_KAKEN), 2022, 320, 0.02, False, 1, 'linked', NT_AT, 'n1'),   # MatchNearTitles.py's decisions
                  ('kaken', nt(NT_HELD), 2022, 323, 0.1, True, 1, 'linked', NT_AT, 'n1'),
                  ('fwf_open_api', nt(T('Viscous creep')), None, 321, 0.02, False, 1, 'linked', NT_AT, 'n1'),
                  ('fwf_open_api', nt(T('Viscous flow')), None, 322, 0.02, False, 1, 'linked', NT_AT, 'n1')]
REFMATCH_ROWS = [pick('o-6', T('Glass relaxation'), 165, at='2026-11-30 03:00:00'),   # an older pick of the same title
                 pick('o-6', T('Glass relaxation'), 160),
                 pick('o-7', T('Aging dynamics'), 161),
                 pick('o-8', T('Yielding old'), 162),
                 pick('o-9', T('Charge transfer'), 160),
                 pick('o-10', T('Nucleation') + '; In: A handbook of soft matter', 163, guard=T('Nucleation')),
                 pick('o-11', T('Creep'), 164, linked=False),
                 pick('o-14', T('Gelation'), 160),   # decided for the surnames ['Heid']; o-14 lists ['Other']
                 pick('o-15', T('Femtoscopy'), 166),
                 pick('o-16', T('Shear banding'), 167),
                 pick('o-17', T('Sol-gel transition'), 199),
                 pick('o-18', T('Thesis book'), 168),
                 # KAKEN: no surnames, so the title alone; stored the way MatchListedOutputs stores it, cjk_key'd ('作成2')
                 pick('2', JA_FULL, 310, surnames=(), source='kaken', guard_key='小学校社会科指導法に関する遠隔学修教材の作成2'),
                 pick('4', BOOK, 311, surnames=(), source='kaken'), pick('5', THESIS_BOOK, 312, surnames=(), source='kaken'),
                 pick('6', CHAPTER_BOOK, 313, surnames=(), source='kaken')]   # decided as 'Heid' on work 199, since merged into 169


def views(spark, raw=RAW, served_age_hours=6):
    meta = 'struct<file_path:string,file_modification_time:timestamp>'
    import datetime
    old, new = datetime.datetime(2026, 11, 2), datetime.datetime(2026, 11, 9)
    meta_of = lambda s, name, t=new: (OBJECTS[s].replace('*.parquet', name), t)
    spark.createDataFrame([(p, json.dumps(v), meta_of('nwopen', '2026-11-09.parquet')) for p, v in NWO.items()]
                          + [(p, json.dumps(v), meta_of('nwopen', '2026-11-02.parquet', old)) for p, v in NWO_OLD.items()],
                          f'project_id string, products_json string, _metadata {meta}').createOrReplaceTempView('t_nwopen')
    spark.createDataFrame([(c, v, meta_of('fwf_open_api', '2026-11-13.parquet')) for c, v in FWF.items()],
                          'code string, outputs array<struct<output_id:string,category:string,type:string,doi:string,pmid:string,'
                          f'title:string,surnames:array<string>>>, _metadata {meta}').createOrReplaceTempView('t_fwf')
    spark.createDataFrame([(d, g, meta_of('anr_opendata', '')) for d, g in ANR],
                          f'doi string, anr_grants array<string>, _metadata {meta}').createOrReplaceTempView('t_anr')
    spark.createDataFrame([(p, json.dumps(v), meta_of('kaken', '2026-11-17.parquet')) for p, v in KAKEN.items()],
                          f'project_id string, products_json string, _metadata {meta}').createOrReplaceTempView('t_kaken')
    spark.createDataFrame(KAKEN_LEGACY, 'work_id bigint, funder_id bigint, award_ids array<string>').createOrReplaceTempView('t_kaken_old')
    spark.createDataFrame([(d, str(HAKAI_F), 'hakai_publications', meta_of('hakai_publications', '')) for d in HAKAI],
                          f'doi string, funder_id string, provenance string, _metadata {meta}').createOrReplaceTempView('t_hakai')
    spark.createDataFrame([r + ('hal_tei_text_verified', old) for r in HAL_ROWS], 'work_id bigint, funder_id bigint, funder_award_id string, '
                          'hal_id string, provenance string, created_at timestamp').createOrReplaceTempView('t_hal')
    spark.createDataFrame([(rid(r[0], r[1]),) + r + (RAW_TITLES.get(r[0]),) for r in list(raw) + COPIES],
                          'id bigint, funder_award_id string, provenance string, funder_id bigint, display_name string').createOrReplaceTempView('t_raw')
    spark.createDataFrame([(w, 'award', rid(a, p), 'served') for w, a, p in SERVED],
                          'work_id bigint, target string, award_id bigint, status string').createOrReplaceTempView('t_served')
    spark.sql(f"SELECT 'openalex' AS table_catalog, 'awards' AS table_schema, 'work_funding_links' AS table_name, "
              f"current_timestamp() - INTERVAL {served_age_hours} HOURS AS last_altered").createOrReplaceTempView('t_tables')
    spark.createDataFrame([r + (meta_of('nsf_award_search', '2026-11-28.parquet'),) for r in NSF_ROWS],
                          'award_id string, output_key string, doi string, title string, year int, volume string, pages string, '
                          f'surnames array<string>, _metadata {meta}').createOrReplaceTempView('t_nsf')
    # the papers' own credit, as step 3 reads it: one leg holds the fixture's rows, the others are empty
    leg = 'work_id bigint, funder_id bigint, award_ids array<string>'
    spark.createDataFrame(LEG_ROWS + EU_LEG_ROWS, leg).createOrReplaceTempView('t_leg_crossref')
    spark.createDataFrame([], leg).createOrReplaceTempView('t_leg_none')
    spark.createDataFrame([(603, NSF_F, ['NSF-7654321'])], 'paper_id bigint, funder_id bigint, award_ids array<string>').createOrReplaceTempView('t_leg_mag')
    spark.createDataFrame([(605, NSF_F, SIBLING)], 'paper_id bigint, funder_id bigint, funder_award_id string').createOrReplaceTempView('t_leg_fulltext')
    spark.createDataFrame(SECTION_ROWS, 'work_id bigint, acknowledgement string, funding string').createOrReplaceTempView('t_sections')
    spark.createDataFrame(FUNDER_ROWS, 'funder_id bigint, merge_into_id bigint').createOrReplaceTempView('t_funders')
    hal_meta = lambda name: (HAL_EU.replace('*.parquet', name), new if name.endswith('25.parquet') else old)
    spark.createDataFrame([(h, n, hal_meta(f)) for h, n, f in HAL_EU_ROWS],
                          f'hal_id string, grant_number string, _metadata {meta}').createOrReplaceTempView('t_hal_eu')
    pubs_meta = lambda name: (CORDIS_PUBS.replace('*.parquet', name), new if name.endswith('12-07.parquet') else old)
    spark.createDataFrame([r[:5] + (pubs_meta(r[5]),) for r in CORDIS_PUB_ROWS],
                          f'output_key string, project_id string, doi string, title string, authors string, _metadata {meta}'
                          ).createOrReplaceTempView('t_cordis_pubs')
    spark.createDataFrame(REPO_ROWS, 'source string, award_id string, work_id bigint, endpoint_id string, native_id string') \
        .createOrReplaceTempView('t_repo_declared')
    spark.createDataFrame(HAL_LOC_ROWS, 'native_id string, provenance string, work_id bigint') \
        .selectExpr('*', 'CAST(NULL AS STRING) AS native_id_namespace').createOrReplaceTempView('t_hal_locs')   # as the table has it (#2943's view reads it)
    spark.createDataFrame([(w[0], w[5], nt(w[4])) for w in WORKS], 'id bigint, yr int, nt string').createOrReplaceTempView('t_keys')
    spark.createDataFrame([(199, 169)], 'loser_work_id bigint, winner_work_id bigint').createOrReplaceTempView('t_merged')
    spark.createDataFrame(
        [(i, d and f'https://doi.org/{d}', {'pmid': f'https://pubmed.ncbi.nlm.nih.gov/{p}'} if p else {}, ty, t, y, (v, fp),
          [((a,),) for a in names]) for i, d, p, ty, t, y, v, fp, names in WORKS],
        'id bigint, doi string, ids map<string,string>, type string, title string, publication_year int, '
        'biblio struct<volume:string,first_page:string>, authorships array<struct<author:struct<display_name:string>>>'
    ).createOrReplaceTempView('t_works')


def sub(sql, drop_source=None):
    names = {OBJECTS[s]: v for s, v in zip(SOURCES, ('t_nwopen', 't_fwf', 't_anr', 't_kaken', 't_hakai', 't_nsf'))} | {HAL_EU: 't_hal_eu', CORDIS_PUBS: 't_cordis_pubs'}
    sql = re.sub(r"read_files\('([^']+)'[^)]*\)", lambda m: names[m.group(1)], sql)
    for table, name in ((HAL, 't_hal'), (HAL_LOCS, 't_hal_locs'), (KAKEN_OLD, 't_kaken_old'), ('openalex.awards.openalex_awards_raw', 't_raw'), ('openalex.works.openalex_works', 't_works'),
                        ('openalex.works.location_work_match_keys', 't_keys'), (MATCHES, T_MATCHES), (LINKS, T_LINKS),
                        (REFMATCH, T_REFMATCH), (NEARTITLE, T_NEARTITLE), (OVERRIDES, T_OVERRIDES), (MERGED, 't_merged'),
                        ('openalex.awards.crossref_work_funders', 't_leg_crossref'), ('openalex.awards.datacite_work_funders', 't_leg_none'),
                        ('openalex.awards.europepmc_work_funders', 't_leg_none'), ('openalex.awards.pubmed_work_funders', 't_leg_none'),
                        ('openalex.awards.funder_reported_work_funders', 't_leg_none'), ('openalex.mid.work_funder', 't_leg_mag'),
                        ('openalex.pdf.grobid_award_matches', 't_leg_fulltext'), ('openalex.pdf.grobid_funder_sections', 't_sections'),
                        ('openalex.funders.funders', 't_funders'), ('openalex.awards.work_funding_links', 't_served'),
                        ('system.information_schema.tables', 't_tables'), (REPO_DECLARED, 't_repo_declared')) + tuple(T_HELPERS.items()):
        sql = re.sub(re.escape(table) + r'(?!\w)', name, sql)   # whole names only: LINKS is a prefix of OVERRIDES
    # oxjob #3100's input-version guard reads each input's history; a fixture view has none, so it reads as version 0 (tables keep theirs)
    sql = re.sub(r'max\(version\)( AS v)? FROM \(DESCRIBE HISTORY (\w+)\)', r'CAST(0 AS BIGINT)\1', sql)
    if drop_source:
        sql = re.sub(r",\n  \('%s',[^\n]*\)" % drop_source, '', sql)
    return sql


def run_notebook(spark, drop_source=None):
    for c in CELLS:
        statement = sub(code(c), drop_source).strip().rstrip(';')
        if statement:
            spark.sql(statement).collect()


def fresh(spark, links=(), refmatch=REFMATCH_ROWS, neartitle=NEARTITLE_ROWS):
    for t in (T_MATCHES, T_LINKS, T_REFMATCH, T_OVERRIDES, T_NEARTITLE, *T_HELPERS.values()):
        spark.sql(f'DROP TABLE IF EXISTS {t}')
    spark.createDataFrame(list(neartitle), 'source string, title_key string, year int, work_id bigint, distance double, extends boolean, '
                          'n_best bigint, status string, decided_at timestamp, run_id string').write.saveAsTable(T_NEARTITLE)
    spark.sql(f'CREATE TABLE {T_LINKS} (source STRING, work_id BIGINT, funder_id BIGINT, award_ids ARRAY<STRING>) USING delta')
    spark.createDataFrame(list(refmatch), 'source string, listed_key string, output_key string, title_key string, guard_key string, text string, '
                          'text_hash bigint, work_id bigint, score double, checklist_p double, in_band boolean, linked boolean, '
                          'n_candidates int, status string, decided_at timestamp, run_id string').write.saveAsTable(T_REFMATCH)
    if links:
        spark.createDataFrame(links, 'source string, work_id bigint, funder_id bigint, award_ids array<string>').write.mode('append').saveAsTable(T_LINKS)


def links(spark):
    out = {}
    for r in spark.sql(f'SELECT * FROM {T_LINKS}').collect():
        out.setdefault(r.source, {})[(r.work_id, r.funder_id)] = list(r.award_ids)
    return out


def matches(spark, source):
    return {(r.award_id, r.output_key, r.work_id): (r.tier, r.matched_by and list(r.matched_by), r.accepted)
            for r in spark.sql(f"SELECT * FROM {T_MATCHES} WHERE source = '{source}'").collect()}


def last_merge(spark):
    m = spark.sql(f"SELECT operationMetrics FROM (DESCRIBE HISTORY {T_LINKS}) WHERE operation = 'MERGE' ORDER BY version DESC LIMIT 1").first()[0]
    return {k: int(v) for k, v in m.items() if k in ('numTargetRowsInserted', 'numTargetRowsUpdated', 'numTargetRowsDeleted')}


def test_each_tier_and_check_on_fixture_rows_and_a_rerun_writes_nothing(spark):
    views(spark)
    fresh(spark)
    run_notebook(spark)
    for s in SOURCES + HAL_SOURCES + REPO_SOURCES:
        assert spark.table(f'{s}_listed').columns == COLUMNS, s
    # #3341: the record's work, as given, under a grant raw holds for that source; no output type, so never refmatch's
    assert {s: matches(spark, s) for s in REPO_SOURCES} == {
        'aris_ecris': {('J1-1234', 'oai:dk.um.si:1/801', 801): ('work', ['work'], True),
                       ('J1-1234', 'oai:dk.um.si:2/802', 802): ('work', ['work'], True)},
        'portal_fis_isciii': {('PI19/00001', 'oai:repisalud.isciii.es:3/803', 803): ('work', ['work'], True)},
        'rscf': {('19-42-06303', '804', 804): ('work', ['work'], True)}}   # 805: RSF holds no such grant; 806: no award
    for s in HAL_SOURCES:   # never refmatch's: no output type; HAL and the deliverables by work, the publication lists by DOI
        assert spark.sql(f'SELECT count(*) n FROM {s}_listed WHERE output_type IS NOT NULL OR (title IS NOT NULL AND doi IS NULL)').first().n == 0, s
        assert {tier for tier, _, _ in matches(spark, s).values()} <= {'work', 'doi', None}, s
    eu = matches(spark, 'cordis') | matches(spark, 'erc')
    assert {k: v for k, v in eu.items() if '_PUBLI' in k[1]} == {
        ('231940', '231940_1_PUBLI', 701): ('doi', ['cleaned', 'salvaged'], True),    # the listed title
        ('231940', '231940_7_PUBLI', 701): ('doi', ['cleaned', 'salvaged'], True),    # listed again: the same link
        ('340770', '340770_2_PUBLI', 702): ('doi', ['cleaned', 'salvaged'], True),    # another title, a listed author on the work
        ('231940', '231940_3_PUBLI', 703): ('doi', ['cleaned', 'salvaged'], False),   # a proceedings volume's DOI: neither
        ('340770', '340770_8_PUBLI', None): (None, None, False),                     # no work holds the DOI: listed, unresolved
        ('231940', '231940_9_PUBLI', 704): ('doi', ['cleaned', 'salvaged'], False),   # step 3: the work shows it through a copy
        ('231940', '231940_10_PUBLI', 705): ('doi', ['cleaned', 'salvaged'], False),  # step 3: another EU grant only
        ('340770', '340770_11_PUBLI', 707): ('doi', ['cleaned', 'salvaged'], False),  # step 3: no EU credit at all
    }   # 999999 is no award in raw, 5 lists no DOI, 6 is in an older object only: none listed
    # step 3 on the EU's identifier links: the paper's own credit, and no grant shown twice; its work links are not judged
    eu_credit = {r.output_key: (r.funder_on_work, r.named_grants, r.credit_agrees, r.shown_elsewhere, r.accepted)
                 for r in spark.sql(f"SELECT * FROM {T_MATCHES} WHERE source IN ('cordis', 'erc') AND work_id IS NOT NULL").collect()}
    assert {k: v for k, v in eu_credit.items() if '_PUBLI' in k} == {
        '231940_1_PUBLI': (True, 1, True, False, True),     # the deposit's 'CLOVER (231940)' names it; its own record is served too
        '231940_7_PUBLI': (True, 1, True, False, True),
        '340770_2_PUBLI': (True, 0, True, False, True),     # credits the ERC, names no EU grant
        '231940_3_PUBLI': (False, 0, False, False, False),
        '231940_9_PUBLI': (True, 1, True, True, False),     # names it, but the work shows 231940 only on a paper-side record
        '231940_10_PUBLI': (True, 1, False, False, False),  # names 633053 only
        '340770_11_PUBLI': (False, 0, False, False, False)}
    assert {v for k, v in eu_credit.items() if '_PUBLI' not in k} == {(None, None, None, None, True)}   # HAL: a work link, as given
    assert matches(spark, 'nwopen') == {
        ('P1', '0', 1): ('doi', ['cleaned', 'salvaged'], True),   # DOI salvaged from a link with a space in it
        ('P1', '1', 2): ('doi', ['cleaned', 'salvaged'], False),  # another title, none of the listed authors
        ('P1', '2', 3): ('title', ['title'], True),    # same title and year, 'van der Linden' -> linden is the work's last name
        ('P1', '3', 4): ('title', ['title'], True),    # a year apart, no number in common: its preprint is it (graded 3 Dec)
        ('P1', '4', 5): ('title', ['title'], True),    # a year apart, the first page agrees
        ('P1', '5', 6): ('title', ['title'], False),   # NWO lists an article, the record is a dataset
        ('P1', '6', 7): ('title', ['title'], True),    # two same-title works, one shares the listed author
        ('P1', '8', None): (None, None, False),        # too short for the title tier
        ('P1', '9', 21): ('doi', ['cleaned'], True),   # %28/%29 decoded, '/full' and '?via' cut: each holder judged
        ('P1', '9', 22): ('doi', ['cleaned'], False),
        ('P1', '10', 2): ('doi', ['cleaned', 'salvaged'], False),  # the DOI decides: work 8's title is never tried
        ('P1', '11', 66): ('title', ['title'], True),  # a dataset record is held back only when NWO lists an article, book or thesis
        ('P1', '12', 12): ('title', ['title'], True),  # 'Linden, M.': the last name is the part before the comma
    }                                                  # no rows: the patent, last week's object
    assert matches(spark, 'fwf_open_api') == {
        ('F1', 'o-1', 101): ('doi', ['cleaned', 'salvaged'], True),
        ('F1', 'o-2', 104): ('pmid', ['pmid'], True),   # another title, FWF's author is the work's last name
        ('F1', 'o-3', 106): ('doi', ['cleaned', 'salvaged'], False),   # 101 authors: an author in common is not enough
        ('F1', 'o-4', 107): ('doi', ['cleaned', 'salvaged'], False),   # "Thomas" is a given name on the work
        ('F1', 'o-5', 105): ('doi', ['cleaned', 'salvaged'], False),   # the PMID's same-title work is never tried
        ('F1', 'o-6', 160): ('refmatch', ['refmatch'], True),      # the latest pick of that title (165 was the older one)
        ('F1', 'o-7', 161): ('refmatch', ['refmatch'], False),     # the guard: the work's title is not the listed one
        ('F1', 'o-8', None): (None, None, False),                  # the pick was for an older title
        ('F1', 'o-9', 101): ('doi', ['cleaned', 'salvaged'], True),   # the DOI decides: the pick is never tried
        ('F1', 'o-10', 163): ('refmatch', ['refmatch'], True),     # the chapter's title with "; In: <book>" cut is the work's
        ('F1', 'o-11', None): (None, None, False),                 # not linked by the matcher: no candidate
        ('F1', 'o-12', 160): ('refmatch', ['refmatch'], True),     # o-6's listed title and surnames: the tier reads the pick (the
                                                                   # matcher decides publications only, so a talk is never its own)
        ('F1', 'o-13', 160): ('refmatch', ['refmatch'], True),     # another id, the same output as listed: the same pick
        ('F1', 'o-14', None): (None, None, False),                 # the pick was made for another author list
        ('F1', 'o-15', 166): ('refmatch', ['refmatch'], False),    # FWF lists a preprint (an article), the record is a dataset
        ('F1', 'o-16', 167): ('refmatch', ['refmatch'], True),     # FWF lists an abstract: an abstract record may be it
        ('F1', 'o-17', 169): ('refmatch', ['refmatch'], True),     # listed as 'HEID' now; the pick 199 lives on as 169
        ('F1', 'o-18', 168): ('refmatch', ['refmatch'], True),     # FWF lists a book with its authors: the published thesis may be it
        ('F1', 'o-19', 321): ('neartitle', ['neartitle'], True),   # no same-title work; a near one, FWF's author on it
        ('F1', 'o-20', 322): ('neartitle', ['neartitle'], False),  # a near one, none of FWF's authors on it
    }
    types = {r.output_key: r.output_type for r in spark.sql(f"SELECT DISTINCT output_key, output_type FROM {T_MATCHES} WHERE source = 'fwf_open_api'").collect()}
    assert (types['o-1'], types['o-10'], types['o-12']) == ('article', 'publication', None)   # a talk is not a publication
    titles = {r.output_key: r.title for r in spark.sql(f"SELECT DISTINCT output_key, title FROM {T_MATCHES} WHERE source = 'fwf_open_api'").collect()}
    assert titles['o-10'] == T('Nucleation') + '; In: A handbook of soft matter'   # the title as listed, for the matcher
    anr = matches(spark, 'anr_opendata')
    assert anr[('ANR-X', '10.2000/c.3', 204)] == ('doi', ['cleaned', 'salvaged'], False)   # not an anr_opendata award
    assert sum(1 for k in anr if k[2] is None) == 120   # listed papers OpenAlex does not have: kept as unresolved rows
    assert {k: v for k, v in anr.items() if v[0] == 'work'} == {   # the work tier: the work HAL names, as named
        ('ANR-1', 'hal-01/205', 205): ('work', ['work'], True), ('ANR-2', 'hal-02/99999', 99999): ('work', ['work'], True),
        ('ANR-1', 'hal-03/201', 201): ('work', ['work'], True)}
    assert anr[('ANR-1', ' 10.2000/D.4 ', 206)] == ('doi', ['cleaned', 'salvaged'], True)   # spaces and capitals dropped
    assert anr[('ANR-2', 'https://doi.org/10.2000/e.5', 207)] == ('doi', ['cleaned', 'salvaged'], True)   # resolver prefix
    assert matches(spark, 'kaken') == {   # the API's list, and the 8 Jul links except on a paper with no DOI now (303)
        # and except a copy filed under the paper's PMID as a work id (305, oxjob #2875)
        ('K1', '0', 301): ('doi', ['cleaned', 'salvaged'], True), ('K1', '1', None): (None, None, False),
        ('K1', 'W301', 301): ('work', ['work'], True), ('K1', 'W302', 302): ('work', ['work'], True),
        ('K1', 'W304', 304): ('work', ['work'], True), ('K1', 'W306', 306): ('work', ['work'], True),
        ('K1', 'W308', 308): ('work', ['work'], True),
        ('K1', '2', 310): ('refmatch', ['refmatch'], True),     # full-width listed, half-width keyed: cjk_key reads them equal
        ('K1', '3', 310): ('refmatch', ['refmatch'], False),    # one title, no surnames, the year 8 years off: not accepted
        ('K1', '4', 311): ('refmatch', ['refmatch'], True),     # a listed book, its book record
        ('K1', '5', 312): ('refmatch', ['refmatch'], False),    # a listed book, a thesis of the same title: held
        ('K1', '6', 313): ('refmatch', ['refmatch'], False),    # a listed book, a chapter of the same title: held
        ('K1', '7', 320): ('neartitle', ['neartitle'], True),   # a near title (a typo on the work)
        ('K1', '8', 323): ('neartitle', ['neartitle'], False)}  # a near title whose work is a dataset: held
    # NSF: every listed paper is found; the paper's own credit decides which links are kept (step 3)
    credit = {r.output_key: (r.tier, r.work_id, r.funder_on_work, r.named_grants, r.credit_agrees, r.accepted)
              for r in spark.sql(f"SELECT * FROM {T_MATCHES} WHERE source = 'nsf_award_search'").collect()}
    assert credit == {
        'n-1': ('doi', 601, True, 1, True, True),      # a deposit names it ('DMS-1234567' is 1234567)
        'n-2': ('doi', 602, True, 0, True, True),      # NSF credited, no NSF grant named
        'n-3': ('doi', 603, True, 1, False, False),    # another NSF grant only
        'n-4': ('doi', 604, False, 0, False, False),   # no NSF credit (NWO's row with the same digits is not NSF's)
        'n-5': ('doi', 605, True, 1, True, True),      # the sibling of one collaborative project
        'n-6': ('doi', 606, True, 1, True, True),      # the parsed funding text names NSF and the number
        'n-7': ('doi', 607, False, 0, False, False),   # the digits under another country's foundation
        'n-8': ('doi', 608, True, 0, True, True),      # an NSF division is NSF
        'n-9': (None, None, False, 0, False, False),   # NSF's lists link by DOI only (its title links graded under the bar, 3 Dec)
        'n-10': ('doi', 610, True, 1, False, False),
        'n-11': ('doi', 611, True, 1, False, False),
        'n-12': ('doi', 612, True, 0, True, True),
        'n-13': ('doi', 613, True, 1, True, False)}   # agrees, but 1234567 shows on the work through a copy only: not added    # 0012704 in the text is DOE's: a text number counts only when it is an NSF award of ours   # 9999999 is credited to NSF: a named grant, though no award of ours ('HRD-12345' is no number)   # 'PHY-76-54321' is 7654321, another NSF grant (blind check, 3 Dec)
    # the other sources are not credit-checked: their accepted links are as step 2 left them (asserted above), credit_agrees aside
    assert spark.sql(f"SELECT count(*) n FROM {T_MATCHES} WHERE source = 'nsf_award_search' AND output_type IS NOT NULL").first().n == 0
    # step 3 adds columns, never rows: one row per listed output and candidate work, as step 2 left them
    shape = spark.sql(f"SELECT count(*) n, count(DISTINCT source, coalesce(award_id, '-'), output_key, coalesce(work_id, -1)) d FROM {T_MATCHES}").first()
    assert shape.n == shape.d and shape.n > 0
    shown = {r.output_key for r in spark.sql(f"SELECT output_key FROM {T_MATCHES} WHERE source = 'nsf_award_search' AND shown_elsewhere").collect()}
    assert shown == {'n-13'}   # 601 shows 1234567 on a copy too, but also on its own record: kept, as it was
    # a row that is not judged (its source is not credit-checked, or a work link) carries no credit columns
    assert spark.sql(f"SELECT count(*) n FROM {T_MATCHES} WHERE (source NOT IN ('nsf_award_search', 'cordis', 'erc') OR tier = 'work') AND "
                     "(funder_on_work IS NOT NULL OR named_grants IS NOT NULL OR credit_agrees IS NOT NULL OR shown_elsewhere IS NOT NULL)"
                     ).first().n == 0
    assert links(spark) == LINKED
    assert spark.sql("SELECT state FROM (SELECT inline(session.link_results)) WHERE state <> 'written'").collect() == []

    files = sorted(spark.table(T_LINKS).inputFiles())
    run_notebook(spark)                                # the same objects again: the MERGE changes nothing
    assert links(spark) == LINKED and sorted(spark.table(T_LINKS).inputFiles()) == files
    assert last_merge(spark) == {'numTargetRowsInserted': 0, 'numTargetRowsUpdated': 0, 'numTargetRowsDeleted': 0}


def test_a_source_failing_a_gate_keeps_its_links_while_the_others_are_written(spark):
    views(spark, raw=[r for r in RAW if r[0] != 'P1'])   # NWO's one grant is missing from raw
    held = [('fwf_open_api', 900 + k, FWF_F, ['F1']) for k in range(10)] + [('anr_opendata', 201, ANR_F, ['ANR-1'])]
    fresh(spark, links=held)
    with pytest.raises(Exception, match=r'LINKS_GATES: anr_opendata kept: growth, fwf_open_api kept: shrink, nwopen kept: coverage'):
        run_notebook(spark)
    got = links(spark)
    assert got['fwf_open_api'] == {(w, f): a for _, w, f, a in held[:10]}   # 2 links against 10: kept as they were
    assert got['anr_opendata'] == {(201, ANR_F): ['ANR-1']}                  # 8 links against 1: kept as they were
    assert 'nwopen' not in got                                               # none of its grants is an award: none written
    assert {s: got[s] for s in ('kaken', 'hakai_publications')} == {s: LINKED[s] for s in ('kaken', 'hakai_publications')}


def test_a_failing_credit_check_keeps_its_sources_links_while_the_others_are_written(spark):
    views(spark)
    spark.catalog.dropTempView('t_sections')   # one of the evidence tables is gone
    held = [('nsf_award_search', 999, NSF_F, ['0000001'])]
    fresh(spark, links=held)
    spark.sql(f'DROP TABLE IF EXISTS {T_OVERRIDES}')
    spark.sql(f'CREATE TABLE {T_OVERRIDES} (source STRING, run_date DATE, reason STRING, by STRING) USING delta')
    spark.sql(f"INSERT INTO {T_OVERRIDES} VALUES ('nsf_award_search', current_date(), 'an override never writes unchecked links', 'test')")
    with pytest.raises(Exception, match=r'LINKS_GATES: cordis kept: credit check failed, erc kept: credit check failed, '
                                        r'nsf_award_search kept: credit check failed\..*Credit check failed: .*t_sections'):
        run_notebook(spark)
    spark.sql(f'DROP TABLE IF EXISTS {T_OVERRIDES}')
    got = links(spark)
    assert got['nsf_award_search'] == {(999, NSF_F): ['0000001']}                       # as they were
    assert 'cordis' not in got and 'erc' not in got                                     # as they were: none (their work links too)
    rest = [s for s in LINKED if s not in ('nsf_award_search', 'cordis', 'erc')]
    assert {s: got[s] for s in rest} == {s: LINKED[s] for s in rest}
    shape = spark.sql(f"SELECT count(*) n, count_if(accepted) kept, count_if(credit_agrees IS NOT NULL) checked FROM {T_MATCHES} "
                      "WHERE source = 'nsf_award_search'").first()
    assert shape.n > 0 and shape.kept == 0 and shape.checked == 0                       # no unchecked link is accepted


def test_a_stale_served_table_fails_the_credit_check_closed(spark):
    views(spark, served_age_hours=50)   # Nightly Grants has not rebuilt work_funding_links for two days
    fresh(spark)
    with pytest.raises(Exception, match=r'LINKS_GATES: cordis kept: credit check failed, erc kept: credit check failed, '
                                        r'nsf_award_search kept: credit check failed\..*over 48 hours old'):
        run_notebook(spark)
    got = links(spark)
    assert not {'cordis', 'erc', 'nsf_award_search'} & set(got)                        # nothing added on a stale view
    assert {s: got[s] for s in ('kaken', 'hakai_publications')} == {s: LINKED[s] for s in ('kaken', 'hakai_publications')}


def test_an_override_row_lets_one_source_through_shrink_for_the_day(spark):
    views(spark, raw=[r for r in RAW if r[0] != 'P1'])   # as above: FWF shrinks, ANR grows, NWO fails coverage
    held = [('fwf_open_api', 900 + k, FWF_F, ['F1']) for k in range(10)] + [('anr_opendata', 201, ANR_F, ['ANR-1'])]
    fresh(spark, links=held)
    spark.sql(f'DROP TABLE IF EXISTS {T_OVERRIDES}')
    spark.sql(f'CREATE TABLE {T_OVERRIDES} (source STRING, run_date DATE, reason STRING, by STRING) USING delta')
    spark.sql(f"INSERT INTO {T_OVERRIDES} VALUES ('fwf_open_api', current_date(), 'an intended undo', 'test'), "
              f"('nwopen', current_date(), 'coverage is never overridden', 'test'), ('anr_opendata', current_date() - 1, 'yesterday', 'test')")
    with pytest.raises(Exception, match=r'LINKS_GATES: anr_opendata kept: growth, nwopen kept: coverage'):
        run_notebook(spark)
    got = links(spark)
    assert got['fwf_open_api'] == LINKED['fwf_open_api']                    # today's row: written despite the shrink
    assert got['anr_opendata'] == {(201, ANR_F): ['ANR-1']}                  # yesterday's row: kept as it was
    assert 'nwopen' not in got
    spark.sql(f'DROP TABLE IF EXISTS {T_OVERRIDES}')


def test_a_dropped_link_is_deleted_and_a_source_removed_from_the_config_loses_its_links(spark):
    views(spark)
    fresh(spark, links=[('anr_opendata', w, ANR_F, ['ANR-1']) for w in (201, 202, 203, 205, 206, 999)]
                 + [('anr_opendata', 207, ANR_F, ['ANR-2'])])
    run_notebook(spark)                                # ANR no longer lists 999, and lists two grants on 201
    assert links(spark) == LINKED
    assert last_merge(spark) == {'numTargetRowsInserted': 40, 'numTargetRowsUpdated': 1, 'numTargetRowsDeleted': 1}   # 19 + HAL's CORDIS and ERC links + 2 books + 2 near titles + a year apart + NSF's 6 + CORDIS's 2 listed + #2875's 2 KAKEN + #3341's 4
    run_notebook(spark, drop_source='hakai_publications')
    assert links(spark) == {s: v for s, v in LINKED.items() if s != 'hakai_publications'}
    run_notebook(spark, drop_source='rscf')            # #3341's undo: a source taken out loses its links (Hakai is back in)
    assert links(spark) == {s: v for s, v in LINKED.items() if s != 'rscf'}


def test_credit_checked_sources_is_a_list_of_sources_and_the_links_view_is_as_before():
    sources = [x for x, _, _ in re.findall(r"\('(\w+)', '([a-z,]+)', '(\w+)'\)", cell('CREATE OR REPLACE TEMP VIEW link_sources'))]
    listed = tuple(re.findall(r"\('(\w+)', '(\w+)'\)", code(cell('CREATE OR REPLACE TEMP VIEW credit_checked_sources'))))
    assert listed == CREDIT_CHECKED and {s for s, _ in listed} <= set(sources) and len({s for s, _ in listed}) == len(listed)
    families = squash(code(cell('credit_families AS (')))
    assert {f for _, f in listed} == set(re.findall(r"SELECT '(\w+)'(?: AS family)?,", families))   # each family is defined once
    rows = squash(code(cell('CREATE OR REPLACE TEMP VIEW link_rows')))
    assert rows.endswith('SELECT source, work_id, funder_id, array_sort(collect_set(award_id)) AS award_ids '
                         'FROM openalex.awards.funder_reported_link_matches WHERE accepted GROUP BY source, work_id, funder_id;')


def test_nsf_family_is_its_85_funder_records_by_our_own_ids():
    # #2373: no funder is matched by its registry id. NSF's family is its 85 funder records by OpenAlex id (the rule graded)
    body = code(cell('credit_families AS ('))
    fam = body[body.index('credit_families AS ('):body.index('\nfamily AS (')]
    ids = [int(x) for x in re.findall(r'\b[0-9]{10}\b', fam.split('WHERE f.funder_id IN (')[1].split('UNION ALL')[0])]
    assert len(ids) == len(set(ids)) == 85 and {NSF_F, NSF_DIVISION_F} <= set(ids), len(ids)
    assert 'crossref' not in fam.lower() and 'merge_into_id' in fam   # a record merged since counts with its survivor


def test_eu_family_and_number_are_the_eu_folds():
    # the EU family is #690's EU_FAMILY (also the ERC call-code guard's), its grant number nih_fold.EU_NUMBER
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'nightly_grants' / 'lib'))
    import nih_fold
    body = code(cell('credit_families AS ('))
    eu = body[body.index("SELECT 'eu',"):body.index('\nfamily AS (')]
    ids = [int(x) for x in re.findall(r'\b[0-9]{10}\b', eu)]
    assert len(ids) == len(set(ids)) and set(ids) == set(nih_fold.EU_FAMILY), set(ids) ^ set(nih_fold.EU_FAMILY)
    number = '(?<![0-9])((?:101)?[0-9]{6})(?![0-9])'
    assert f"'{number}'" in eu
    probe = lambda n: bool(re.fullmatch(number.replace('(?<![0-9])', '').replace('(?![0-9])', ''), n))
    assert all(probe(n) == bool(re.fullmatch(nih_fold.EU_NUMBER.strip('^$'), n)) for n in ('231940', '101012345', '1012345', '101012', '1234567'))


def test_nsf_stays_out_of_the_reference_matcher_until_graded_there():
    # refmatch is the last tier of every source, but the matcher selects only outputs with an output_type
    # (MatchListedOutputs: "AND output_type IS NOT NULL"; MatchNearTitles the same). NSF's listed view leaves it
    # NULL, so their titled outputs never enter the matcher's backlog and no refmatch or near-title pick can exist for them.
    for s in ('nsf_award_search',):
        view = squash(code(cell(f'CREATE OR REPLACE TEMP VIEW {s}_listed AS')))
        assert 'CAST(NULL AS STRING) AS output_type' in view, s
        assert "'article'" not in view and "'book'" not in view, s
    matcher = (ROOT / 'notebooks/awards/MatchListedOutputs.py').read_text()
    assert "AND (work_id IS NULL OR tier IN ('refmatch', 'neartitle')) AND output_type IS NOT NULL" in matcher
    assert 'AND m.work_id IS NULL AND m.output_type IS NOT NULL' in (ROOT / 'notebooks/awards/MatchNearTitles.py').read_text()
    tiers = dict((s, t) for s, t, _ in re.findall(r"\('(\w+)', '([a-z,]+)', '(\w+)'\)", cell('CREATE OR REPLACE TEMP VIEW link_sources')))
    assert tiers['nsf_award_search'] == 'doi'   # by DOI only
