"""StageEuropePmcFunderMentions (oxjob #2373, epmc-leg): Europe PMC's grantsList agencies staged for the shared funder name
matcher, one mention per (work, record, agency), each entry's grant numbers kept with its own agency.

Contract tests, offline. The stage's output on live data (mentions, names, numbers against the June harvest) is checked on dev
copies before it ships; see oxjob #2373 (matcher-legs-1130/epmc).
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/StageEuropePmcFunderMentions.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
JUNE = 's3://openalex-ingest/awards/europepmc/europepmc_funding_*.jsonl.gz'


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(s.split())


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def files_guard():
    return re.search(r"RLIKE '([^']+)'", cell(':files RLIKE')).group(1).replace('\\\\', '\\')


def test_writes_only_its_own_source_in_the_shared_mention_tables():
    writes = re.findall(r'\b(INSERT INTO|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)'
                        r'(?:\s+REPLACE WHERE source = \'(\w+)\')?', code(SQL))
    assert writes == [('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mentions', ''),
                      ('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mention_numbers', ''),
                      ('INSERT INTO', 'openalex.funders.funder_mentions', 'europepmc'),
                      ('INSERT INTO', 'openalex.funders.funder_mention_numbers', 'europepmc')], writes
    assert "'europepmc' source" in cell('INSERT INTO openalex.funders.funder_mentions')
    assert "'europepmc' source" in cell('INSERT INTO openalex.funders.funder_mention_numbers')


def test_scope_is_junes_harvest_only():
    guard = re.compile(files_guard())
    assert guard.match(JUNE)
    assert guard.match('s3://openalex-ingest/awards/europepmc/europepmc_funding_1985.jsonl.gz')
    for other in ('s3://openalex-ingest/awards/europepmc_grants/runs/2026-12-01/part-y2026.parquet',
                  's3://openalex-ingest/awards/europepmc/_bounded/europepmc_funding_2024.jsonl.gz',
                  's3://openalex-ingest/awards/europepmc/*', 's3://openalex-ingest/awards/europepmc/europepmc_funding_*.jsonl.gz.bak'):
        assert not guard.match(other), other
    assert 'read_files(:files' in cell('CREATE OR REPLACE TEMPORARY VIEW europepmc_funder_entries')


def test_newest_file_wins_and_works_come_from_the_doi():
    entries = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW europepmc_funder_entries')))
    assert ('QUALIFY row_number() OVER (PARTITION BY source, epmc_id ORDER BY _metadata.file_modification_time DESC, '
            '_metadata.file_name DESC) = 1') in entries
    assert "concat(source, ':', epmc_id) record_id" in entries
    assert 'JOIN works w ON w.doi = r.doi' in entries and 'FROM openalex.works.openalex_works' in entries


def test_one_mention_per_work_record_and_agency_and_numbers_stay_with_their_agency():
    entries = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW europepmc_funder_entries')))
    assert ("concat(w.work_id, ':', sha2(to_json(named_struct('record_id', r.record_id, 'name', trim(g.agency))), 256)) mention_id"
            in entries)
    assert 'LATERAL VIEW explode(r.grants) e AS g' in entries   # one row per entry: its grant_id beside its own agency
    numbers = squash(code(cell('INSERT INTO openalex.funders.funder_mention_numbers')))
    assert "FROM europepmc_funder_entries e LATERAL VIEW explode(split(e.grant_id, '[,;]')) s AS a" in numbers
    assert 'openalex.common.is_usable_award_id(trim(a))' in numbers
    mentions = squash(code(cell('INSERT INTO openalex.funders.funder_mentions')))
    assert 'CAST(NULL AS STRING) deposit_ror, true forward' in mentions
    # the name is stored and keyed as printed, without a Crossref registry DOI (registry-identity, 9 Dec 2026)
    assert 'openalex.funders.funder_printed_name(funder_name) printed_name' in mentions
    assert 'openalex.funders.funder_name_key(printed_name) name_key' in mentions


def test_reads_no_crossref_funder_id_and_no_ror():
    body = code(SQL).lower()
    for banned in ('funder_doi', 'crossref_funder', '10.13039', 'funderidentifier', 'ror_id'):
        assert banned not in body, banned
