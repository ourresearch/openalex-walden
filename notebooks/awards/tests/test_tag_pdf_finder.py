"""TagPdfAwardsIncremental, the finder (oxjob #2373, 4 Dec): the tagger also claims every organisation GROBID tags in a PDF's
funding statement that holds none of the keep-list strings found there (source 'pdf_tag'), so the shared matcher answers names
the keep list lacks. Such a claim links to the matcher's served answer, passes step 3c's check (Haiku, with its own fuses), and
is written under its funder's own keep-list name, the name End 2 End serves a paper-text row by."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
STAGE = (ROOT / 'notebooks/awards/StageFulltextFunderMentions.sql').read_text()


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def code(c):
    return '\n'.join(l for l in c.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(code(s).split())


def test_grobid_tags_ride_step_2_and_the_sections_are_read_once():
    view = squash(cell('CREATE OR REPLACE TEMP VIEW funder_sections AS'))
    # the joined text every later step keys on is unchanged: the same tags, joined the same way
    assert 'array_join(funder_tags, \', \') AS funders' in view and 'FROM tagged_xml' in view
    assert "'funder_tags', funder_tags" in view and "'funder_tags', CAST(array() AS ARRAY<STRING>)" in view
    # each read of the view scans the GROBID table again: one materialisation, and step 3 reads it
    readers = [c for c in CELLS if re.search(r'\bFROM funder_sections\b', code(c))]
    assert len(readers) == 1 and 'CREATE OR REPLACE TABLE openalex.pdf.funder_sections_run AS SELECT * FROM funder_sections' in code(readers[0])
    assert 'FROM openalex.pdf.funder_sections_run) fs' in squash(cell('CREATE OR REPLACE TABLE openalex.pdf.funder_matches_staging AS'))


def test_a_tag_the_keep_list_lacks_becomes_its_own_claim():
    claims = squash(cell('MERGE INTO openalex.pdf.funder_claims w\nUSING (\n  WITH s AS'))
    tags = claims[claims.index('tags AS ('):claims.index('texts AS (')]
    # explode in a subquery: Spark takes no JOIN after a LATERAL VIEW
    assert ("FROM (SELECT DISTINCT f.work_id, f.all_sections, trim(t) AS tag FROM openalex.pdf.funder_sections_run f "
            "LATERAL VIEW explode(f.funder_tags) x AS t WHERE f.source = 'pdf') e") in tags
    # a tag holding a keep-list string found in the same PDF is already claimed from that string
    assert 'LEFT ANTI JOIN (SELECT DISTINCT work_id, lower(funder_name) AS found FROM s) k' in tags
    assert 'ON k.work_id = e.work_id AND instr(lower(e.tag), k.found) > 0' in tags
    assert 'WHERE length(e.tag) BETWEEN 2 AND 150' in tags
    tc = claims[claims.index('tag_claims AS ('):]
    assert "'pdf_tag' AS source" in tc and 'g.name AS printed_name' in tc and 'CAST(array() AS ARRAY<STRING>) AS grant_numbers' in tc
    # the matcher reads the name with GROBID's XML entities decoded; the sentence is found with the tag as the text prints it
    assert "'&amp;', '&') AS name" in tags and 'instr(lower(se.sentence), lower(g.tag)) > 0' in tc
    # its sentence: the first one printing it after GROBID's tag list at the head of the text
    assert "min_by(se.sentence, named_struct('head', se.sentence_no = 0, 'no', se.sentence_no))" in tc
    assert 'UNION ALL SELECT * FROM tag_claims' in claims


def test_a_tag_claim_links_to_the_matchers_served_answer_or_drops():
    decide = squash(cell('LEFT JOIN openalex.funders.funder_mention_resolution r'))
    assert "bool_or(source = 'pdf_tag') AS tag" in decide
    # only to a funder with a keep-list name (End 2 End serves a paper-text row only under one): otherwise it never reaches step 3c,
    # the logs or the award match (the replay of 4 Dec: 1,698 pairs logged and 631 award rows for links step 4 did not write)
    assert "OR (q.tag AND kf.fid IS NOT NULL)) AS links" in decide and 'CASE WHEN a.links THEN a.funder_id ELSE a.list_funder_id END' in decide
    assert "FROM openalex.common.funder_names_keep) kf ON kf.fid = r.funder_id" in decide
    assert "OR (a.tag AND a.matcher_status IS NOT NULL) THEN 'drop'" in decide
    # a tag has no list pair to keep: unanswered after 3 days (it holds its work's list links meanwhile), it drops
    assert "a.found_at >= cp.run_cutoff - CASE WHEN a.tag THEN INTERVAL 3 DAYS ELSE INTERVAL 14 DAYS END" in decide
    assert "(a.hold_reason IS NULL OR a.hold_reason = 'awaiting_matcher')" in decide   # a rule hold is final: decided now
    assert "THEN CAST(NULL AS STRING) WHEN a.tag THEN 'drop' ELSE 'keep'" in decide


def test_step_3c_checks_tag_links_on_haiku_with_its_own_fuses():
    check = squash(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS'))
    assert "ai_query('databricks-claude-sonnet-5-5', prompt, failOnError => false) AS out FROM prompts WHERE src = 'pdf_sentence'" in check
    # oxjob #2737's open sentences go to Opus
    assert ("ai_query('databricks-claude-opus-5-5', prompt, failOnError => false) AS out FROM prompts "
            "WHERE src = 'pdf_sentence_open'") in check
    assert "ai_query('databricks-claude-haiku-5-5', prompt, failOnError => false) AS out FROM prompts WHERE src = 'pdf_tag'" in check
    fuse = squash(cell('AS volume_check'))
    assert "> 30000" in fuse and "WHEN max(t.list_dollars) > 10" in fuse
    assert "sum((length(all_sections) + 3000) / 3 * 0.10 / 1000000 + 400 * 0.50 / 1000000)" in fuse
    # oxjob #2737: the open sentences' Opus checks have their own fuse
    assert "WHEN max(o.open_list_dollars) > 60" in fuse
    assert ("sum((length(all_sections) + 3000) / 3 * 4.0 / 1000000 + 100 * 20.0 / 1000000), 0) AS open_list_dollars FROM "
            "(SELECT DISTINCT work_id, all_sections FROM openalex.pdf.pdf_sentence_candidates_run WHERE src = 'pdf_sentence_open')") in fuse
    cands = squash(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_candidates_run AS'))
    assert 'first(s.source) AS src' in cands


def test_kyles_rule_is_a_switch_and_disclaimers_and_disclosures_stay_no():
    # off for now (cos-1203, 4 Dec): its extra links were 12 of 18 right on the finder's blind
    assert 'CREATE OR REPLACE TEMP VIEW step3c_settings AS SELECT false AS help_counts' in squash(cell('step3c_settings AS SELECT'))
    check = squash(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS'))
    # with the switch on, help without money and facilities count (DIRECTION-19NOV.md Round 4); off, #2712's money-only clauses
    assert "CASE WHEN st.help_counts THEN '' ELSE 'a person''s or a group''s help, permission or data without money; ' END" in check
    # a facility or data source the text thanks counts; its own sponsors never do (the finder's blind, 4 Dec: Merck for ADNI's data)
    assert ("CASE WHEN st.help_counts THEN 'the sponsors of a facility, survey, cohort or data source the text names (the facility "
            "or source itself counts; its sponsors do not); ' ELSE 'a facility or survey whose own sponsors are named; ' END") in check
    # either way: competing-interest and financial disclosures, and disclaimers, are no
    assert 'a conflict-of-interest, competing-interest or financial disclosure, or a disclosure of company ties;' in check
    assert ("a disclaimer that the work is not the organisation''s view or responsibility (\"does not necessarily represent the "
            "official views of the National Institutes of Health\"") in check


def test_a_tag_link_is_written_under_its_funders_keep_list_name():
    step4 = squash(cell('INSERT INTO openalex.works.fulltext_work_funders\nWITH kn AS'))
    assert ("max_by(k.name, named_struct('display', coalesce(k.name = fa.display_name, false), 'lower', k.name RLIKE '[a-z]', "
            "'len', length(k.name), 'name', k.name)) AS name") in step4
    assert "CASE WHEN s.source = 'pdf_tag' THEN kn.name ELSE s.funder_name END AS funder_name" in step4
    assert "WHERE s.source <> 'pdf_tag' OR kn.name IS NOT NULL" in step4


def test_the_stage_gives_a_tag_no_keep_list_string():
    assert "max(CASE WHEN source <> 'pdf_tag' THEN funder_name END) list_string" in ' '.join(STAGE.split())


def _claim_ctes():
    """The step 3a claims MERGE's CTEs, parsed from the notebook (Spark SQL), by name."""
    sqlglot = __import__('pytest').importorskip('sqlglot')
    merge = sqlglot.parse_one(code(cell('MERGE INTO openalex.pdf.funder_claims w\nUSING (\n  WITH s AS')).strip().rstrip(';'),
                              read='databricks')
    return {c.alias: c.this for c in merge.find(sqlglot.exp.With).expressions}


def test_tag_claims_line_up_with_the_other_claims():
    """UNION ALL matches columns by position: the finder's claims carry the same columns in the same order."""
    ctes = _claim_ctes()
    names = lambda q: [e.alias_or_name for e in q.selects]
    assert names(ctes['tag_claims']) == names(ctes['claims']) == names(ctes['unplaced']), (
        names(ctes['tag_claims']), names(ctes['claims']))


def test_the_finder_claims_each_tag_the_keep_list_strings_missed_in_duckdb():
    """The notebook's s, tags, texts and tag_claims CTEs on DuckDB. DuckDB's regexes take no lookbehind, so the sentence split
    (unchanged by the finder, tested in test_tag_pdf_funding_sentences.py) is a plain one written for DuckDB: a sentence ends
    at '.' or ';' before a space and keeps its stop, numbered from 0 as posexplode numbers it."""
    pytest = __import__('pytest')
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    ctes = _claim_ctes()
    duck = {name: ctes[name].sql(dialect='duckdb') for name in ('s', 'tags', 'texts', 'tag_claims')}
    duck['sentences'] = ("SELECT t.work_id, t.all_sections, t.source, u.i - 1 AS sentence_no, "
                         "trim(string_split(regexp_replace(t.all_sections, '([.;])\\s+', '\\1' || chr(1), 'g'), chr(1))[u.i]) AS sentence "
                         "FROM texts t CROSS JOIN LATERAL (SELECT unnest(range(1, len(string_split(regexp_replace("
                         "t.all_sections, '([.;])\\s+', '\\1' || chr(1), 'g'), chr(1))) + 1)) AS i) u")
    q = ('WITH ' + ', '.join(f'{n} AS ({duck[n]})' for n in ('s', 'tags', 'texts', 'sentences', 'tag_claims')) +
         ' SELECT work_id, funder_name, source, sentence, printed_name, grant_numbers FROM tag_claims')
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    con.execute('CREATE SCHEMA openalex.pdf')
    con.execute('CREATE TABLE openalex.pdf.funder_award_parse_checkpoint (run_cutoff TIMESTAMP)')
    con.execute("INSERT INTO openalex.pdf.funder_award_parse_checkpoint VALUES ('2026-12-04 13:00:00')")
    con.execute('CREATE TABLE openalex.pdf.funder_matches_staging (work_id BIGINT, funder_name VARCHAR, all_sections VARCHAR, source VARCHAR)')
    con.execute('CREATE TABLE openalex.pdf.funder_sections_run (work_id BIGINT, all_sections VARCHAR, source VARCHAR, funder_tags VARCHAR[])')
    w1 = ('National Institutes of Health, Carlsberg Foundation, the national institutes of health (NIH) Acknowledgements. '
          'This work was supported by the National Institutes of Health. We thank the Carlsberg Foundation for a grant.')
    w2 = ('FP7, X, Stella &amp; Henry Hoenig Endowment The authors thank colleagues. '
          'Support came from the Stella &amp; Henry Hoenig Endowment. No funding sentence names FP7 again.')
    con.execute('INSERT INTO openalex.pdf.funder_sections_run VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)', [
        1, w1, 'pdf', ['National Institutes of Health', 'Carlsberg Foundation', 'the national institutes of health (NIH)'],
        2, w2, 'pdf', ['FP7', 'X', 'Stella &amp; Henry Hoenig Endowment'],
        3, 'Wellcome Trust funded this.', 'landing_page', ['Wellcome Trust']])   # only a PDF's tags are claimed
    con.execute("INSERT INTO openalex.pdf.funder_matches_staging VALUES (1, 'National Institutes of Health', ?, 'pdf')", [w1])
    got = sorted(con.execute(q).fetchall())
    assert got == [
        # a tag none of the PDF's keep-list strings is inside: its own claim, with the sentence that prints it after the tag list
        (1, 'Carlsberg Foundation', 'pdf_tag', 'We thank the Carlsberg Foundation for a grant.', 'Carlsberg Foundation', []),
        # printed nowhere after the tag list: the head of the text (the tag list and the first sentence) is its sentence
        (2, 'FP7', 'pdf_tag', 'No funding sentence names FP7 again.', 'FP7', []),
        # GROBID's entities: the matcher reads the decoded name. The sentence split cuts after an entity's ';' before a capital
        # (as the notebook's does), so no sentence holds the whole tag and the text is its context
        (2, 'Stella & Henry Hoenig Endowment', 'pdf_tag', w2, 'Stella & Henry Hoenig Endowment', []),
    ], got   # "X" is too short; both NIH tags hold the keep-list string found in that PDF; landing pages carry no tags
