"""TagPdfAwardsIncremental on the shared funder name matcher (oxjob #2373): the funder of each keep-list string found in PDF or
landing-page text is the matcher's final answer for that (work, string), not the keep list row's fixed id.

Step 3 finds the strings as before. Step 3a cuts them into claims in openalex.pdf.funder_claims; the Funder Names
job stages the queue (StageFulltextFunderMentions, source 'fulltext') and answers it; the next run rebuilds staging from the
answered pairs, with the matcher's funder, and steps 3c-5 read staging as before. Step 6c empties the queue of decided pairs.

Contract tests, offline. The behaviour on live data (a day's finds queued, answered by a dev Funder Names chain, linked the
next run with their award rows, compared with the old steps 3b-5 on the same finds) is checked on dev copies before it ships;
see oxjob #2373 (matcher-legs-1130/pdf).
"""
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
STAGE = (ROOT / 'notebooks/awards/StageFulltextFunderMentions.sql').read_text()
PUBMED = (ROOT / 'notebooks/awards/CreatePubmedWorkFunders.sql').read_text()
QUEUE = 'openalex.pdf.funder_claims'
STAGING = 'openalex.pdf.funder_matches_staging'
RESOLUTION = 'openalex.funders.funder_mention_resolution'


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(s.split())


def cell(needle, text=SQL):
    found = [c for c in text.split('-- COMMAND ----------') if needle in code(c)]
    assert len(found) == 1, (needle, len(found))
    return code(found[0])


def statement_index(needle):
    found = [i for i, c in enumerate(CELLS) if needle in code(c)]
    assert len(found) == 1, (needle, found)
    return found[0]


def select_columns(select_sql):
    """The output column names of a flat SELECT list (each item's alias, or its column name)."""
    items, depth, cur = [], 0, ''
    for ch in select_sql:
        depth += ch == '('
        depth -= ch == ')'
        if ch == ',' and depth == 0:
            items.append(cur); cur = ''
        else:
            cur += ch
    items.append(cur)
    return [re.split(r'\s+AS\s+|\.', i.strip())[-1].strip() for i in items]


def test_the_keep_list_finds_strings_and_names_only_what_the_matcher_leaves_undecided():
    """The funder of a link is the matcher's whenever it decides the string; the list's pair stays only when it does not."""
    # read where step 3 turns its strings into patterns, and where a claim the matcher did not decide keeps the list's pair
    reads = [i for i, c in enumerate(CELLS) if 'openalex.common.funder_names_keep' in code(c)]
    # and (the finder, 4 Dec) where step 4 writes a GROBID tag's link under its funder's own keep-list name, and (step 5s,
    # oxjob #2952) where a funder's keep-list names count as its names near a short number (it picks no funder)
    assert reads == [statement_index(f'CREATE OR REPLACE TABLE {STAGING} AS\nWITH funder_regexes AS'),
                     statement_index(f'LEFT JOIN {RESOLUTION} r'),
                     statement_index('INSERT INTO openalex.works.fulltext_work_funders\nWITH kn AS'),
                     statement_index('CREATE OR REPLACE TABLE openalex.pdf.award_short_codes_run AS')], reads
    rebuild = squash(cell(f'INSERT OVERWRITE {STAGING}\nSELECT DISTINCT w.work_id'))
    assert f'FROM {QUEUE} w' in rebuild
    assert "concat('https://openalex.org/F', w.decided_funder_id) AS funder_id, w.decided_funder_id AS funder_id_numeric" in rebuild
    assert "WHERE w.decision IN ('link', 'keep') AND w.decided_funder_id IS NOT NULL" in rebuild
    assert 'w.funder_name' in rebuild   # the string stays the row's funder_name: End 2 End serves a row while its string is kept


def test_staging_keeps_every_column_the_later_steps_read():
    """A pair linked a day after it was found still carries its text and source: steps 3c, 4a/4b and 5 read all_sections and
    source (step 5 matches award numbers in the text), step 4 the display name, ROR and DOI. Same columns, same order as step 3."""
    step3 = code(CELLS[statement_index(f'CREATE OR REPLACE TABLE {STAGING} AS\nWITH funder_regexes AS')])
    step3_cols = select_columns(step3.rsplit('SELECT DISTINCT', 1)[1].split('FROM matched_aliases m', 1)[0])
    rebuild = cell(f'INSERT OVERWRITE {STAGING}\nSELECT DISTINCT w.work_id')
    rebuild_cols = select_columns(rebuild.split('SELECT DISTINCT', 1)[1].split(f'FROM {QUEUE} w', 1)[0])
    assert step3_cols == rebuild_cols == ['work_id', 'all_sections', 'funder_name', 'funder_display_name', 'funder_id',
                                          'funder_id_numeric', 'ror_id', 'doi', 'source'], (step3_cols, rebuild_cols)
    queued = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS'))
    assert ('VALUES (s.mention_id, s.work_id, s.funder_name, s.printed_name, s.sentence, s.grant_numbers, s.all_sections, s.source, '
            's.run_cutoff,') in queued
    assert 'w.all_sections, w.funder_name' in squash(rebuild)   # later steps read the whole text, as today


def test_order_find_queue_decide_rebuild_then_the_old_steps():
    order = [statement_index(n) for n in (
        f'CREATE OR REPLACE TABLE {STAGING} AS\nWITH funder_regexes AS',   # step 3: find the strings
        # the queue's table is made in step 0 (oxjob #2952: step 1r counts its claims; test_tag_pdf_one_door pins it)
        'AS found_strings_check',                                             # a re-parse campaign stops before the queue
        f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS',                # queue this run's finds
        f'LEFT JOIN {RESOLUTION} r',                                        # decide from the matcher's answers
        f'INSERT OVERWRITE {STAGING}\nSELECT DISTINCT w.work_id',          # staging = the answered pairs
        'CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_candidates_run',  # #2712's step 3c, unchanged
        'INSERT INTO openalex.works.fulltext_work_funders',                 # step 4
        'CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging',       # step 5
        f'MERGE INTO {QUEUE} w\nUSING (\n  SELECT q.work_id',               # step 6c: decided works leave the queue
        'UPDATE openalex.pdf.funder_award_parse_checkpoint\nSET window_start = run_cutoff',  # step 6: the window closes
        'AS queue_check',                                                   # step 6d: loud, after the run's writes
    )]
    assert order == sorted(order), order


def test_the_decision_is_the_readers_and_waits_for_an_answer():
    decide = squash(cell(f'LEFT JOIN {RESOLUTION} r'))
    # link exactly when every other reader links (PubMed's leg reads the same table with the same test)
    # a pair moves to another funder only on evidence about this claim: a number owner or a claim verdict, never the name alone
    # (a GROBID tag the keep list lacks has no list pair: it links to the served answer, and step 3c checks it)
    assert ("r.funder_id IS NOT NULL AND r.hold_reason IS NULL AND (r.resolution_path IN ('number owner', 'claim verdict') "
            "OR (q.tag AND kf.fid IS NOT NULL)) AS links") in decide
    assert 'r.funder_id IS NOT NULL AND r.hold_reason IS NULL' in squash(code(PUBMED))
    # the list's pair leaves only when the matcher decides the string: another funder (link) or no funder (drop); unsure or
    # held keeps the list's pair; no stored answer yet waits, and keeps the list's pair after 14 days
    assert "WHEN a.links THEN 'link'" in decide
    # a drop too needs the claim's own evidence: a claim verdict of none / not_a_funder, or the reviewed country hold
    # (a GROBID tag the keep list lacks: dropped once the matcher has answered it without a served funder)
    assert ("WHEN (a.resolution_path = 'claim verdict' AND a.matcher_status IN ('none', 'not_a_funder')) "
            "OR a.hold_reason = 'country_ambiguous_alias' OR (a.tag AND a.matcher_status IS NOT NULL) THEN 'drop'") in decide
    assert "WHEN a.funder_id IS NOT NULL AND a.hold_reason IS NULL THEN 'keep'" in decide
    # an answer is still coming (no final row, or no status with no hold or the matcher's own 'awaiting_matcher'); a rule hold is final
    assert ("WHEN (a.answered IS NULL OR (a.matcher_status IS NULL AND (a.hold_reason IS NULL OR a.hold_reason = 'awaiting_matcher'))) "
            "AND a.found_at >= cp.run_cutoff - CASE WHEN a.tag THEN INTERVAL 3 DAYS ELSE INTERVAL 14 DAYS END "
            "THEN CAST(NULL AS STRING) WHEN a.tag THEN 'drop' ELSE 'keep'") in decide
    assert 'CASE WHEN a.links THEN a.funder_id ELSE a.list_funder_id END AS funder_id' in decide   # 'keep': the list's funder
    assert "CAST(regexp_extract(k.id, 'F(\\\\d+)', 1) AS BIGINT) AS list_funder_id" in decide
    assert decide.index("THEN 'link'") < decide.index("THEN 'drop'") < decide.index("THEN 'keep'") < decide.index("ELSE 'keep'")
    # a decision holds once made: a retry after the matcher's next run never links a second funder for the string
    assert 'WHEN MATCHED AND w.decision IS NULL THEN UPDATE SET' in decide and 'ON w.mention_id = d.mention_id AND w.funder_name = d.funder_name' in decide
    # matcher_status is final.py's stored-answer status (NULL when the matcher has no answer for the name in this context)
    sys.path.insert(0, str(ROOT))
    from utils.funder_matcher import final
    out = final.final_sql('r', 'm', 'c', 'a', 't', 'k')
    assert 'a_status matcher_status' in squash(out) and 'a.status' in out


def test_the_only_country_rule_is_473s_guard_on_the_lists_pairs():
    """The matcher decides the country of what it links; step 3b (acronym twins abroad, #473) still guards the pairs the keep
    list keeps (matcher-legs-2, 30 Nov), and is the only place the tagger reads ROR or the authors' countries."""
    rest = code(''.join(c for c in SQL.split('-- COMMAND ----------') if 'TEMP VIEW distrusted_acronym_matches' not in c))
    assert 'openalex.institutions.ror ' not in rest and 'work_authorships' not in rest


def test_a_work_links_when_all_its_strings_are_decided():
    """Steps 3c, 4a and 4b decide "only a funding sentence / a landing page gave this pair" among a work's rows, so a work's
    strings go through them together, as when they were found in one run. Step 3a's release (oxjob #2373, 9 Dec) holds only
    works whose strings are all decided, and paces them under step 3c's fuses (test_tag_pdf_release_pacing.py)."""
    rebuild = squash(cell(f'INSERT OVERWRITE {STAGING}\nSELECT DISTINCT w.work_id'))
    assert 'LEFT SEMI JOIN openalex.pdf.funder_claims_release_run r ON r.work_id = w.work_id' in rebuild
    release = squash(cell('CREATE OR REPLACE TABLE openalex.pdf.funder_claims_release_run AS'))
    assert f'FROM {QUEUE} GROUP BY work_id HAVING bool_and(decision IS NOT NULL)' in release
    leave = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  SELECT q.work_id'))
    assert 'bool_and(q.decision IS NOT NULL) AND bool_or(r.work_id IS NOT NULL) AS released' in leave and 'GROUP BY q.work_id' in leave


def test_queue_leaves_only_when_decided_or_stale_and_before_the_window_closes():
    leave = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  SELECT q.work_id'))
    assert ('ON w.work_id = d.work_id AND (d.released OR (w.decision IS NULL AND w.found_at < d.run_cutoff - INTERVAL 14 DAYS)) '
            'WHEN MATCHED THEN DELETE') in leave
    alarm = squash(cell('AS queue_check'))   # claims waiting past 5 days fail the run after its writes: never a silent expiry
    assert 'raise_error' in alarm and "w.found_at < cp.run_cutoff - INTERVAL 5 DAYS" in alarm and 'count(*) > 1000' in alarm
    assert 'raise_error' in cell('AS found_strings_check') and 'count(*) > 2000000' in squash(cell('AS found_strings_check'))
    # a failed run's finds come back from the same window and are not queued twice
    queued = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS'))
    assert ('ON w.work_id = s.work_id AND w.funder_name = s.funder_name AND w.printed_name = s.printed_name AND w.sentence = s.sentence '
            'AND w.source = s.source AND w.all_sections = s.all_sections WHEN NOT MATCHED THEN INSERT') in queued
    assert 'WHEN MATCHED' not in queued


def test_writes_only_its_tables():
    writes = set(re.findall(r'\b(?:INSERT INTO|INSERT OVERWRITE|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)',
                            code(SQL)))
    assert writes == {'openalex.works.fulltext_work_funders', 'openalex.pdf.grobid_award_matches',
                      'openalex.pdf.funder_award_parse_checkpoint', 'openalex.pdf.landing_page_funder_checkpoint',
                      'openalex.pdf.landing_page_funder_rows', 'openalex.pdf.pdf_sentence_funder_rows',
                      STAGING, 'openalex.pdf.award_matches_staging', 'openalex.pdf.pdf_sentence_candidates_run',
                      'openalex.pdf.pdf_sentence_checks_run', 'openalex.pdf.pdf_sentence_checks', QUEUE,
                      'openalex.pdf.award_number_candidates_run', 'openalex.pdf.award_number_checks_run',
                      'openalex.pdf.award_number_checks', 'openalex.pdf.funder_sections_run',
                      'openalex.pdf.award_short_codes_run', 'openalex.pdf.award_short_code_drops',
                      'openalex.pdf.grant_doi_mentions_run', 'openalex.pdf.grant_doi_mentions',
                      'openalex.pdf.award_pairing_run', 'openalex.pdf.award_pairing_held',
                      'openalex.pdf.award_pairing_asks_run', 'openalex.pdf.model_asks', 'openalex.pdf.funder_claims_release_run',
                      'openalex.pdf.retag_queue', 'openalex.pdf.retag_queue_run'}, writes
    assert 'openalex.funders.' not in ' '.join(writes)   # it reads the matcher's answers, never writes them


def test_one_mention_id_and_one_queue_shape():
    queued = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS'))
    assert "concat(work_id, ':fulltext:', sha2(concat_ws('|', source, sentence, printed_name), 256)) AS mention_id" in queued
    stage = squash(code(STAGE))   # one mention per claim: (work, sentence, name as printed); the stage reuses the id
    assert f'SELECT DISTINCT mention_id, work_id, printed_name AS funder_name FROM {QUEUE} WHERE decision IS NULL' in stage
    ddl = lambda t: squash(re.search(rf'CREATE TABLE IF NOT EXISTS {re.escape(QUEUE)} \([^)]*\)', squash(code(t))).group(0))
    assert ddl(SQL) == ddl(STAGE)


def test_stage_writes_only_fulltext_mentions():
    writes = re.findall(r'\b(INSERT INTO|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)', code(STAGE))
    assert writes == [('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mentions'), ('CREATE TABLE IF NOT EXISTS', QUEUE),
                      ('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mention_numbers'),
                      ('CREATE TABLE IF NOT EXISTS', 'openalex.funders.funder_mention_context'),
                      ('INSERT INTO', 'openalex.funders.funder_mentions'), ('INSERT INTO', 'openalex.funders.funder_mention_numbers'),
                      ('INSERT INTO', 'openalex.funders.funder_mention_context')], writes
    stage = squash(code(STAGE))
    assert stage.count("REPLACE WHERE source = 'fulltext'") == 3   # never another source's partition
    assert "'fulltext' source" in stage and 'CAST(NULL AS STRING) deposit_ror, true forward' in stage
    other = squash(code((ROOT / 'notebooks/awards/StagePubmedFunderMentions.sql').read_text()))
    ddl = lambda t: re.search(r'CREATE TABLE IF NOT EXISTS openalex\.funders\.funder_mentions \([^)]*\)[^C]*?PARTITIONED BY \(source\)', t).group(0)
    assert ddl(stage) == ddl(other)   # one shape of the shared table


def test_stage_task_runs_before_the_resolver():
    d = yaml.safe_load((ROOT / 'jobs/funder_names.yaml').read_text())
    tasks = {t['task_key']: t for j in d['resources']['jobs'].values() for t in j['tasks']}
    stage = tasks['stage_fulltext_funder_mentions']
    assert stage['notebook_task']['notebook_path'] == 'notebooks/awards/StageFulltextFunderMentions'
    assert stage['depends_on'] == [{'task_key': 'funder_functions'}]
    assert {'task_key': 'stage_fulltext_funder_mentions'} in tasks['funder_resolver']['depends_on']
    # the tagger runs the next day, at 13:00 UTC, in its own job (19:30 UTC is Funder Names)
    tag = yaml.safe_load((ROOT / 'jobs/tag_pdf_awards_incremental.yaml').read_text())
    assert list(tag['resources']['jobs'].values())[0]['schedule']['quartz_cron_expression'] == '0 0 13 * * ?'


def test_the_matcher_is_asked_about_the_name_as_printed():
    """Each place a string occurs is staged with the capitalised words of the same name around it, so the matcher decides the
    body and its country ("Swedish Medical Research Council", "Zhejiang Provincial Natural Science Foundation of China"); a
    heading or sentence word, or another organisation's name ending, cuts it; the row keeps the list's string."""
    queued = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS'))
    assert 'LATERAL VIEW posexplode(split(t.all_sections,' in queued   # cut into sentences once
    assert 'LATERAL VIEW explode(regexp_extract_all(se.sentence, concat(' in queued   # every place, in its sentence
    assert 'unplaced AS (' in queued and 'FROM (SELECT * FROM claims UNION ALL SELECT * FROM unplaced UNION ALL SELECT * FROM tag_claims)' in queued   # never lost
    assert 'Foundation|Fund|Council|Institute|Society|Association|Agency|Trust|Academy|University' in queued
    assert 'Funding|Funded|Funds|Acknowledg' in queued
    rebuild = squash(cell(f'INSERT OVERWRITE {STAGING}\nSELECT DISTINCT w.work_id'))
    assert 'w.funder_name' in rebuild and 'printed_name' not in rebuild   # served rows keep the keep list's string


def test_a_claims_numbers_are_those_written_after_its_name():
    queued = squash(cell(f'MERGE INTO {QUEUE} w\nUSING (\n  WITH s AS'))
    assert 'coalesce(min(o.place_at), length(n.sentence) + 1) - n.place_at - length(n.place)),' in queued
    # a number printed with a space inside it stays one number ("SFRH/BD/ 64470/2009", "167 621")
    assert "'(?<=[/-]) (?=[0-9A-Za-z])', ''), '\\\\b(\\\\d{1,3}) (\\\\d{3})\\\\b', concat(chr(36), '1', chr(36), '2')) AS after_name" in queued
    assert "x -> length(regexp_replace(x, '[^0-9]', '')) >= 3 AND NOT x RLIKE '^(?:19|20)[0-9]{2}$'" in queued   # numbers, not years


def test_grant_numbers_are_judged_only_where_the_rule_flags_them():
    """#2205: the pairing rules alone failed their blinds (30 Nov - 1 Dec); step 5a asks a judge about the numbers they flag
    (its own tests: test_tag_pdf_award_numbers.py)."""
    assert SQL.count('-- Step 5a (oxjob #2205)') == 1


def test_a_printed_name_never_runs_across_and_nor_past_a_body_word():
    """Run 4's blind (30 Nov): "Oslo University Hospital and the University of Oslo" asked about the hospital, and "Oklahoma State
    University Center for Water Research" about its health-sciences centre. The left run takes no "and"; an organisation word
    is added after the string only when the string does not already end in one."""
    claims = squash(code(cell('MERGE INTO openalex.pdf.funder_claims w\nUSING (\n  WITH s AS')))
    assert '(?:(?:of|for|the|de|du|des|für|&)\\\\s+)*' in claims and 'of|for|and|the' not in claims.split('places AS', 1)[1].split('named AS', 1)[0]
    assert "CASE WHEN s.ends_with_body THEN '' ELSE concat('|(?:\\\\s+(?:Research|Foundation" in claims
    assert "s.funder_name RLIKE '(?i)\\\\b(?:Universit\\\\w*|College|Institut\\\\w*|Hospital|School|" in claims
