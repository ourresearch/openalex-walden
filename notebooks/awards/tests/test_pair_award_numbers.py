"""TagPdfAwardsIncremental step 5p (oxjob #2952): each grant number goes to the funder the text names nearest before it in its clause.

Offline tests of notebooks/awards/pairing/pair_award_numbers.py, the body of openalex.pdf.pair_award_numbers. The texts are the
shapes seen on the 11 Dec 2026 run (a 1/8 sample, 15,584 candidates) and in gold v1. Measured effect: oxjob #2952
GOLD-REPLAY-1211.md (PDF leg, gold b1-b4: in-text precision 81.4% -> 90.1%, recall 63.8% -> 61.0% with the model check right).
"""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'notebooks' / 'awards' / 'pairing'))
from pair_award_numbers import pair_award_numbers  # noqa: E402

NIH, AHA, SNSF, NSFC, FUJIAN, DOE, PNNL, BATTELLE, NRF, MOE, NKFIH, OTKA, ANR, VEGA = range(1, 15)


def run(text, anchors, cands, lineage=()):
    """cands: {(funder, number): 'own' | 'fits' | 'note'} -> {(funder, number): verdict}"""
    rows = [(f, n, kind == 'own', kind == 'fits', True) for (f, n), kind in cands.items()]
    return {(r['funder_id'], r['funder_award_id']): r['verdict'] for r in pair_award_numbers(text, anchors, rows, list(lineage))}


def test_each_number_goes_to_the_funder_named_before_it():
    t = ('This work was supported by the National Institutes of Health (R01HL123456) and the American Heart Association '
         '(19TPA34850000).')
    v = run(t, [('National Institutes of Health', NIH), ('American Heart Association', AHA)],
            {(NIH, 'R01HL123456'): 'note', (AHA, 'R01HL123456'): 'note', (NIH, '19TPA34850000'): 'note', (AHA, '19TPA34850000'): 'note'})
    assert v == {(NIH, 'R01HL123456'): 'keep', (AHA, 'R01HL123456'): 'judge', (NIH, '19TPA34850000'): 'judge', (AHA, '19TPA34850000'): 'keep'}


def test_a_note_made_record_is_never_the_reason_a_number_attaches():
    # another funder's own feed holding the same digits does not move a number the text gives to its neighbour
    t = 'Funded by the National Natural Science Foundation of China (82170301). Data from the NIH archive.'
    v = run(t, [('National Natural Science Foundation of China', NSFC), ('NIH', NIH)],
            {(NSFC, '82170301'): 'note', (NIH, '82170301'): 'note'})
    assert v == {(NSFC, '82170301'): 'keep', (NIH, '82170301'): 'judge'}


def test_the_text_against_a_funders_own_records_is_asked():
    t = 'We thank the American Heart Association (2001234) for support.'
    v = run(t, [('American Heart Association', AHA), ('NIH', NIH)], {(AHA, '2001234'): 'note', (NIH, '2001234'): 'own'})
    assert v[(AHA, '2001234')] == 'keep' and v[(NIH, '2001234')] == 'judge'


def test_an_unlisted_label_after_the_funders_own_numbers_is_asked():
    # W2996373285: "SFARI 206574" under SNSF, whose own feed has an unrelated grant 206574
    t = 'This work was supported by the Swiss National Science Foundation (grant 310030_189102) and SFARI 206574.'
    v = run(t, [('Swiss National Science Foundation', SNSF)], {(SNSF, '310030_189102'): 'own', (SNSF, '206574'): 'own'})
    assert v == {(SNSF, '310030_189102'): 'keep', (SNSF, '206574'): 'judge'}


def test_a_numbers_own_prefix_or_an_authors_initials_is_not_a_label():
    t = 'Supported by the US National Science Foundation under Grant Nos. CNS-1646305, CNS-1740897 and CNS-1740916.'
    v = run(t, [('US National Science Foundation', NIH)], {(NIH, '1740916'): 'note'})
    assert v == {(NIH, '1740916'): 'keep'}


def test_one_name_for_two_funders_is_split_by_own_records_or_asked():
    t = 'Supported by the Natural Science Foundation of China (42071234).'
    both = [('Natural Science Foundation of China', NSFC), ('Natural Science Foundation of China', FUJIAN)]
    assert run(t, both, {(NSFC, '42071234'): 'fits', (FUJIAN, '42071234'): 'note'}) == {(NSFC, '42071234'): 'keep', (FUJIAN, '42071234'): 'judge'}
    assert set(run(t, both, {(NSFC, '42071234'): 'note', (FUJIAN, '42071234'): 'note'}).values()) == {'judge'}


def test_a_parent_named_right_before_keeps_it_but_lineage_is_not_transitive():
    # "DOE Office of Science" keeps DOE, but Battelle does not get DOE's contract through PNNL
    t = 'Pacific Northwest National Laboratory is operated by Battelle for the DOE Office of Science under contract DE-AC05-76RL01830.'
    v = run(t, [('Pacific Northwest National Laboratory', PNNL), ('Battelle', BATTELLE), ('DOE', DOE), ('Office of Science', 99)],
            {(DOE, 'DE-AC05-76RL01830'): 'own', (BATTELLE, 'DE-AC05-76RL01830'): 'note'}, lineage=[(99, DOE), (PNNL, DOE)])
    assert v == {(DOE, 'DE-AC05-76RL01830'): 'keep', (BATTELLE, 'DE-AC05-76RL01830'): 'judge'}


def test_x_funded_by_y_is_asked_and_x_through_y_goes_to_the_issuer():
    t = 'This research was supported by the National Research Foundation of Korea funded by the Ministry of Education (2022R1I1A2054294).'
    v = run(t, [('National Research Foundation of Korea', NRF), ('Ministry of Education', MOE)],
            {(NRF, '2022R1I1A2054294'): 'note', (MOE, '2022R1I1A2054294'): 'note'})
    assert set(v.values()) == {'judge'}
    # a parent through its own programme: both keep it
    t = 'This research has been supported by the National Research Development and Innovation Office (NKFIH) through the OTKA Grants FK131944.'
    a = [('National Research Development and Innovation Office', NKFIH), ('NKFIH', NKFIH), ('OTKA', OTKA)]
    v = run(t, a, {(NKFIH, 'FK131944'): 'note', (OTKA, 'FK131944'): 'note'}, lineage=[(OTKA, NKFIH)])
    assert v == {(NKFIH, 'FK131944'): 'keep', (OTKA, 'FK131944'): 'keep'}
    assert set(run(t, a, {(NKFIH, 'FK131944'): 'note', (OTKA, 'FK131944'): 'note'}).values()) == {'judge'}
    # unrelated bodies: the one whose own records hold it, else the model (15 Dec reviews, step 5a's Carolina Population Center)
    t = 'This work also received support from the Carolina Population Center through NIH grant P2C HD050924.'
    a = [('Carolina Population Center', 60), ('NIH', NIH)]
    assert run(t, a, {(60, 'P2C HD050924'): 'note', (NIH, 'P2C HD050924'): 'own'}) == {(60, 'P2C HD050924'): 'judge', (NIH, 'P2C HD050924'): 'keep'}
    assert set(run(t, a, {(60, 'P2C HD050924'): 'note', (NIH, 'P2C HD050924'): 'note'}).values()) == {'judge'}
    t = 'Supported by the NIH through the University of Michigan (grant R01HL123456).'
    v = run(t, [('NIH', NIH), ('University of Michigan', 61)], {(NIH, 'R01HL123456'): 'own', (61, 'R01HL123456'): 'note'})
    assert v == {(NIH, 'R01HL123456'): 'keep', (61, 'R01HL123456'): 'judge'}


def test_the_15_dec_reviews_wrong_keeps_are_asked():
    # Neon's and Codex's sentences, reproduced by cos-1215-pm at df91a699: each kept a link under the wrong funder
    both = [('NIH', NIH), ('American Heart Association', AHA)]
    c = {(NIH, 'R01HL123456'): 'own', (AHA, 'R01HL123456'): 'note', (NIH, '19TPA34850000'): 'note', (AHA, '19TPA34850000'): 'note'}
    want = {(NIH, 'R01HL123456'): 'keep', (AHA, 'R01HL123456'): 'judge', (NIH, '19TPA34850000'): 'judge', (AHA, '19TPA34850000'): 'judge'}
    assert run('This work was supported by the NIH and the American Heart Association, grants R01HL123456 and 19TPA34850000.', both, c) == want
    assert run('This work was supported by the NIH and the American Heart Association (R01HL123456, 19TPA34850000).', both, c) == want
    assert run('This work was supported by the Swiss National Science Foundation and SFARI 206574.',
               [('Swiss National Science Foundation', SNSF)], {(SNSF, '206574'): 'note'}) == {(SNSF, '206574'): 'judge'}
    assert run('This work was supported by the NIH, and by the Simons Foundation under its 2021 pilot award 206574.',
               [('NIH', NIH)], {(NIH, '206574'): 'note'}) == {(NIH, '206574'): 'judge'}
    assert set(run('Funded by the NIH\x3b grant 19TPA34850000 was awarded by the American Heart Association.', both,
                   {(NIH, '19TPA34850000'): 'note', (AHA, '19TPA34850000'): 'note'}).values()) == {'judge'}
    # a number one funder holds and another only fits by format, in a clause with no funder: the holder keeps it
    t = 'This work was funded by the NIH and the NSF.\nGrant R01HL123456 supported the imaging.'
    v = run(t, [('NIH', NIH), ('NSF', 62)], {(NIH, 'R01HL123456'): 'own', (62, 'R01HL123456'): 'fits'})
    assert v == {(NIH, 'R01HL123456'): 'keep', (62, 'R01HL123456'): 'judge'}
    # the recipient of the support, not its issuer (step 5a's LAQV/REQUIMTE)
    t = 'We thank FCT/MCTES for the financial support to the LAQV/REQUIMTE (UIDB/50006/2020).'
    assert set(run(t, [('FCT', 63), ('LAQV', 64)], {(63, 'UIDB/50006/2020'): 'note', (64, 'UIDB/50006/2020'): 'note'}).values()) == {'judge'}
    # Codex's second read (15 Dec): a bracket after the unlisted label, an unlisted body after a list that records would split,
    # an issuer named after the number with no funder before it
    assert run('This work was supported by the Swiss National Science Foundation and SFARI (206574).',
               [('Swiss National Science Foundation', SNSF)], {(SNSF, '206574'): 'own'}) == {(SNSF, '206574'): 'judge'}
    t = 'This work was supported by the NIH and the NSF, and by the Simons Foundation under its 2021 pilot award 206574.'
    assert set(run(t, [('NIH', NIH), ('NSF', 62)], {(NIH, '206574'): 'note', (62, '206574'): 'own'}).values()) == {'judge'}
    t = 'This study was funded by the American Heart Association. Grant R01HL123456 has been awarded by the NIH.'
    assert run(t, both, {(NIH, 'R01HL123456'): 'note', (AHA, 'R01HL123456'): 'fits'}) == \
        {(NIH, 'R01HL123456'): 'keep', (AHA, 'R01HL123456'): 'judge'}
    # a holder found only inside another funder's name keeps nothing by itself: both are asked
    t = 'Supported by the National Science Foundation of China.\nProject 12345678 funded the work.'
    a = [('National Science Foundation of China', NSFC), ('National Science Foundation', 62)]
    assert set(run(t, a, {(NSFC, '12345678'): 'fits', (62, '12345678'): 'own'}).values()) == {'judge'}
    # still kept: a funder's own bracketed numbers, and a division's label inside the funder's bracket
    assert run('Supported by the NSF (DMR 1234567).', [('NSF', 62)], {(62, '1234567'): 'note'}) == {(62, '1234567'): 'keep'}


def test_a_number_that_starts_with_a_funders_name_is_its_own_only_when_no_funder_comes_before():
    t = 'The second author was supported by the grant VEGA 1/0727/22 of Slovak Ministry of Education.'
    assert run(t, [('VEGA', VEGA), ('Slovak Ministry of Education', MOE)], {(VEGA, 'VEGA 1/0727/22'): 'note'}) == {(VEGA, 'VEGA 1/0727/22'): 'keep'}
    t = 'Support from PSL Research University (ANR-10-IDEX-0001-02 PSL, SuperLINE project) is acknowledged.'
    v = run(t, [('PSL Research University', 50), ('ANR', ANR)], {(50, 'ANR-10-IDEX-0001-02'): 'note'})
    assert v == {(50, 'ANR-10-IDEX-0001-02'): 'keep'}


def test_semicolons_do_not_cut_a_bracketed_list_and_sentences_do():
    t = 'Funded by the European Research Council (ConnectToBrain; grant agreement No 810377). The NIH had no role.'
    v = run(t, [('European Research Council', AHA), ('NIH', NIH)], {(AHA, '810377'): 'note', (NIH, '810377'): 'note'})
    assert v == {(AHA, '810377'): 'keep', (NIH, '810377'): 'judge'}


def test_a_number_with_no_funder_in_its_clause_keeps_only_with_own_records_or_a_sole_funder():
    t = 'We acknowledge the National Science Centre. Project 2019/35/B/ST5/01234 provided the samples.'
    assert run(t, [('National Science Centre', NIH)], {(NIH, '2019/35/B/ST5/01234'): 'note'}) == {(NIH, '2019/35/B/ST5/01234'): 'keep'}
    t = 'We acknowledge the National Science Centre and the NIH. Project 2019/35/B/ST5/01234 provided the samples.'
    v = run(t, [('National Science Centre', 1), ('NIH', 2)], {(1, '2019/35/B/ST5/01234'): 'fits', (2, '2019/35/B/ST5/01234'): 'note'})
    assert v == {(1, '2019/35/B/ST5/01234'): 'keep', (2, '2019/35/B/ST5/01234'): 'judge'}


def test_a_place_inside_a_doi_counts_only_when_there_is_no_other():
    t = ('The Foundation for Science and Technology funded UIDB/04625/2020 at CERIS (DOI: 10.54499/UIDB/04625/2020). '
         'Instituto de Telecomunicacoes thanks its staff.')
    v = run(t, [('Foundation for Science and Technology', 1), ('Instituto de Telecomunicacoes', 2)],
            {(1, 'UIDB/04625/2020'): 'note', (2, 'UIDB/04625/2020'): 'note'})
    assert v == {(1, 'UIDB/04625/2020'): 'keep', (2, 'UIDB/04625/2020'): 'judge'}


def test_the_body_has_no_semicolon_and_the_function_notebook_is_current():
    assert ';' not in (ROOT / 'notebooks/awards/pairing/pair_award_numbers.py').read_text()
    r = subprocess.run([sys.executable, str(ROOT / 'scripts/build_pair_award_numbers.py'), '--check'], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_no_funder_lists():
    body = (ROOT / 'notebooks/awards/pairing/pair_award_numbers.py').read_text()
    import re
    assert not re.search(r'\b43\d{8}\b|F\d{6,}', body)   # one general rule: no funder ids


# ---- the tagger's step 5p cells (contract tests on the notebook text)
import re as _re

SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')


def _code(text):
    return ' '.join(' '.join(l for l in text.splitlines() if not l.strip().startswith('--')).split())


def _cell(needle):
    found = [c for c in CELLS if needle in _code(c)]
    assert len(found) == 1, (needle, len(found))
    return _code(found[0])


def test_step_5p_runs_after_steps_5_and_5s_and_before_5a_and_5b():
    # 5s first: a short code it drops is never paired, held or asked (the model-filed pairs would skip 5s otherwise)
    at = lambda s: SQL.index(s)
    assert (at('CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging AS') < at('CREATE OR REPLACE TABLE openalex.pdf.award_short_codes_run AS')
            < at('FROM openalex.pdf.award_short_codes_run WHERE NOT keep) r')
            < at('CREATE OR REPLACE TABLE openalex.pdf.award_pairing_run AS') < at('CREATE OR REPLACE TABLE openalex.pdf.award_number_candidates_run AS')
            < at('INSERT INTO openalex.pdf.grobid_award_matches'))


def test_step_5p_reads_the_text_step_5_matched_and_the_names_3c_kept():
    c = _cell('CREATE OR REPLACE TABLE openalex.pdf.award_pairing_run AS')
    assert 't.all_sections AS section_text' in c and 'funder_sections_run' not in c   # the text step 5 matched, as measured
    assert 'FROM openalex.pdf.funder_matches_staging' in c
    assert 'pdf_sentence_checks_run' not in c   # names 3c rejected are not boundaries (they took right numbers, 11 Dec)
    assert 'openalex.pdf.pair_award_numbers(section_text, anchors, cands, lineage)' in c
    # a note-made record is not "own"
    assert "WHERE NOT coalesce(oa.provenance IN ('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders'), false)" in c
    assert 'g.paper_id IS NULL AS is_new' in c
    assert not _re.search(r'\b43\d{8}\b|F\d{6,}', c)


def test_step_5p_removes_only_new_pairs_it_holds_after_the_fuse():
    assert 'award_pairing_drops' not in SQL and "verdict = 'drop'" not in SQL   # the rule never drops by itself (12 Dec ruling)
    hold = SQL.index('MERGE INTO openalex.pdf.award_pairing_held h')
    rm = SQL.index("WHERE r.verdict = 'judge' AND r.is_new) r")
    fuse = SQL.index('step_5p_fuse')
    assert fuse < hold < rm
    c = _cell('MERGE INTO openalex.pdf.award_matches_staging p USING (SELECT DISTINCT r.work_id, r.funder_id, r.funder_award_id, r.all_sections FROM openalex.pdf.award_pairing_run r')
    assert 'AND p.all_sections = r.all_sections WHEN MATCHED THEN DELETE' in c
    # only what the hold took: a judged pair whose text has no organisation for the question stays for 5a and 5b
    assert 'LEFT SEMI JOIN openalex.pdf.award_pairing_held h' in c


def test_step_5p_fuse_stops_an_abnormal_night():
    c = _cell('step_5p_fuse')
    assert "count_if(verdict = 'judge' AND is_new) > greatest(5000, 0.7 * count_if(is_new))" in c
    # above any backlog (the name matcher missing nights, the backfills' queue), which the ask's 25,000 takes in turn (oxjob #2952, one door)
    assert "count(DISTINCT CASE WHEN verdict = 'judge' AND is_new THEN sha2(concat(work_id, ':', all_sections), 256) END) > 100000" in c
    assert 'LEFT ANTI JOIN openalex.pdf.award_pairing_held h' in c
    assert SQL.index('CREATE TABLE IF NOT EXISTS openalex.pdf.award_pairing_held') < SQL.index('step_5p_fuse')


def test_the_rule_keeps_or_asks_and_says_why():
    def why(text, anchors, rows):
        return {(r['funder_id'], r['funder_award_id']): (r['verdict'], r['why']) for r in pair_award_numbers(text, anchors, rows, [])}
    t = ('This work was supported by the National Institutes of Health (R01HL123456) and the American Heart Association '
         '(19TPA34850000).')
    got = why(t, [('National Institutes of Health', NIH), ('American Heart Association', AHA)],
              [(NIH, 'R01HL123456', False, False, True), (AHA, 'R01HL123456', False, False, True)])
    assert got[(NIH, 'R01HL123456')][0] == 'keep'
    assert got[(AHA, 'R01HL123456')][0] == 'judge' and got[(AHA, 'R01HL123456')][1].startswith('other_')   # R-named: asked
    t = 'We acknowledge the National Science Centre and the NIH. Project 2019/35/B/ST5/01234 provided the samples.'
    got = why(t, [('National Science Centre', 1), ('NIH', 2)],
              [(1, '2019/35/B/ST5/01234', False, True, True), (2, '2019/35/B/ST5/01234', False, False, True)])
    assert got == {(1, '2019/35/B/ST5/01234'): ('keep', 'orphan_own'), (2, '2019/35/B/ST5/01234'): ('judge', 'orphan_unbacked')}


def test_the_job_publishes_the_function_before_the_tagger():
    y = (ROOT / 'jobs/tag_pdf_awards_incremental.yaml').read_text()
    assert y.index('task_key: Pair_Award_Numbers_Function') < y.index('task_key: Tag_Pdf_Awards_Incremental')
    assert 'notebook_path: notebooks/awards/PairAwardNumbersFunction' in y
    assert '- task_key: Pair_Award_Numbers_Function' in y.split('task_key: Tag_Pdf_Awards_Incremental')[1]   # depends_on


# ---- step 5p's model question and its answers (notebooks/awards/pairing/apply_answers.py)
import apply_answers as AA  # noqa: E402


def test_the_answer_lines_parse_to_issuers_other_or_unclear():
    got = AA.parse_answer('1: O2\n2: O1, O3\n3: other\n4: unclear\n5: maybe\n6: none\n9: O1', 6)
    assert got == {1: ('orgs', [2]), 2: ('orgs', [1, 3]), 3: ('other', []), 4: ('unclear', []), 6: ('none', [])}
    # a model may explain first; the answer lines come last and the last line for a number wins
    said = 'TED 67/2023 is given as the Ministry of Health number, so the answer is "other".\n\n1: other'
    assert AA.parse_answer(said, 1) == {1: ('other', [])}
    assert AA.parse_answer('1. The number 1 looks like O1 at first.\n1: O2', 1) == {1: ('orgs', [2])}
    assert AA.parse_answer(None, 3) == {}
    # only an answer line counts: a note after the answers names organisations but is not one (1 of 5,858 real lines)
    said = '1: O2\n2: O6, O7\n\n- 2: O6 is the ministry, O7 its agency, both named with it'
    assert AA.parse_answer(said, 2) == {1: ('orgs', [2]), 2: ('orgs', [6, 7])}
    assert AA.parse_answer('**1**: O3\n2. none\n3) O1, other', 3) == {1: ('orgs', [3]), 2: ('none', []), 3: ('orgs', [1])}
    assert AA.parse_answer('1: other (not O2)\n2: O1, not O2', 2) == {}   # neither is an answer line: asked again
    # the last complete block is the answer: a note after it that repeats a line does not change it
    assert AA.parse_answer('1: O1\n2: O2\n\nNotes\n- 1: O2', 2) == {1: ('orgs', [1]), 2: ('orgs', [2])}
    assert AA.parse_answer('1: O1\n2: O2\n\n1: O3\n2: O3', 2) == {1: ('orgs', [3]), 2: ('orgs', [3])}


def test_a_pair_is_filed_only_when_the_answer_names_its_funder_or_a_parent_or_child():
    orgs = [10, 20, 30]
    assert AA.verdict(('orgs', [2]), orgs, 20, set()) == 'yes'
    assert AA.verdict(('orgs', [1, 3]), orgs, 20, set()) == 'no'
    assert AA.verdict(('orgs', [1]), orgs, 20, {(20, 10)}) == 'yes'           # its parent (step 5a's rule)
    assert AA.verdict(('other', []), orgs, 20, set()) == 'no'
    assert AA.verdict(('unclear', []), orgs, 20, set()) == 'no'
    assert AA.verdict(('none', []), orgs, 20, set()) == 'no'
    assert AA.verdict(('orgs', [7]), orgs, 20, set()) is None                  # names no listed organisation: no answer
    assert AA.verdict(None, orgs, 20, set()) is None


def test_the_filed_pairs_go_through_step_5b_verbatim():
    head = '-- Step 5b: drop cut-short numbers -> INSERT work-award pairs'
    i = SQL.index('INSERT INTO openalex.pdf.grobid_award_matches', SQL.index(head))
    step5b = SQL[i:SQL.index('-- COMMAND', i)]

    def tokens(s):
        s = _re.sub(r'--[^\n]*', '', s)
        return _re.findall(r"'(?:[^'\\]|\\.)*'|\w+|[^\s\w]", s.rstrip().rstrip(';'))
    assert tokens(step5b) == tokens(AA.STEP_5B)
    q = AA.statements()
    filed = [s for s in q if s.startswith('INSERT INTO openalex.pdf.grobid_award_matches')]
    assert len(filed) == 1 and 'award_matches_staging' not in filed[0] and filed[0].count('pairing_yes') == 2
    assert 'JOIN pairing_nest l' in filed[0]
    # the cut-short rule sees every longer number offered to the funder in the text, as it was when the pair was held, and the
    # links filed before tonight's run (tests/test_pair_award_sql.py runs both)
    assert 'JOIN openalex.pdf.award_pairing_run l' in step5b
    assert 'explode(longer)' in next(x for x in q if 'TEMP VIEW pairing_nest' in x)
    assert filed[0].count('pairing_history') == 1 and 'LEFT ANTI JOIN openalex.pdf.grobid_award_matches g' in filed[0]


def test_answers_are_logged_before_their_pairs_leave_and_a_rerun_files_nothing_twice():
    q = [' '.join(s.split()) for s in AA.statements()]
    at = lambda needle: next(i for i, s in enumerate(q) if needle in s)
    log = at('MERGE INTO openalex.pdf.award_pairing_answers x USING (SELECT * FROM pairing_answers')
    assert log < at('INSERT INTO openalex.pdf.grobid_award_matches') < at('MERGE INTO openalex.pdf.award_pairing_held h') == len(q) - 1
    assert 'AND x.staged_at = a.staged_at WHEN NOT MATCHED THEN INSERT' in q[log]
    assert all(s.startswith(('CREATE', 'MERGE', 'INSERT')) for s in q)
    # only an answered pair leaves the held table
    assert 'FROM pairing_answers WHERE verdict IS NOT NULL) a' in q[-1] and q[-1].endswith('WHEN MATCHED THEN DELETE')


def test_a_reply_sends_the_pair_on_to_sonnet_and_an_outage_does_not():
    assert AA.was_asked('1: O1', None) and AA.was_asked(None, 'cut at max_tokens (2032)') and AA.was_asked(None, 'HTTP 400: too long')
    assert not AA.was_asked(None, "not asked: the run's cap was reached") and not AA.was_asked(None, 'HTTP 401: expired')
    assert not AA.was_asked(None, 'HTTP 503: busy') and not AA.was_asked(None, "ReadTimeout('x')") and not AA.was_asked(None, None)


def test_arm_4_routing_haiku_decides_j_and_r_named_and_sonnet_the_r_orphans_haiku_left():
    org_ids, lin = [10, 20, 30], set()
    pairs = [dict(key='k1', n=1, n_numbers=2, org_ids=org_ids, funder_id=20, why='list_judge'),       # J
             dict(key='k1', n=2, n_numbers=2, org_ids=org_ids, funder_id=20, why='orphan_unbacked'),  # R-orphan
             dict(key='k2', n=1, n_numbers=1, org_ids=org_ids, funder_id=30, why='other_nearest_before'),  # R-named
             dict(key='k3', n=1, n_numbers=1, org_ids=org_ids, funder_id=10, why='orphan_unbacked')]
    first = {'k1': ('1: O1\n2: unclear', None, AA.FIRST), 'k2': ('1: O1', None, AA.FIRST), 'k3': ('1: O1', None, AA.FIRST)}
    assert AA.needs_second(pairs, first, lin) == {'k1'}       # k3's R-orphan Haiku filed; k2 has none
    second = {'k1': ('1: O2\n2: O2', None, AA.SECOND)}
    d = AA.decide(pairs, first, second, lin)
    assert [x[1] for x in d] == ['no', 'yes', 'no', 'yes']   # Sonnet's "1: O2" for the J pair is ignored
    assert d[1][3] == AA.SECOND and d[1][4] == 'unclear' and d[0][3] == AA.FIRST
    # Sonnet wanted but not reached (its cap or time limit): the R-orphan pair waits; the J pair is decided
    d = AA.decide(pairs[:2], {'k1': ('1: O1\n2: unclear', None, AA.FIRST)}, {}, lin)
    assert (d[0][1], d[1][1]) == ('no', None)
    d = AA.decide(pairs[:2], {'k1': ('1: O1\n2: unclear', None, AA.FIRST)}, {'k1': (None, 'HTTP 503: busy', AA.SECOND)}, lin)
    assert d[1][1] is None
    # a rerun keeps the decisions it logged for the same questions and does not ask Sonnet again
    pr = {('w', 20, 'n2', 't'): ('O2', 'yes', '2: O2', AA.SECOND, 'unclear')}
    pairs2 = [dict(pairs[0], pair=('w', 20, 'n1', 't')), dict(pairs[1], pair=('w', 20, 'n2', 't'))]
    assert AA.needs_second(pairs2, {'k1': ('1: O1\n2: unclear', None, AA.FIRST)}, lin, pr) == set()
    assert AA.decide(pairs2, {'k1': ('1: O1\n2: unclear', None, AA.FIRST)}, {}, lin, pr)[1] == ('O2', 'yes', '2: O2', AA.SECOND, 'unclear')
    # orphan_own_shared has record backing: J, never Sonnet's (blind-1215's classes)
    assert AA.R_ORPHAN == ('orphan_unbacked',)
    # Haiku not asked (a cap or time stop): Sonnet is not asked either, and the pair stays held
    first = {'k1': (None, "not asked: the run's cap was reached", AA.FIRST)}
    assert AA.needs_second(pairs[:2], first, lin) == set()
    assert [x[1] for x in AA.decide(pairs[:2], first, {}, lin)] == [None, None]


def test_every_table_follows_the_schema_for_dev_runs():
    q = ' '.join(AA.statements('openalex_dev.rohan_lab'))
    assert 'openalex.pdf.' not in q and 'openalex_dev.rohan_lab.grobid_award_matches' in q
    assert 'openalex_dev.rohan_lab.landing_page_funder_rows' in q and 'openalex_dev.rohan_lab.award_pairing_held' in q
    nb = (ROOT / 'notebooks/awards/ApplyPairingAnswers.py').read_text()
    assert 'dbutils.widgets.text("schema", apply_answers.SCHEMA' in nb and 'apply_answers.run(spark, SCHEMA, second=second, not_before_ms=JOB_START)' in nb


def test_model_filed_pairs_reach_steps_5c_and_5d_logs_by_their_sources():
    held = _cell('CREATE TABLE IF NOT EXISTS openalex.pdf.award_pairing_held')
    assert 'first_held TIMESTAMP, sources ARRAY<STRING>, longer ARRAY<STRING>)' in held
    assert 'MERGE INTO openalex.pdf.award_pairing_held h' in _cell('array_sort(collect_set(m.source)) AS sources')
    q = [' '.join(s.split()) for s in AA.statements()]
    lp = next(s for s in q if s.startswith('INSERT INTO openalex.pdf.landing_page_funder_rows'))
    ps = next(s for s in q if s.startswith('INSERT INTO openalex.pdf.pdf_sentence_funder_rows'))
    assert "forall(y.sources, s -> s IN ('landing_page'))" in lp and "forall(y.sources, s -> s IN ('pdf_sentence', 'pdf_tag'))" in ps
    assert "NOT EXISTS (SELECT 1 FROM openalex.pdf.landing_page_funder_rows d WHERE d.kind = 'award' AND d.work_id = g.paper_id" in lp


def test_one_question_per_held_text_with_the_lines_the_apply_step_reads():
    asks = _cell('CREATE OR REPLACE TABLE openalex.pdf.award_pairing_asks_run AS')
    assert "concat(work_id, ':', sha2(all_sections, 256)) AS key" in asks
    assert 'array_position(t.numbers, h.funder_award_id) AS n' in asks
    assert 'QUALIFY row_number() OVER (ORDER BY since, key) <= 25000' in asks and 'h.why' in asks
    assert 'regexp_instr(all_sections, award_match_pattern)' in asks   # a number's place as itself, not inside a longer code
    stage = _cell('INSERT INTO openalex.pdf.model_asks')
    assert "SELECT '5p' AS step, a.key, 'databricks-claude-haiku-5-5' AS endpoint" in stage and 'FROM openalex.pdf.award_pairing_asks_run' in stage
    assert "transform(a.places, x -> substring(a.all_sections, greatest(1, x - 2000), 4000))" in stage   # every held number shows
    assert "concat('O', i + 1, ': ', o.name" in stage and "concat(i + 1, ': ', x)" in stage
    assert _cell("DELETE FROM openalex.pdf.model_asks WHERE step = '5p'")
    assert SQL.index('CREATE TABLE IF NOT EXISTS openalex.pdf.model_asks') < SQL.index('-- Step 1: Stamp run_cutoff')   # step 0 owns it
    # the issuer rules are step 5a's, word for word
    rule = ('a programme of the European'' Commission counts as the Commission, and an institute of the US National Institutes of'
            ' Health counts as NIH')
    norm = lambda c: ' '.join(c.replace("', '", '').replace("'", '').split())
    assert norm(rule) in norm(stage) and norm(rule) in norm(_cell('CREATE OR REPLACE TABLE openalex.pdf.award_number_checks_run AS'))


def test_the_question_keeps_its_apostrophes():
    # Spark SQL reads 'work''s' as two literals joined ("works"): an apostrophe in a literal is \'
    stage = [c for c in CELLS if 'INSERT INTO openalex.pdf.model_asks' in c][0]
    assert not _re.search(r"[a-z]''[a-z ]", stage) and "This work\\'s title" in stage and "organisation\\'s grant" in stage


def test_the_job_answers_then_applies_inside_its_limit():
    import yaml
    job = yaml.safe_load((ROOT / 'jobs/tag_pdf_awards_incremental.yaml').read_text())['resources']['jobs']['Tag_Pdf_Awards_Incremental']
    t = {x['task_key']: x for x in job['tasks']}
    ans, app = t['Answer_Model_Asks'], t['Apply_Pairing_Answers']
    assert ans['depends_on'] == [{'task_key': 'Tag_Pdf_Awards_Incremental'}] and 'run_if' not in ans
    assert app['depends_on'] == [{'task_key': 'Answer_Model_Asks'}] and app['run_if'] == 'ALL_DONE'
    import json
    steps = json.loads(ans['notebook_task']['base_parameters']['steps'])
    assert [s['step'] for s in steps] == ['5p'] and all(s['cap_usd'] > 0 for s in steps)
    # at both caps every night, a 31-day month and its ~$75 of Databricks time stay under the $710 approved (16 Dec 2026)
    sonnet = json.loads(app['notebook_task']['base_parameters']['sonnet'])
    assert 31 * (steps[0]['cap_usd'] + sonnet['cap_usd']) + 75 <= 710
    # both stop asking well before the job's limit, measured from the job's start
    for x in (ans, app):
        bp = x['notebook_task']['base_parameters']
        assert bp['job_started_ms'] == '{{job.start_time.timestamp_ms}}'
        assert 60 * int(bp['stop_after_minutes']) + 1800 <= job['timeout_seconds']
        assert x['timeout_seconds'] <= job['timeout_seconds'] and x['environment_key'] == 'Default'
        # serverless retries a failed task by default: a retry would ask everything again under a new cap
        assert x['max_retries'] == 0 and x['disable_auto_optimization'] is True
    assert job['health']['rules'][0]['value'] < job['timeout_seconds']


def test_the_apply_step_leaves_an_earlier_runs_questions_alone():
    nb = (ROOT / 'notebooks/awards/ApplyPairingAnswers.py').read_text()
    assert 'not_before_ms=JOB_START' in nb
    import inspect
    assert 'a.staged_at >= timestamp_millis(' in inspect.getsource(AA.run)


class _Night:
    """A stand-in for spark: the rows each read gets, the answers the step wrote, and the statements it ran."""

    def __init__(self, asks, logged=()):
        self.asks, self.logged, self.ran, self.answers = asks, logged, [], None

    def sql(self, q):
        q = ' '.join(q.split())
        self.ran.append(q)
        rows = self.asks if 'LEFT JOIN openalex.pdf.model_replies' in q else self.logged if 'ORDER BY x.answered_at DESC' in q else []
        return type('R', (), {'collect': lambda _: rows})()

    def createDataFrame(self, rows, _):
        self.answers = rows
        return type('D', (), {'createOrReplaceTempView': lambda *_: None})()


def _ask(i, numbers, reply, funder=1, held=True, why='other_before', error=None):
    from types import SimpleNamespace
    return [SimpleNamespace(key=f'{i}:t', n=n, work_id=i, funder_id=funder, funder_award_id=x, all_sections='t', n_numbers=len(numbers),
                            why=why, org_ids=[1, 2], staged_at='tonight', result=reply, error=error, endpoint='haiku', held=held)
            for n, x in enumerate(numbers, 1)]


def test_a_decision_logged_before_a_crash_is_filed_not_asked_again():
    from types import SimpleNamespace
    yes = SimpleNamespace(work_id=7, funder_id=1, funder_award_id='A1', all_sections='t', pick='O1', verdict='yes', answer='1: O1',
                          endpoint='haiku', first_pick=None, staged_at='last night')
    s = _Night(_ask(7, ['A1'], '1: O2'), [yes])
    AA.run(s)
    assert s.answers == [(7, 1, 'A1', 't', 'O1', 'yes', '1: O1', 'haiku', None, 'last night')]   # its own log row, not a second
    assert 'x.answered_at >= h.first_held' in next(q for q in s.ran if 'ORDER BY x.answered_at DESC' in q)
    # steps 5c and 5d's logs take only what was filed at or after the pair's own answer, not after the batch's first one
    assert sum('g.batch_time >= y.answered_at' in q and 'x.staged_at = y.staged_at' in q for q in s.ran) == 2


def test_a_rerun_decides_only_what_is_still_held_and_raises_no_false_alarm():
    s = _Night([r for i in range(30) for r in _ask(i, ['A1'], '1: O1', held=False)] + _ask(99, ['A1'], 'no answer line'))
    counts = AA.run(s)
    assert [a[0] for a in s.answers] == [99] and counts['questions'] == 31 and counts['replied'] == 30


def test_a_night_of_unreadable_answers_fails_the_task_and_every_pair_stays_held():
    import pytest
    for reply in ('1 \u2192 O1', '1: O99'):   # a changed format; an organisation that was not offered
        s = _Night([r for i in range(20) for r in _ask(i, ['A1'], reply)])
        with pytest.raises(RuntimeError, match='no usable answer'):
            AA.run(s)
        assert len(s.answers) == 20 and all(a[5] is None for a in s.answers)
        assert not any('DELETE FROM' in q for q in s.ran)


def test_sonnet_replies_that_skip_their_own_pairs_are_an_outage():
    import pytest
    two = lambda i: [r for r in _ask(i, ['A1', 'A2'], '1: O1\n2: O2')]
    asks = [r for i in range(20) for r in two(i)]
    for r in asks:
        r.why = 'orphan_unbacked' if r.funder_award_id == 'A2' else 'other_before'
    sonnet = lambda line: lambda _: {f'{i}:t': (line, None, 'sonnet') for i in range(20)}
    real = _Night.sql

    class N(_Night):
        def sql(self, q):
            got = real(self, q)
            if 'SELECT key, prompt, max_tokens' in q:
                return type('R', (), {'collect': lambda _: []})()
            return got
    with pytest.raises(RuntimeError, match='Sonnet 0 of 20'):
        AA.run(N(asks), second=sonnet('1: O1'))          # only Haiku's settled line
    assert AA.run(N(asks), second=sonnet('2: O1'))['sonnet_replied'] == 20


def test_a_repeated_number_after_a_full_answer_changes_nothing():
    assert AA.parse_answer('1: O1\n2: O2\n\n- 1: O2', 2) == {1: ('orgs', [1]), 2: ('orgs', [2])}
    assert AA.parse_answer('1: O1\n1: O2\n2: O3', 2) == {1: ('orgs', [2]), 2: ('orgs', [3])}
