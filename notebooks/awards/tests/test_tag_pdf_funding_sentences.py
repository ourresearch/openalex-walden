"""TagPdfAwardsIncremental step 1c (oxjob #2712): the funding-sentence reader takes the sentences of a PDF's whole TEI
that say who paid for the work, outside the sections step 2 already reads.

The reader is one SQL expression of regexes. Every regex in it is written to run unchanged in Java and Python (fixed-width
lookbehinds only), so these tests take the regexes out of the notebook and run the same steps in Python on fixture TEI.
The structure tests check how steps 2, 3, 3c, 4 and 5 use the sentences.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def code(c):
    return '\n'.join(l for l in c.splitlines() if not l.strip().startswith('--'))


READER = code(cell('CREATE OR REPLACE TEMPORARY FUNCTION tei_funding_sentences'))


def literal_after(prefix, text=READER, nth=0):
    """The SQL string literal that follows `prefix` (nth occurrence), unescaped as Databricks SQL reads it."""
    starts = [m.end() for m in re.finditer(re.escape(prefix), text)]
    i = starts[nth]
    m = re.compile(r"\s*'((?:[^'\\]|\\.)*)'").match(text, i)
    assert m, prefix
    return re.sub(r'\\(.)', r'\1', m.group(1))


def number_after(prefix):
    return int(re.search(re.escape(prefix) + r'\s*(\d+)', READER).group(1))


DROP = literal_after("substring_index(xml, '<listBibl', 1),")
LITS = [re.sub(r'\\(.)', r'\1', x) for x in re.findall(r"'((?:[^'\\]|\\.)*)'", READER)]
TAGS, SPACE = LITS[LITS.index(DROP) + 2], LITS[LITS.index(DROP) + 4]       # DROP, ' ', TAGS, ' ', SPACE
ABSTRACT_MARK = literal_after('WHEN t RLIKE')
CAPS_TITLE = literal_after('regexp_extract_all(t,')
SPLIT = literal_after('split(t,')
CUE = literal_after('AND s RLIKE')
NOT = literal_after('AND NOT s RLIKE')
KEEP = [literal_after('AND (s RLIKE')] + [literal_after('OR s RLIKE', nth=i) for i in range(5)]
CLAUSE = literal_after('regexp_extract(s,')
OWN_UNIT = LITS[LITS.index(CLAUSE) + 1]
CONTRACTOR = LITS[LITS.index(OWN_UNIT) + 2]              # OWN_UNIT, '1,', CONTRACTOR
UNIV_AT = LITS[LITS.index(CONTRACTOR) + 2]               # CONTRACTOR, '1 ', UNIV_AT
HOST = LITS[LITS.index(UNIV_AT) + 3]                     # UNIV_AT, '1 ', 'at', HOST
MAXLEN = number_after('length(s) <=')
MAXSENT = number_after('size(a) <=')


def reader(xml):
    """The notebook's tei_funding_sentences, step by step (chr(36) is $, chr(1) the campus mark)."""
    t = xml.split('<listBibl', 1)[0]
    t = re.sub(DROP, ' ', t)
    t = re.sub(SPACE, ' ', re.sub(TAGS, ' ', t)).replace('&amp;', '&')
    if re.search(ABSTRACT_MARK, t) or len(re.findall(CAPS_TITLE, t)) >= 2:
        return ''
    kept = [s for s in re.split(SPLIT, t)
            if len(s) <= MAXLEN and re.search(CUE, s) and not re.search(NOT, s) and any(re.search(w, s) for w in KEEP)]
    if len(kept) > MAXSENT:
        return ''
    out = []
    for s in kept:
        c = re.search(CLAUSE, s).group(1)
        c = re.sub(OWN_UNIT, r'\1,', c)
        c = re.sub(CONTRACTOR, r'\1 ', c)
        c = re.sub(UNIV_AT, '\\1 \x01at', c)
        out.append(re.sub(HOST, ' ', c).replace('\x01', ''))
    return ' '.join(out)


def tei(body, back=''):
    return (f'<TEI><teiHeader><fileDesc><titleStmt><title>T</title></titleStmt></fileDesc></teiHeader><text><body>{body}'
            f'</body><back>{back}<div type="references"><listBibl><biblStruct><analytic><title>This work was supported by '
            f'the National Science Foundation under grant 12345</title></analytic></biblStruct></listBibl></div></back>'
            f'</text></TEI>')


def p(*sentences):
    return '<div><p>' + ''.join(f'<s>{s}</s>' for s in sentences) + '</p></div>'


def test_all_regexes_compile_in_python():
    for rx in [DROP, TAGS, SPACE, ABSTRACT_MARK, CAPS_TITLE, SPLIT, CUE, NOT, CLAUSE, OWN_UNIT, CONTRACTOR, UNIV_AT, HOST] + KEEP:
        re.compile(rx)
    assert MAXLEN == 1500 and MAXSENT == 4


def test_a_first_page_footnote_run_into_the_body_is_read():
    x = tei(p('But these signals achieve the wideband This work was supported in part by the NSF under grant '
              '#CCF-0431088.', 'The authors are with the Department of Electrical and Computer Engineering.'))
    assert reader(x) == 'supported in part by the NSF under grant #CCF-0431088.'


def test_a_footnote_in_a_figure_description_is_read():
    x = tei(p('Results follow.') + '<figure xml:id="fig_0"><figDesc><div><p><s>This work was supported by the US '
            'Department of Energy (MMN) and the Natural Sciences and Engineering Research Council of Canada (DRT).</s>'
            '</p></div></figDesc></figure>')
    assert 'US Department of Energy' in reader(x) and 'Natural Sciences and Engineering' in reader(x)


def test_note_openings_and_grant_numbers():
    assert 'Natural Science Foundation of China' in reader(tei(p(
        '* The project supported by the Natural Science Foundation of China (Grant No. 81173541) where k = 1.')))
    assert 'National Science Foundation' in reader(tei(p(
        'This material is based upon work supported by the National Science Foundation under Grant No. 1106105.')))
    assert reader(tei(p("H. Spinrad's research was supported by a grant from NSF (AST 81-16125).")))


def test_what_step_2_reads_already_and_the_bibliography_are_not_read_again():
    ack = '<div type="acknowledgement"><div><p>This work was supported by the Wellcome Trust.</p></div></div>'
    assert reader(tei(p('Methods follow.'), back=ack)) == ''     # and the reference title in tei() is never read


def test_prose_disclaimers_and_conflicts_are_not_funding():
    for s in ['Our hypothesis is supported by the results of the National Health Survey.',
              'This report was prepared as an account of work sponsored by an agency of the United States Government.',
              'Dr Smith received consulting fees from Pfizer and is supported by Novartis.',
              'The web-based program, which is funded by the National Institutes of Health, is free.',
              'We acknowledge the continuous support of Dr. Takahisa Murata, The University of Tokyo.',
              'No specific funding was received for this work from the National Institutes of Health.']:
        assert reader(tei(p(s))) == '', s


def test_a_page_of_conference_abstracts_is_skipped():
    x = tei(p('This work was supported by US NIH grant R01 DC007416.',
              '3473-Pos Board B334 Protein-Lipid Interactions in Lipid Reconstituted Potassium Channels.'))
    assert reader(x) == ''


def test_a_collection_is_skipped():
    x = tei(p(*[f'This work was supported by the National Science Foundation under grant {n}.' for n in range(5)]))
    assert reader(x) == ''


def test_the_clause_drops_hosts_recipients_contractors_and_funders_of_funders():
    assert reader(tei(p('This work was supported by the PRACTIS Program at Hannover Medical School, funded by the '
                        'German Research Foundation (ME 3696/3-1).'))) == \
        'supported by the PRACTIS Program , funded by the German Research Foundation (ME 3696/3-1).'
    assert 'Florida' not in reader(tei(p('This work was supported from NSF awards PHY-1205512 to the University of '
                                         'Florida.')))
    assert 'Renewable' not in reader(tei(p('This work was supported by the U.S. Department of Energy under Contract No. '
                                           'DE-AC36-08GO28308 with the National Renewable Energy Laboratory.')))
    assert 'CNES' not in reader(tei(p('This work was supported by NSF grant 2231667, as part of Strateole-2, which was '
                                      'sponsored by CNES.')))
    assert 'Deanship of Scientific Research, King Abdulaziz University' in reader(tei(p(
        'This work was funded by the Deanship of Scientific Research at King Abdulaziz University under grant no. '
        'RG-12-135-40.')))
    assert 'University of California at Berkeley' in reader(tei(p(
        'This work was supported by the University of California at Berkeley under grant 4012.')))


def test_a_capitalised_note_opening_needs_no_grant_number():
    assert reader(tei(p('Results.', 'Supported by the National Science Foundation.'))) == \
        'Supported by the National Science Foundation.'


def test_no_unbounded_repeated_alternation():
    # Java's regex engine recurses once per repetition of a group holding an alternation; unbounded, one long run of
    # tags or capitals overflowed the stack on a full-corpus run (#2712).
    for rx in [DROP, TAGS, SPACE, ABSTRACT_MARK, CAPS_TITLE, SPLIT]:
        assert not re.search(r'\((?:\?:)?[^()]*\|[^()]*\)[+*]', rx), rx


def test_step_2_adds_the_sentences_as_their_own_section():
    step2 = code(cell('CREATE OR REPLACE TEMP VIEW funder_sections AS'))
    assert 'tei_funding_sentences(xml_content) AS sentences' in step2
    assert "'all_sections', sentences, 'source', 'pdf_sentence'" in step2
    # raw_sections is read once: every read scans the GROBID table again
    assert len(re.findall(r'\bFROM raw_sections\b', step2)) == 1


def test_step_3_guard_applies_to_funding_sentences_only():
    step3 = code(cell('CREATE OR REPLACE TABLE openalex.pdf.funder_matches_staging AS'))
    assert "WHERE a.source = 'pdf_sentence'" in step3
    assert re.search(r'suppressed_spans AS \(\s+SELECT \* FROM covered_spans\s+UNION\s+SELECT \* FROM embedded_spans', step3)


def test_step_3c_checks_each_text_and_keeps_only_yes():
    cands = code(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_candidates_run AS'))
    assert "WHERE s.source IN ('pdf_sentence', 'pdf_tag')" in cands and 'LEFT ANTI JOIN openalex.works.fulltext_work_funders f' in cands
    assert 'GROUP BY s.work_id, s.all_sections, s.funder_id' in cands
    check = code(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS'))
    assert "ai_query('databricks-claude-sonnet-5-5'" in check and 'failOnError => false' in check
    assert 'a.all_sections = c.all_sections' in check
    assert 'raise_error' in code(cell('volume_check')) and 'raise_error' in code(cell('verdict_check'))
    drop = code(cell('MERGE INTO openalex.pdf.funder_matches_staging t'))
    assert "EXCEPT" in drop and "WHERE c.verdict = 'yes'" in drop and "t.source = r.source" in drop
    assert "WHERE source IN ('pdf_sentence', 'pdf_tag')" in drop   # the sentence rows and the finder's tag rows
    assert 't.all_sections = r.all_sections' in drop
    # the check runs before step 4 inserts and step 5 matches awards
    assert SQL.index('MERGE INTO openalex.pdf.funder_matches_staging t') < SQL.index(
        'INSERT INTO openalex.works.fulltext_work_funders') < SQL.index(
        'CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging AS')


def test_sentence_only_rows_are_logged_and_a_sentence_counts_as_a_pdf_for_landing_page_logging():
    step4a = code(cell('Step 4a (oxjob #2215)'))
    assert "WHERE source <> 'landing_page') p" in step4a
    step4b = code(cell('Step 4b (oxjob #2712)'))
    assert 'INSERT INTO openalex.pdf.pdf_sentence_funder_rows' in step4b
    assert "WHERE source NOT IN ('pdf_sentence', 'pdf_tag')) p" in step4b and "WHERE s.source IN ('pdf_sentence', 'pdf_tag')" in step4b
    step5d = code(cell('Step 5d (oxjob #2712)'))
    assert "WHERE source IN ('pdf_sentence', 'pdf_tag')" in step5d and "WHERE source NOT IN ('pdf_sentence', 'pdf_tag')" in step5d
