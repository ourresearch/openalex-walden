"""TagPdfAwardsIncremental step 1c (oxjob #2712): the funding-sentence reader takes the sentences of a PDF's whole TEI
that say who paid for the work, outside the sections step 2 already reads. Oxjob #2737: after chr(2) it also returns the
open sentences, funding sentences whose subject is not the work ("Our project, which is funded by ..."), from their start
to the end of their funding clause; step 2 makes them a section of their own ('pdf_sentence_open') for step 3c to judge.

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
# the kind of a sentence: CASE WHEN OPERATED THEN (open if OPEN_CUE) WHEN W1 OR ... W5 THEN 'gated' WHEN OPEN_CUE THEN 'open'
OPERATED = literal_after('WHEN s RLIKE', nth=0)
OPEN_CUE = literal_after('WHEN s RLIKE', nth=1)
KEEP = [literal_after('WHEN s RLIKE', nth=2)] + [literal_after('OR s RLIKE', nth=i) for i in range(5)]
assert literal_after('WHEN s RLIKE', nth=3) == OPEN_CUE
OPEN_NOT = literal_after('AND NOT s RLIKE', nth=1)
assert literal_after('AND NOT s RLIKE', nth=2) == OPEN_NOT
ACKS = literal_after('regexp_extract_all(t,', nth=1)
MAXACKS = int(re.search(r"regexp_extract_all\(t, '[^']*', 0\)\) <= (\d+)", READER).group(1))
CLAUSE = literal_after('regexp_extract(s,')
OWN_UNIT = literal_after('regexp_replace(x.c,')
CONTRACTOR = LITS[LITS.index(OWN_UNIT) + 2]              # OWN_UNIT, '1,', CONTRACTOR
UNIV_AT = LITS[LITS.index(CONTRACTOR) + 2]               # CONTRACTOR, '1 ', UNIV_AT
HOST = LITS[LITS.index(UNIV_AT) + 3]                     # UNIV_AT, '1 ', 'at', HOST
MAXLEN = number_after('length(s) <=')
MAXSENT = number_after("size(filter(a, x -> x.kind = 'gated')) <=")
MAXOPEN = number_after("size(filter(b, x -> x.kind = 'open')) <=")


def tidy(c):
    c = re.sub(OWN_UNIT, r'\1,', c)
    c = re.sub(CONTRACTOR, r'\1 ', c)
    c = re.sub(UNIV_AT, '\\1 \x01at', c)
    return re.sub(HOST, ' ', c).replace('\x01', '')


def kind(s):
    is_open = bool(re.search(OPEN_CUE, s)) and not re.search(OPEN_NOT, s)
    if re.search(OPERATED, s):
        return 'open' if is_open else None
    if any(re.search(w, s) for w in KEEP):
        return 'gated'
    return 'open' if is_open else None


def tei_funding_sentences(xml):
    """The notebook's tei_funding_sentences, step by step (chr(36) is $, chr(1) the campus mark, chr(2) the split)."""
    t = xml.split('<listBibl', 1)[0]
    t = re.sub(DROP, ' ', t)
    t = re.sub(SPACE, ' ', re.sub(TAGS, ' ', t)).replace('&amp;', '&')
    if re.search(ABSTRACT_MARK, t) or len(re.findall(CAPS_TITLE, t)) >= 2:
        return ''
    cued = [s for s in re.split(SPLIT, t) if len(s) <= MAXLEN and re.search(CUE, s) and not re.search(NOT, s)]
    gated = [s for s in cued if kind(s) == 'gated']
    open_ = [s for s in cued if kind(s) == 'open']
    if len(gated) > MAXSENT:
        return ''
    clause = [re.search(CLAUSE, s).group(1) for s in open_]
    return (' '.join(tidy(re.search(CLAUSE, s).group(1)) for s in gated) + '\x02' +
            (' '.join(s[:s.index(c)] + tidy(c) for s, c in zip(open_, clause))
             if len(open_) <= MAXOPEN and len(re.findall(ACKS, t)) <= MAXACKS else ''))


def reader(xml):
    """Step 2's 'pdf_sentence' section: the text before chr(2) (#2712's gated sentences)."""
    return tei_funding_sentences(xml).split('\x02')[0]


def opened(xml):
    """Step 2's 'pdf_sentence_open' section: the text after chr(2) (substring_index(sentences, chr(2), -1))."""
    return tei_funding_sentences(xml).split('\x02')[-1]


# #2712's reader as it was before #2737: the gated text must stay exactly this
NOT_2712 = NOT.replace('declarations? of (?:competing )?interests?|', 'declarations? of (?:competing )?interests?|\\boperated by\\b|', 1)


def reader_2712(xml):
    t = xml.split('<listBibl', 1)[0]
    t = re.sub(SPACE, ' ', re.sub(TAGS, ' ', re.sub(DROP, ' ', t))).replace('&amp;', '&')
    if re.search(ABSTRACT_MARK, t) or len(re.findall(CAPS_TITLE, t)) >= 2:
        return ''
    kept = [s for s in re.split(SPLIT, t)
            if len(s) <= MAXLEN and re.search(CUE, s) and not re.search(NOT_2712, s) and any(re.search(w, s) for w in KEEP)]
    return '' if len(kept) > MAXSENT else ' '.join(tidy(re.search(CLAUSE, s).group(1)) for s in kept)


def tei(body, back=''):
    return (f'<TEI><teiHeader><fileDesc><titleStmt><title>T</title></titleStmt></fileDesc></teiHeader><text><body>{body}'
            f'</body><back>{back}<div type="references"><listBibl><biblStruct><analytic><title>This work was supported by '
            f'the National Science Foundation under grant 12345</title></analytic></biblStruct></listBibl></div></back>'
            f'</text></TEI>')


def p(*sentences):
    return '<div><p>' + ''.join(f'<s>{s}</s>' for s in sentences) + '</p></div>'


def test_all_regexes_compile_in_python():
    for rx in [DROP, TAGS, SPACE, ABSTRACT_MARK, CAPS_TITLE, SPLIT, CUE, NOT, CLAUSE, OWN_UNIT, CONTRACTOR, UNIV_AT, HOST,
               OPERATED, OPEN_CUE, OPEN_NOT, ACKS] + KEEP:
        re.compile(rx)
    assert MAXLEN == 1500 and MAXSENT == 4 and MAXOPEN == 4 and MAXACKS == 2
    assert NOT_2712 != NOT and 'operated by' not in NOT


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
    # oxjob #2737: the gated text before chr(2), the open sentences after it, each its own section
    assert "'all_sections', substring_index(sentences, chr(2), 1), 'source', 'pdf_sentence'," in step2
    assert "'all_sections', substring_index(sentences, chr(2), -1), 'source', 'pdf_sentence_open'," in step2
    assert "OR (x.source IN ('pdf_sentence', 'pdf_sentence_open') AND x.all_sections != '')" in step2
    # raw_sections is read once: every read scans the GROBID table again
    assert len(re.findall(r'\bFROM raw_sections\b', step2)) == 1


def test_step_3_guard_applies_to_funding_sentences_only():
    step3 = code(cell('CREATE OR REPLACE TABLE openalex.pdf.funder_matches_staging AS'))
    assert "WHERE a.source IN ('pdf_sentence', 'pdf_sentence_open')" in step3
    assert re.search(r'suppressed_spans AS \(\s+SELECT \* FROM covered_spans\s+UNION\s+SELECT \* FROM embedded_spans', step3)


def test_step_3c_checks_each_text_and_keeps_only_yes():
    cands = code(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_candidates_run AS'))
    assert "WHERE s.source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')" in cands
    assert "WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')) p" in cands
    assert 'LEFT ANTI JOIN openalex.works.fulltext_work_funders f' in cands
    assert 'GROUP BY s.work_id, s.all_sections, s.funder_id' in cands
    check = code(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS'))
    assert "ai_query('databricks-claude-sonnet-5-5'" in check and 'failOnError => false' in check
    assert "FROM prompts WHERE src IN ('pdf_sentence', 'pdf_sentence_open')" in check
    assert 'a.all_sections = c.all_sections' in check
    assert 'raise_error' in code(cell('volume_check')) and 'raise_error' in code(cell('verdict_check'))
    drop = code(cell('MERGE INTO openalex.pdf.funder_matches_staging t'))
    assert "EXCEPT" in drop and "WHERE c.verdict = 'yes'" in drop and "t.source = r.source" in drop
    assert "WHERE source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')" in drop   # the sentence rows and the finder's tag rows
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
    assert "WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')) p" in step4b
    assert "WHERE s.source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')" in step4b
    step5d = code(cell('Step 5d (oxjob #2712)'))
    assert "WHERE source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')" in step5d
    assert "WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')" in step5d
    # oxjob #2737: a pair or award only an open sentence gave has its own kind, so its revert removes exactly those
    assert "SELECT CASE WHEN bool_and(s.source = 'pdf_sentence_open') THEN 'funder_open' ELSE 'funder' END AS kind" in step4b
    assert 'GROUP BY s.work_id, s.funder_id;' in step4b
    assert "SELECT CASE WHEN bool_and(m.source = 'pdf_sentence_open') THEN 'award_open' ELSE 'award' END AS kind" in step5d
    assert 'GROUP BY g.paper_id, g.funder_id, g.funder_award_id;' in step5d


# oxjob #2737: open sentences


def test_a_sentence_whose_subject_is_not_the_work_is_an_open_sentence_read_from_its_start():
    # the residue's misses: each named a funder of the work but was dropped for its subject
    for s in ['Our project, which is funded by the Fonds National de la Recherche, Luxembourg, explores migrants.',
              'The BarnacleSat mission is currently supported by the Montana NASA Space Grant Consortium.',
              'This research received support from the COST Action CA15120, funded by H2020.']:
        x = tei(p('Methods follow.', s))
        assert reader(x) == '' and opened(x) == s, s
    x = tei(p('Methods follow.', 'Funding The first author was funded by the Post-Doctoral Scholarship Programme of Vingroup '
              'Innovation Foundation (VINIF), code: VINIF.2024.STS.38.'))
    assert opened(x) == ('Funding The first author was funded by the Post-Doctoral Scholarship Programme of Vingroup '
                         'Innovation Foundation (VINIF), code: VINIF.2024.STS.38.')


def test_an_open_sentence_keeps_its_subject_and_only_its_clause_is_tidied():
    # the subject stays as written, " at <name>" included, so step 3c sees a facility's funder for what it is
    s = 'Data were collected at the National Optical Astronomy Observatory, which is funded by the NSF.'
    assert opened(tei(p('Methods follow.', s))) == s
    # the clause is cut and tidied as a gated one: a host after the verb goes, the clause stops before "which"
    assert opened(tei(p('Methods follow.', 'Our project, which is funded by the DFG at the University of Bonn, studies '
                        'soils, which are managed by farmers.'))) == \
        'Our project, which is funded by the DFG , studies soils,'


def test_operated_by_is_never_gated_and_its_awards_stop_at_the_clause():
    # a facility's subject cut off ("supported by the NSF") would read as the work's funder: it is an open sentence
    s = 'The telescope operated by AURA is supported by the National Science Foundation.'
    x = tei(p('Methods follow.', s))
    assert reader(x) == '' and opened(x) == s
    # an author's funding before a facility's operator: read to the end of the clause, so the facility's contract
    # number (NAS5-26555) never reaches step 5
    x = tei(p('Methods follow.', 'J.B. was supported by NASA through Hubble Fellowship grant HST-HF-51285.01 from the Space '
              'Telescope Science Institute, which is operated by AURA under NASA contract NAS5-26555.'))
    assert reader(x) == '' and opened(x) == ('J.B. was supported by NASA through Hubble Fellowship grant HST-HF-51285.01 '
                                             'from the Space Telescope Science Institute,')


def test_an_open_sentence_needs_the_stricter_cue():
    for s in ['We acknowledge the continuous support of Dr. Takahisa Murata, The University of Tokyo.',
              'Data collection was aided by the World Health Organization.',
              'The Ministry of Health supported the survey in 2010.',
              'Our hypothesis is supported by the results of the National Health Survey.']:
        assert tei_funding_sentences(tei(p('Methods follow.', s))) in ('\x02', ''), s
    for s in ['The program, which is funded in part by the National Institutes of Health, is free.',
              'The consortium was supported with a grant from the Wellcome Trust.',
              'Financial support for the network came from the European Commission.',
              'The consortium acknowledges funding from the Research Council of Norway.']:
        assert opened(tei(p('Methods follow.', s))) == s, s


def test_more_open_sentences_than_the_limit_is_prose_and_none_is_read():
    prose = [f'The {n}th programme, which is funded by the Ministry of Health, is free.' for n in range(MAXOPEN + 1)]
    gated = 'This work was supported by the National Science Foundation under grant 12345.'
    x = tei(p('Methods follow.', *prose, gated))
    assert reader(x) == 'supported by the National Science Foundation under grant 12345.' and opened(x) == ''
    assert opened(tei(p('Methods follow.', *prose[:MAXOPEN]))) == ' '.join(prose[:MAXOPEN])
    # a collection (more than MAXSENT gated sentences) reads nothing, open sentences included
    x = tei(p(*[f'This work was supported by the National Science Foundation under grant {n}.' for n in range(5)],
              prose[0]))
    assert tei_funding_sentences(x) == ''


def test_the_gated_text_is_2712s_unchanged():
    docs = [p('Methods follow.', 'Our project, which is funded by the FNR, explores migrants.',
              'This work was supported by the National Science Foundation under grant 12345.'),
            p('J.B. was supported by NASA through grant HST-HF-51285.01 from STScI, which is operated by AURA.',
              'G. H. was supported by the Royal Society.'),
            p('The telescope operated by AURA is supported by the NSF.', 'Supported by the Wellcome Trust.'),
            p(*[f'This work was supported by the NSF under grant {n}.' for n in range(4)],
              'The telescope operated by AURA is supported by the NSF under grant 9.'),
            p('This work was supported by the PRACTIS Program at Hannover Medical School, funded by the German Research '
              'Foundation (ME 3696/3-1).', 'Our hypothesis is supported by the results of the National Health Survey.')]
    for d in docs:
        assert reader(tei(d)) == reader_2712(tei(d)), d
    # (the fourth: an "operated by" sentence never counts toward the collection limit, as before)
    assert reader(tei(docs[3])).count('supported by the NSF') == 4


def test_step_3c_gives_open_sentences_their_own_prompt_and_leaves_the_others_as_they_were():
    check = code(cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS'))
    # #2712's and #2373's wording, unchanged
    assert ("ELSE 'A reader took the sentences below from the full text of a scholarly PDF because they look like a funding "
            "statement; each is cut to start at its funding verb. A name matcher then linked organisation records to words "
            "in them. ' END,") in check
    assert "ELSE 'a funder of another funder (\"X, which is funded by Y\": Y is no); ' END," in check
    # the open sentences' own opening and policy lines, only under their source
    assert re.search(r"WHEN t\.src = 'pdf_sentence_open'\s+THEN 'A reader took the sentences below from the full text of a "
                     r"scholarly PDF because they name funding, though their subject is not plainly this work", check)
    assert re.search(r"CASE WHEN t\.src = 'pdf_sentence_open'\s+THEN 'a funder of another funder \(\"X, which is funded by "
                     r"Y\": Y is no\); the funder of a project, study, programme, mission, consortium", check)
    assert check.count("t.src = 'pdf_sentence_open'") == 2
    # only the work's own or an author's own funding is yes for them (oxjob #2737's four bar draws)
    for line in ["even when this work comes from it or is part of it: for these sentences yes means only that the text says the "
                 "organisation paid for this work itself or for an author''s work",
                 '"Our project, which is funded by Y", "The study is part of a programme funded by Y"',
                 'observing time, beam time, computing time, samples or data from a facility',
                 "a conference''s or workshop''s sponsors",
                 "a sponsor that paid only to publish or print the text (open-access fees, SCOAP3, a thesis''s printing costs)",
                 "the funding of another article that a comment, reply, review, correction or erratum carries"]:
        assert line in check, line


def test_step_5e_reads_no_body_sentence():
    rule = code(cell('CREATE OR REPLACE TABLE openalex.pdf.grant_doi_mentions_run AS'))
    assert "WHERE NOT retag AND source NOT IN ('pdf_sentence', 'pdf_sentence_open') AND" in rule


def test_an_open_sentence_is_never_a_disclosure():
    # slice D's bar draw (17 Dec): authors' salaries and Elsevier's competing-interest lines read as the work's funders
    for s in ['Dovepress Disclosure David Blackburn and Mark Lemstra\'s positions at the University of Saskatchewan are funded '
              'through unrestricted financial support from AstraZeneca Canada and Pfizer Canada.',
              'Sanjay Shete reports financial support was provided by The University of Texas MD Anderson Cancer Center.']:
        assert tei_funding_sentences(tei(p('Methods follow.', s))) == '\x02', s


def test_a_supplement_of_abstracts_reads_no_open_sentence():
    # one PDF holding a whole supplement: each abstract's "Acknowledgements" stays in the body text, and an open sentence
    # there is a neighbour's (slice D: "Acknowledgements Funded by IDOR, CNPq and FAPERJ" on another abstract)
    abstracts = [p(f'Results {n} follow.', 'Acknowledgements We thank the nurses.') for n in range(MAXACKS)]
    open_s = 'Our registry, which is funded by the National Council for Scientific and Technological Development, grew.'
    assert opened(tei(''.join(abstracts) + p('Methods follow.', open_s))) == open_s
    abstracts.append(p('More results follow.', 'Acknowledgements We thank the pharmacists.'))
    assert opened(tei(''.join(abstracts) + p('Methods follow.', open_s))) == ''
    # the gated text is not touched by it
    gated = 'This work was supported by the National Science Foundation under grant 12345.'
    assert reader(tei(''.join(abstracts) + p('Methods follow.', gated))) == \
        'supported by the National Science Foundation under grant 12345.'


def test_step_3_guards_an_open_sentences_organisation_for_name():
    step3 = code(cell('CREATE OR REPLACE TABLE openalex.pdf.funder_matches_staging AS'))
    assert "OR (s.source = 'pdf_sentence_open'" in step3
    rx = re.search(r"s\.source = 'pdf_sentence_open'\s+AND s\.before RLIKE '((?:[^'\\]|\\.)*)'", step3).group(1)
    rx = re.sub(r'\\(.)', r'\1', rx)
    assert re.search(rx, 'Joanna Cocozza Foundation for ') and not re.search(rx, 'supported by the ')
