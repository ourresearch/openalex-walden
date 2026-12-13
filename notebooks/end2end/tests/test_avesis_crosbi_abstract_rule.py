#!/usr/bin/env python3
"""Offline checks for oxjob #3363 wave 1: AVESIS records whose page declares DC.type 'Summary Text' and CROSBI records
whose own type is 'sažetak izlaganja sa skupa' (or the extended 'prošireni ...') are conference abstracts, not conference
papers (CreateLocationsWithTypes, the scored CASE and its rule-name twin). No warehouse, no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_avesis_crosbi_abstract_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
LINES = CELL.split('\n')

CROSBI_TYPE = "WHEN f_crosbiabs AND trim(f_raw) LIKE '%eu-repo/semantics/conferenceobject' THEN 'conference-abstract'"
AVESIS_TYPE_HEAD = "WHEN f_prov IN ('repo', 'repo_backfill') AND f_host RLIKE '^avesis[.]' AND trim(f_raw) LIKE '%eu-repo/semantics/conferenceobject'"
AVESIS_TAIL_TYPE = "AND array_contains(f_dc_true, 'summary text') THEN 'conference-abstract'"
AVESIS_TAIL_RULE = "AND array_contains(f_dc_true, 'summary text') THEN '#3363: AVESIS page DC.type Summary Text -> conference-abstract'"


def idx(sub, start=0):
    for i in range(start, len(LINES)):
        if sub in LINES[i]:
            return i
    raise AssertionError(f'not found after line {start}: {sub}')


def test_type_case_order():
    """In the type CASE the two WHENs sit after the HAL poster rule and before the eu-repo conferenceObject map, so the
    title, DOI and tag rules above keep their verdict and the map no longer reaches these records."""
    hal = idx("WHEN f_halposter THEN 'conference-abstract'")
    crosbi = idx(CROSBI_TYPE, hal)
    avesis = idx(AVESIS_TYPE_HEAD, hal)
    assert LINES[avesis + 1].strip() == AVESIS_TAIL_TYPE
    eurepo = idx("trim(f_raw) LIKE '%/conferenceobject' THEN 'conference-paper'", hal)
    assert hal < crosbi < avesis < eurepo


def test_rule_case_twins():
    """The rule-name CASE has the same two WHENs at the same place, so classified_rule names the new rule."""
    hal = idx("WHEN f_halposter THEN '#1976: HAL record declares a poster -> conference-abstract'")
    crosbi = idx("WHEN f_crosbiabs AND trim(f_raw) LIKE '%eu-repo/semantics/conferenceobject' THEN '#3363: CROSBI", hal)
    avesis = idx(AVESIS_TYPE_HEAD, crosbi)
    assert LINES[avesis + 1].strip() == AVESIS_TAIL_RULE
    eurepo = idx("trim(f_raw) LIKE '%/conferenceobject' THEN 'K: raw eu-repo/semantics map'", hal)
    assert hal < crosbi < avesis < eurepo
    # exactly one type WHEN and one rule WHEN per system
    assert sum(CROSBI_TYPE in l for l in LINES) == 1
    assert sum(AVESIS_TYPE_HEAD in l for l in LINES) == 2


def test_crosbi_feature_wiring():
    """crosbi_abstract reads CROSBI's own records only, keeps the latest record per OAI id, names both abstract types, and
    reaches the cascade as f_crosbiabs through a repo-only join."""
    s = CELL.index('crosbi_abstract AS (')
    cte = CELL[s:CELL.index('\n),', s)]
    assert "FROM openalex.repo.repo_items" in cte
    assert "repository_id = 'croris_crosbi'" in cte
    assert "max_by(`ns0:metadata`.`ns1:dc`.`dc:type`, struct(`ns0:header`.`ns0:datestamp`, ingested_at))" in cte
    assert "'sažetak izlaganja sa skupa'" in cte and "'prošireni sažetak izlaganja sa skupa'" in cte
    assert "LEFT JOIN crosbi_abstract ca ON ca.oai_id = loc.native_id AND loc.provenance IN ('repo', 'repo_backfill')" in CELL
    assert "(ca.oai_id IS NOT NULL) AS crosbi_abstract" in CELL
    assert "coalesce(crosbi_abstract, false) AS f_crosbiabs" in CELL


def _dc_true_regex():
    """f_dc_true's regex as Python re (\\p{L}\\p{N} -> \\w, which also takes these letters and digits)."""
    line = next(l for l in LINES if 'AS f_dc_true,' in l)
    lit = re.search(r"'\\u0001'\)\), '((?:[^'\\]|\\.)*)'", line).group(1).replace('\\\\', '\\')
    return lit.replace('\\p{L}\\p{N}', '\\w')


def dc_true(tags):
    rx = _dc_true_regex()
    vals = re.findall(rx, '\u0001'.join(tags).lower())
    return [v.strip().rstrip('"/').strip() for v in vals]


def test_avesis_page_tag_reads_summary_text():
    """The stored AVESIS tag (as openalex.landing_page.meta_tags_for_work_type holds it) gives f_dc_true 'summary text';
    a full paper's page gives 'full text', which the rule leaves alone."""
    abstract = ['<meta name="DC.type" content="Summary Text" />', '<meta name="citation_title" content="Bir özet" />']
    full = ['<meta name="DC.type" content="Full Text" />']
    assert 'summary text' in dc_true(abstract)
    assert 'summary text' not in dc_true(full) and 'full text' in dc_true(full)


def test_avesis_host_pattern():
    host_rx = re.search(r"f_host RLIKE '([^']*)'", next(l for l in LINES if AVESIS_TYPE_HEAD in l)).group(1)
    host_rx = host_rx.replace('[.]', r'\.')
    for h in ('avesis.gazi.edu.tr', 'avesis.istanbul.edu.tr', 'avesis.metu.edu.tr'):
        assert re.search(host_rx, h), h
    for h in ('open.metu.edu.tr', 'www.avesis.com', 'notavesis.gazi.edu.tr', 'www.croris.hr'):
        assert not re.search(host_rx, h), h


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
