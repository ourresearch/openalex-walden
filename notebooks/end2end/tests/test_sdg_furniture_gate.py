#!/usr/bin/env python3
"""Offline checks for oxjob #2703: CreateWorksEnriched serves no SDG on page furniture the topic model calls not
classifiable (typed paratext / erratum / retraction, or a furniture or notice title), and (oxjob #3901) none on a work
with no title. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_sdg_furniture_gate.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksEnriched.ipynb'

# Titles the gate must take (given the not-classifiable verdict) and real titles it must leave alone.
FURNITURE = [
    'Editorial Board', 'Table of Contents', 'Issue Information', 'Cover', 'Announcements', 'News', 'Notices',
    'Employment Information', 'Job vacancies at the ECDC', 'CME Quiz', 'Abstract Withdrawn', 'TCT-108 Abstract Withdrawn',
    'BJN volume 106 issue 7 Cover and Back matter', 'Upcoming Events in Pediatric Cardiology',
    'Medical Diary for the ensuing Week.', 'Publications Received', 'Errata', 'Reviewers',
    'Self-Assessment Quiz: Answers, Critiques, and References', 'Keyword index to volume 12', 'Conference calendar',
    'Calendar of Events', 'Contents of volume', 'Contents digest', 'Sumário', '奥付', 'Subject Index', 'Thanks to reviewers',
    'Positions available', 'The Endocrine Society Placement Service', 'News and announcements',
    'Announcement of future meetings', '  Editorial board  ', 'Index:', 'Cumulative index to subjects for volume 16',
    'Annual index volume 12', 'Front material', 'Back matter vol. 3 (2), 1990', 'CNS Placement Service',
    'Author and title indexes for volume 21, 2002', 'Meetings and Conferences · Tagungen und Kongresse',
]
CONTENT = [
    'Contents of heavy metals in drinking water', 'A global crop calendar for sustainable agriculture',
    'Calendar anomalies in stock markets', 'Stock market reactions to earnings announcements',
    'Monetary policy announcements', 'Editorial board diversity in medical journals', 'Employment', 'Jobs',
    'Employment opportunities for women in rural India', 'Corrections', 'Copyright', 'Advertising', 'In brief', 'Agenda',
    'Events', 'Educational opportunities', 'Mayan calendar', 'Effect of drug X [NCT01234567]',
    'Announcement of a new species of frog', 'New products from agricultural waste', 'Appointments', 'Retirements',
    'Lithium-ion battery calendar aging', 'Calendar of State Papers Domestic', 'Index of Mannheim and mortality in sepsis',
    'Gender inequality at scientific meetings and conferences', 'Volume index of industrial production',
    'Annual index of consumer prices', 'Front materials for perovskite solar cells',
    'Evaluation of a supported employment placement service for people with schizophrenia',
]


def merge_cell():
    nb = json.loads(NB.read_text(encoding='utf-8'))
    cells = [c['source'] for c in nb['cells'] if c['cell_type'] == 'code'
             and 'MERGE INTO openalex.works.openalex_works_build' in c['source'] and 'works_sdg_jev' in c['source']]
    assert len(cells) == 1
    return cells[0]


def sdg_assignments(sql):
    return re.findall(r'  target\.sustainable_development_goals = CASE\n.*?ELSE source\.sustainable_development_goals END,\n',
                      sql, re.S)


def title_regex(sql):
    """The RLIKE literal of the gate, as Python sees it: the SQL literal doubles each backslash."""
    m = re.search(r"RLIKE\n\s*'(\^\(.*?\)\$)'\)", sdg_assignments(sql)[0], re.S)
    return re.compile(m.group(1).replace('\\\\', '\\'))


def normalize(title):
    """Python mirror of LOWER(REGEXP_REPLACE(title, '^\\s+|[\\s.:;,]+$', ''))."""
    return re.sub(r'^\s+|[\s.:;,]+$', '', title).lower()


def test_both_clauses_carry_the_same_gate():
    sql = merge_cell()
    a = sdg_assignments(sql)
    assert len(a) == 2 and a[0] == a[1]
    assert "WHEN source.sustainable_development_goals IS NULL THEN target.sustainable_development_goals" in a[0]
    assert ("WHEN target.title IS NULL OR LENGTH(TRIM(target.title)) = 0\n"
            "      OR COALESCE(source.topics_not_classifiable, FALSE)\n      AND ((CASE") in a[0]   # oxjob #3901: no title, no SDG
    assert "COALESCE(source.topics_not_classifiable, FALSE)" in a[0]
    # oxjob #2198: the MERGE that sets the gate also sets type from tonight's work-type decisions; the gate reads that type
    assert ("((CASE WHEN source.type_decision.served THEN source.served_type ELSE target.type END) IN ('paratext', "
            "'erratum', 'retraction')") in a[0]
    assert "THEN FILTER(source.sustainable_development_goals, x -> FALSE)" in a[0]
    assert 'not_classifiable AS topics_not_classifiable' in sql
    assert 'COALESCE(source.sustainable_development_goals, target.sustainable_development_goals)' not in sql


def test_title_regex():
    rx = title_regex(merge_cell())
    missed = [t for t in FURNITURE if not rx.match(normalize(t))]
    taken = [t for t in CONTENT if rx.match(normalize(t))]
    assert not missed, missed
    assert not taken, taken


if __name__ == '__main__':
    test_both_clauses_carry_the_same_gate()
    test_title_regex()
    print('ok')
