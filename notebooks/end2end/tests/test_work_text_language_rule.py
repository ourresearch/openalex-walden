#!/usr/bin/env python3
"""Checks for oxjob #4000: works take the language of their stored article text (CreateWorkTextLanguage).

Offline (pytest, no warehouse): the guards that would hurt if an edit lost them.

Run from any directory: python3 notebooks/end2end/tests/test_work_text_language_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NB = json.loads((ROOT / 'notebooks/end2end/CreateWorkTextLanguage.ipynb').read_text())
# code cells without comments, whitespace collapsed
CELLS = [re.sub(r'\s+', ' ', re.sub(r'--[^\n]*', '', ''.join(c['source']))).strip() for c in NB['cells'] if c['cell_type'] == 'code']


def index(start):
    hits = [i for i, c in enumerate(CELLS) if c.startswith(start)]
    assert len(hits) == 1, (start, hits)
    return hits[0]


READ = index('MERGE INTO openalex.works.work_fulltext_language t')
DELTA = index('CREATE OR REPLACE TABLE openalex.works.work_fulltext_language_delta')
LOG = index('MERGE INTO openalex.works.work_fulltext_language_labels')
WRITE = index('MERGE INTO openalex.works.location_enrichments')
BATCH = index('UPDATE openalex.works.work_fulltext_language SET batch_at')
JUDGED = index('UPDATE openalex.works.work_fulltext_language SET judged_at')


def test_curated_and_pulled_works_are_left_alone():
    assert re.search(r"LEFT ANTI JOIN \(SELECT work_id FROM openalex\.works\.work_field_curations WHERE property = 'language'\)", CELLS[DELTA])
    assert 'NOT coalesce(w.is_pulled, false)' in CELLS[DELTA]


def test_log_then_write_then_judged():
    assert READ < BATCH < DELTA < LOG < WRITE < JUDGED


def test_log_and_state_tables_are_never_replaced():
    for t in ('work_fulltext_language', 'work_fulltext_language_labels'):
        index(f'CREATE TABLE IF NOT EXISTS openalex.works.{t} (')
        assert not any(re.search(rf'(REPLACE|DROP) TABLE (IF EXISTS )?openalex\.works\.{t}\b', c) for c in CELLS)


def test_write_only_over_the_label_it_logged():
    matched = re.findall(r'WHEN MATCHED (.*?) THEN', CELLS[WRITE])
    assert len(matched) == 1 and 'e.language_classification <=> k.lc_stored' in matched[0]


def test_only_tonights_batch_of_published_works_is_judged():
    assert 'judged_at IS NULL AND work_id IN (SELECT id FROM openalex.works.openalex_works)' in CELLS[BATCH]
    assert 'WHERE r.batch_at IS NOT NULL AND r.judged_at IS NULL' in CELLS[DELTA]
    assert CELLS[JUDGED].endswith('WHERE batch_at IS NOT NULL AND judged_at IS NULL')
    assert 't.batch_at = NULL, t.judged_at = NULL' in CELLS[READ]


def test_text_decides_alone_only_where_it_passed_its_bar():
    assert "dir = 'en2x' AND NOT x AND b IN ('ru','uk','be','id','ms') AND coalesce(cited_by_count, 999) < 50 AS text_alone" in CELLS[DELTA]
    assert "WHERE text_alone OR (sup <> 'none' AND (" in CELLS[DELTA]


def test_watermark_is_a_scalar_subquery():
    assert re.search(r'f\.updated_at > \(SELECT COALESCE\(max\(text_updated_at\) - INTERVAL 24 HOURS', CELLS[READ])


def test_task_is_off_the_critical_path():
    yaml = (ROOT / 'jobs/walden_end2end.yaml').read_text()
    # comment lines out, then one block per task
    tasks = re.split(r'(?m)^        - task_key: ', re.sub(r'(?m)^\s*#.*\n', '', yaml))[1:]
    mine = [t for t in tasks if t.startswith('Work_Text_Language\n')]
    assert len(mine) == 1
    assert re.findall(r'- task_key: (\S+)', mine[0]) == ['Works_Fulltext']
    assert not any(re.search(r'- task_key: Work_Text_Language\b', t) for t in tasks)


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
            print('ok', name)
