"""AEI's older grants from Spain's subsidy database (source bdns_aei; oxjob #3301).

BDNS gives a payment code, the call's legal name and the beneficiary, no project title or summary. A payment listed in award_copy_titles
(a frozen list checked in a blind on 23 Dec 2026: one payment for one AEI grant, or one grant paid in two) shows the AEI grant's title and
summary, which the list carries; numbers, amounts, dates and every other field stay BDNS's. The dev check runs the mapping on Spark.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/bdns_aei.sql').read_text()
AEI = 4320335598


def squash(s):
    return ' '.join(s.split())


def test_listed_payments_take_aei_title_and_summary_and_nothing_else():
    s = squash(MAP)
    assert 'COALESCE(t.title, g.call_title) as display_name' in s
    assert 't.summary as description' in s
    assert 'LEFT JOIN aei_titles t ON t.code_lower = lower(trim(g.grant_code))' in s
    used = set(re.findall(r'\bt\.(\w+)', s.split('awards_transformed AS', 1)[1]))
    assert used == {'title', 'summary', 'code_lower'}, used


def test_list_is_aei_only_and_no_other_file_is_read():
    s = squash(MAP)
    assert f'FROM openalex.awards.award_copy_titles WHERE funder_id = {AEI}' in s
    assert 'read_files' not in s and 'awards_objects' not in s


def test_payments_not_listed_keep_the_call_name_and_no_summary():
    s = squash(MAP)
    assert s.count('LEFT JOIN aei_titles') == 1 and 'JOIN aei_titles' not in s.replace('LEFT JOIN aei_titles', '')
    assert "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.grant_code)))) % 9000000000 as id" in s
    assert 'g.grant_code as funder_award_id' in s and 'TRY_CAST(g.amount AS DOUBLE) as amount' in s
