"""NIH multi-PI awards serve every PI (oxjob #2652, ZD 30416, 20 Dec 2026).

NIH names every PI of a multi-PI award in pi_names ('BACKES, CARL  (contact)' + chr(59) + 'SLAUGHTER, JONATHAN LEE'), sorted by
name with the contact PI marked. The mapping served the first name as lead and investigators NULL, so every other PI was
missing: 52,203 of 585,564 projects list more than one PI. The other PIs now become investigators[], split as the lead is. The
lead is unchanged, so the content gate's lead and institution checks see no change.

The SQL's pieces are pinned here and mirrored in Python (re.ASCII: Spark's Java regex reads \\s as ASCII), with real
pi_names strings as cases. The mapping was also run on Databricks over openalex.awards.nih_grants_raw (#2652's Log, 20 Dec).
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/sources/nih_exporter.sql').read_text()
SEP = chr(59)
CONTACT = r'\s*\(contact\)\s*'


def other_pis(pi_names):
    """parsed_all.other_pis: every name after the first, marker dropped, blanks and repeats out, never the lead's own name."""
    if not pi_names:
        return []
    parts = pi_names.split(SEP)
    lead = re.sub(CONTACT, '', parts[0].strip(' '), flags=re.ASCII).strip(' ')
    rest = [re.sub(CONTACT, '', x, flags=re.ASCII).strip(' ') for x in parts[1:]]
    return list(dict.fromkeys(x for x in rest if x != '' and x != lead))


def investigators(pi_names):
    """awards_transformed.investigators: (given, family) per other PI, or None when NIH lists one PI."""
    out = []
    for p in other_pis(pi_names):
        if ',' in p:
            given = re.sub(r'\s+', ' ', re.sub(r'\([^)]*\)', ' ', p.split(',')[1]), flags=re.ASCII).strip(' ') or None
            family = p.split(',')[0].strip(' ') or None
        else:
            given, family = None, p.strip(' ')
        out.append((given, family))
    return out or None


def test_sql_carries_the_rule():
    assert "END as other_pis" in SQL
    assert "x -> TRIM(REGEXP_REPLACE(x, '\\\\s*\\\\(contact\\\\)\\\\s*', ''))" in SQL
    assert "slice(split(r.pi_names, chr(59)), 2, greatest(size(split(r.pi_names, chr(59))) - 1, 0))" in SQL
    assert "CASE WHEN size(g.other_pis) > 0 THEN transform(g.other_pis, p -> struct(" in SQL
    assert "REGEXP_REPLACE(REGEXP_REPLACE(split(p, ',')[1], '\\\\([^)]*\\\\)', ' '), '\\\\s+', ' ')" in SQL
    # both branches of parsed_grants carry the list to awards_transformed
    assert SQL.count('nih_abstract, other_pis') == 2
    # the lead is built as before: first name, the gate's lead checks unchanged
    assert "THEN TRIM(split(r.pi_names, chr(59))[0])" in SQL
    assert "Co-lead and other investigators (NULL for now" not in SQL


def test_ticket_30416_awards():
    """UH3HL161338 (G9000895948) and UH3OD035536 (G9000896974): Jonathan L. Slaughter is a PI on both."""
    assert investigators('BACKES, CARL  (contact)' + SEP + 'SLAUGHTER, JONATHAN LEE') == [('JONATHAN LEE', 'SLAUGHTER')]
    assert investigators('KEIM, SARAH ' + SEP + 'LYNCH, COURTNEY DENNING-JOHNSON' + SEP + 'SLAUGHTER, JONATHAN LEE (contact)'
                         + SEP + 'VENKATESH, KARTIK KAILAS') == [
        ('COURTNEY DENNING-JOHNSON', 'LYNCH'), ('JONATHAN LEE', 'SLAUGHTER'), ('KARTIK KAILAS', 'VENKATESH')]


def test_one_pi_is_null_as_before():
    assert investigators('SLAUGHTER, JONATHAN LEE (contact)') is None
    assert investigators('SLAUGHTER, JONATHAN LEE (contact)' + SEP) is None
    assert investigators(None) is None


def test_real_names_split():
    # a nickname is dropped without joining its neighbours
    assert investigators('GAYKALOVA, DARIA A (contact)' + SEP + 'IZUMCHENKO, EVGENY (EUGENE) G') == [('EVGENY G', 'IZUMCHENKO')]
    # the contact marker after a nickname
    assert investigators('REVELO, XAVIER ' + SEP + 'VAN BERLO, JOHANNES (JOP)  (contact)') == [('JOHANNES', 'VAN BERLO')]
    # a trailing comma (73 names) and a blank family name (1)
    assert investigators('A, B (contact)' + SEP + 'WRAY, LAURA ODELL,') == [('LAURA ODELL', 'WRAY')]
    assert investigators('A, B (contact)' + SEP + ', LORI M') == [('LORI M', None)]
    # a repeat of a co-PI, or of the lead, is kept once / left out
    assert investigators('A, B (contact)' + SEP + 'C, D' + SEP + 'C, D' + SEP + 'A, B') == [('D', 'C')]
