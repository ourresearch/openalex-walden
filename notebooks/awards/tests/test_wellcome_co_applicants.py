"""Wellcome's other applicants are investigators (oxjob #3296, 11 Dec 2026).

Wellcome's file names each grant's co-applicants in one column, "Other Applicant(s)" ("Dr A B, Prof C D", up to 39), which the
monthly fetcher keeps as other_applicants; the mapping served investigators NULL on every Wellcome award. The mapping now splits
the column into investigators[] with one names rule, which also takes the title off the lead's given name ("Dr Kyle" -> "Kyle").

The rule's regexes are pinned here and mirrored in Python (re.ASCII: Spark's Java regex reads \\s and \\S as ASCII), with the
real strings from the September 2026 file as cases. Family name, in order: the surname Wellcome gives the same name as a lead
the surname Wellcome gives the same name as a lead (Wellcome's own split, 41% of co-applicants), else what follows " - ",
else the last word with its particles.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
AWARDS = ROOT / 'notebooks/awards'
SQL = (AWARDS / 'sources/wellcome_trust.sql').read_text()
ARC = (AWARDS / 'sources/arc.sql').read_text()


def rule(name):
    """The names rule's literal `name` from wellcome_names_rule, as the regex Spark compiles."""
    m = re.search(r"'((?:[^']|'')*)' AS " + name + r"\b", SQL)
    assert m, name
    return m.group(1).replace('\\\\', '\\')


TITLES, NICKNAME, GIVEN_FAMILY = rule('titles'), rule('nickname'), rule('given_family')


def clean(piece):
    """One comma piece: trim, nickname out, trim, titles out, trim (Spark's trim: spaces only)."""
    s = re.sub(NICKNAME, '', piece.strip(' '), flags=re.ASCII).strip(' ')
    return re.sub(TITLES, '', s, flags=re.ASCII).strip(' ')


def split(name, lead_surnames=None):
    """(given, family) for a cleaned name, as the investigators CASE gives it."""
    s = (lead_surnames or {}).get(name.lower())
    if s is not None and name.lower().endswith(' ' + s.lower()):
        return re.sub(r'\s+-\s*$', '', name[:len(name) - len(s)], flags=re.ASCII).strip(' ') or None, name[len(name) - len(s):]
    if ' - ' in name:
        return name.split(' - ', 1)[0].strip(' ') or None, name.rsplit(' - ', 1)[1].strip(' ')
    m = re.match(GIVEN_FAMILY, name, flags=re.ASCII)
    return (m.group(1) or None, m.group(2)) if m else (None, name)


def investigators(other_applicants, lead, lead_surnames=None):
    pieces = [clean(x) for x in (other_applicants or '').split(',')]
    lead_clean = clean(lead).lower()
    names = list(dict.fromkeys(x for x in pieces if x != '' and x.lower() not in ('anonymised', 'no data available')
                               and x.lower() != lead_clean))
    # sort_array: ascending, a NULL given name first
    return sorted((split(x, lead_surnames) for x in names), key=lambda p: (p[0] is not None, p[0] or '', p[1])) or None


def test_titles_are_the_teams_list_with_wellcomes_honours():
    """names card 5: one title list across sources; Wellcome adds the honours it prints (Prof Sir, Dame, Lord, Lady)."""
    team = re.findall(r"'\^\(\((Dr\|Prof\|[^)]*)\)", ARC)
    assert team and len(set(team)) == 1
    assert TITLES == '^((' + team[0] + '|Sir|Dame|Lord|Lady)\\.?\\s+)+'


def test_kyles_grant_lists_jason():
    """G9001312159 (323416/Z/24/Z), the ticket: lead Dr Kyle Demes, other applicant Mr Jason Priem."""
    assert investigators('Mr Jason Priem', 'Dr Kyle Demes') == [('Jason', 'Priem')]


def test_real_names_split():
    cases = {
        'Prof Sir Magdi Yacoub': ('Magdi', 'Yacoub'),                         # stacked titles
        'Dr Tippawan - Prapamontol': ('Tippawan', 'Prapamontol'),             # Wellcome's " - " between given and family
        'Prof Harry - Campbell': ('Harry', 'Campbell'),
        'Miss Catarina de Brito e Raimundo': ('Catarina', 'de Brito e Raimundo'),
        'Prof Jantina De Vries': ('Jantina', 'De Vries'),
        'Dr David A van Heel': ('David A', 'van Heel'),
        'Dr Chui Man (Ruby) Chau': ('Chui Man', 'Chau'),                      # nickname out
        'Prof Adrianus (Arjen) M Dondorp': ('Adrianus M', 'Dondorp'),
        'Dr L D E Ikamari': ('L D E', 'Ikamari'),                             # an initial E is not the particle e
        'Andrew E Firth': ('Andrew E', 'Firth'),
        'Mr Jonathan J Stadler': ('Jonathan J', 'Stadler'),                   # no title
        'Dr Sinead Delany-Moretlwe': ('Sinead', 'Delany-Moretlwe'),
        'Dr. Hans Mueller': ('Hans', 'Mueller'),
        'Dr Smith': (None, 'Smith'),                                          # one word after the title
        '(Arjen) Prof Adrianus M Dondorp': ('Adrianus M', 'Dondorp'),         # a nickname first: trimmed before the titles
    }
    for raw, want in cases.items():
        assert split(clean(raw)) == want, raw


def test_wellcomes_own_surname_wins():
    """A co-applicant who leads another grant takes the surname Wellcome gives there (double surnames with no particle)."""
    leads = {'jimena leiva roesch': 'Leiva Roesch'}
    assert split(clean('Ms Jimena Leiva Roesch'), leads) == ('Jimena', 'Leiva Roesch')
    assert split(clean('Ms Jimena Leiva Roesch')) == ('Jimena Leiva', 'Roesch')
    # " - " can sit inside a surname Wellcome gives ("Knowles - Dixon"); a given name never keeps a trailing " -"
    assert split(clean('Miss Shelley R L Knowles - Dixon'), {'shelley r l knowles - dixon': 'Knowles - Dixon'}) == ('Shelley R L', 'Knowles - Dixon')
    assert split(clean('Miss baoyue - zhang'), {'baoyue - zhang': 'zhang'}) == ('baoyue', 'zhang')


def test_list_is_sorted_once_each_without_the_lead():
    """Wellcome reorders the list between editions (2,276 grants, Sep 2025 -> Sep 2026): sorted, the award does not change."""
    a = investigators('Prof Chris Lintott, Dr Michele Darrow, Dr Mark Basham', 'Prof Ann Lead')
    b = investigators('Dr Mark Basham, Prof Chris Lintott, Dr Michele Darrow, Mr Mark Basham', 'Prof Ann Lead')
    assert a == b == [('Chris', 'Lintott'), ('Mark', 'Basham'), ('Michele', 'Darrow')]
    assert investigators('Dr Ann Lead, , Prof Bo Kim, Anonymised', 'Prof Ann Lead') == [('Bo', 'Kim')]
    assert investigators(None, 'Prof Ann Lead') is None


def test_mapping_shape():
    """Investigators come from other_applicants, sorted, with no institution each (the grant's org is the lead's, as NSF's
    co-PIs); the lead loses its title; Wellcome has no co-lead role."""
    flat = ' '.join(SQL.split())
    assert "split(coalesce(w.other_applicants, ''), ',')" in flat
    assert 'sort_array(transform(w.co_applicants, p -> struct(' in flat
    assert 'CAST(NULL AS STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>) as affiliation' in flat
    assert ") END as investigators," in flat
    # "No data available" names no one: the lead keeps the grant's institution without a name
    assert "WHEN w.lead_applicant_name IS NOT NULL THEN struct(" in flat
    assert "CASE WHEN w.lead_applicant_name <> 'No data available' THEN w.parsed_family_name END as family_name" in flat
    assert "w.recipient_org_name as name" in flat
    assert "concat(trim(regexp_replace(trim(w.parsed_given_name), w.nickname, '')), ' '), w.titles, '')" in flat
    assert ') as co_lead_investigator' in flat and 'not available in this format' not in flat
    assert "HAVING count(DISTINCT trim(w.applicant_surname)) = 1" in flat
    assert ';' not in SQL
