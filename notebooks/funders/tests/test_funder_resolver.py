"""The shared funder name matcher (notebooks/funders/resolver/funder_resolver.sql, oxjob #2373).

The resolver's own SQL text runs here in DuckDB, unchanged, over a small catalogue. Three one-line macros stand in for Spark
functions DuckDB names differently, and two for the Nightly's number functions. Skips without duckdb.
Run: python3 -m pytest notebooks/funders/tests/test_funder_resolver.py -q
"""
import re
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'resolver'))
from funder_name_key import funder_leaf_key, funder_name_key  # noqa: E402

duckdb = pytest.importorskip('duckdb')
SQL = (HERE.parent / 'resolver' / 'funder_resolver.sql').read_text()

FWF, FIONA, NSF, NSF_LK, NIH, NCI, DFG, MOE_KR, MOE_TW, ERC, NOROR, DUP_A, DUP_B, CHILD_A, CHILD_B, GOETHE, AKA, MRC, DKFZ = range(1, 20)
#           id      display name                               other names                         country ror      family
FUNDERS = [(FWF,    'Austrian Science Fund',                   ['FWF', 'Fonds zur Förderung der wissenschaftlichen Forschung'], 'AT', 'rfwf00000', 'G1'),
           (FIONA,  'Fiona Wood Foundation',                   ['FWF'],                             'AU', 'rfiona000', 'G2'),
           (NSF,    'National Science Foundation',             ['NSF'],                             'US', 'rnsf00000', 'G3'),
           (NSF_LK, 'National Science Foundation of Sri Lanka', ['National Science Foundation', 'NSF'], 'LK', 'rnsflk000', 'G4'),
           (NIH,    'National Institutes of Health',           ['NIH'],                             'US', 'rnih00000', 'G5'),
           (NCI,    'National Cancer Institute',               ['NCI'],                             'US', 'rnci00000', 'G5'),
           (DFG,    'Deutsche Forschungsgemeinschaft',         ['DFG', 'German Research Foundation'], 'DE', 'rdfg00000', 'G7'),
           (MOE_KR, 'Ministry of Education',                   [],                                  'KR', 'rmoekr000', 'G8'),
           (MOE_TW, 'Ministry of Education',                   [],                                  'TW', 'rmoetw000', 'G9'),
           (ERC,    'European Research Council',               ['ERC'],                             None, 'rerc00000', 'G10'),
           (NOROR,  'Zeta',                                    [],                                  'FR', None,        'G11'),
           (DUP_A,  'Twin Council',                            [],                                  'CA', 'rtwina000', 'G12'),
           (DUP_B,  'Twin Council',                            [],                                  'CA', 'rtwinb000', 'G12'),
           (CHILD_A, 'Framework Programme Alpha',              ['Alpha Programme'],                 'BE', 'rshared00', 'G14'),
           (CHILD_B, 'Framework Programme Beta',               [],                                  'BE', 'rshared00', 'G14'),
           (GOETHE, 'Goethe Society for Research',             [],                                  'DE', 'rgoethe00', 'G16'),
           (AKA,    'Academy of Finland',                      ['Suomen Akatemia'],                 'FI', 'raka00000', 'G17'),
           (MRC,    'Medical Research Council',                ['MRC'],                             'GB', 'rmrc00000', 'G18'),
           (DKFZ,   'German Cancer Research Center',           [],                                  'DE', 'rdkfz0000', 'G19')]
# today's signed lookup: names with one owner, plus the keep list's choice for "national science foundation" and "fwf"
LOOKUP = [('exact', 'austrian science fund', FWF), ('exact', 'fwf', FWF), ('exact', 'national science foundation', NSF),
          ('exact', 'national institutes of health', NIH), ('exact', 'deutsche forschungsgemeinschaft', DFG), ('exact', 'dfg', DFG),
          ('exact', 'zeta', NOROR), ('exact', 'twin council', DUP_A), ('exact', 'alpha programme', CHILD_A),
          ('exact', 'european research council', ERC), ('reviewed', 'us nih', NIH), ('programme', 'horizon alpha', CHILD_A),
          ('exact', 'research and development', DFG), ('exact', 'goethe society for research', GOETHE),
          ('exact', 'academy of finland', AKA), ('exact', 'medical research council', MRC), ('exact', 'german cancer research center', DKFZ)]
ROR_NAMES = [('National Science Foundation', 'rnsf00000', 'US'),
             ('National Institutes of Health', 'rnih00000', 'US'), ('National Institutes of Health', 'rmyhealth', 'MY'),
             ('Austrian Science Fund', 'rfwf00000', 'AT'),
             ('Medical Research Council', 'rmrc00000', 'GB'), ('Medical Research Council', 'rmrcza000', 'ZA')]
HOLDS = [('goethe society for research', 'reviewed_generic_ambiguity')]
PREFIXES = [('10.55776', FWF)]


class Db:
    def __init__(self):
        self.con = con = duckdb.connect()
        con.execute("ATTACH ':memory:' AS openalex")
        con.execute('CREATE SCHEMA openalex.awards')
        # Spark functions under DuckDB's names
        con.execute("CREATE MACRO substring_index(s, d, n) AS array_to_string(list_slice(string_split(s, d), 1, n), ' ')")   # d is always a space here
        con.execute("CREATE MACRO regexp_like(s, p) AS regexp_matches(s, p)")
        con.execute("CREATE MACRO regexp_count(s, p) AS len(regexp_extract_all(s, p))")
        # stand-ins for the Nightly's number functions: the key is the number without punctuation; FWF's format is a letter
        # or two and 3-5 digits, NSF's is 7 digits, NIH's is R01 and so on
        con.execute(f"CREATE MACRO openalex.awards.award_norm_key(f, a, side) AS CASE WHEN f = {NSF} AND regexp_matches(a, '[0-9]{{7}}') "
                    "THEN regexp_extract(a, '([0-9]{7})', 1) ELSE lower(regexp_replace(a, '[^A-Za-z0-9]', '', 'g')) END")
        con.execute(f"CREATE MACRO openalex.awards.award_fits_format(f, a) AS CASE WHEN f = {FWF} THEN regexp_matches(a, '^[A-Z]{{1,2}} ?[0-9]{{3,5}}') "
                    f"WHEN f = {NSF} THEN regexp_matches(a, '[0-9]{{7}}') WHEN f = {NIH} THEN regexp_matches(a, '^R[0-9]{{2}}') ELSE false END")
        for ddl in ('funder_mentions (mention_id VARCHAR, source VARCHAR, record_id VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR, leaf_key VARCHAR, deposit_ror VARCHAR)',
                    'funder_mention_numbers (mention_id VARCHAR, award_id VARCHAR)',
                    'funder_resolver_catalogue (funder_id BIGINT, display_key VARCHAR, country_code VARCHAR, ror_key VARCHAR, family_id VARCHAR)',
                    'funder_resolver_names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT, is_display BOOLEAN)',
                    'funder_resolver_ror_names (name_key VARCHAR, raw_key VARCHAR, ror_key VARCHAR, country_code VARCHAR)',
                    'funder_resolver_holds (name_key VARCHAR, reason VARCHAR)',
                    'funder_resolver_lookup (rule VARCHAR, raw_key VARCHAR, name_key VARCHAR, funder_id BIGINT)',
                    'funder_grant_doi_prefixes (prefix VARCHAR, funder_id BIGINT)',
                    'funder_registry_keys (funder_id BIGINT, award_key VARCHAR)',
                    'funder_number_shapes (funder_id BIGINT, kind VARCHAR, shape VARCHAR, n BIGINT, rk BIGINT)',
                    'work_author_countries (work_id BIGINT, country_code VARCHAR)'):
            con.execute('CREATE TABLE ' + ddl)
        for fid, name, others, cc, ror, fam in FUNDERS:
            con.execute('INSERT INTO funder_resolver_catalogue VALUES (?, ?, ?, ?, ?)', [fid, funder_name_key(name), cc, ror, fam])
            for i, written in enumerate([name] + others):
                con.execute('INSERT INTO funder_resolver_names VALUES (?, ?, ?, ?)', [funder_name_key(written), written.strip().lower(), fid, i == 0])
        con.executemany('INSERT INTO funder_resolver_lookup VALUES (?, ?, ?, ?)', [(r, k, funder_name_key(k), f) for r, k, f in LOOKUP])
        con.executemany('INSERT INTO funder_resolver_ror_names VALUES (?, ?, ?, ?)', [(funder_name_key(n), n.strip().lower(), r, c) for n, r, c in ROR_NAMES])
        con.executemany('INSERT INTO funder_resolver_holds VALUES (?, ?)', HOLDS)
        con.executemany('INSERT INTO funder_grant_doi_prefixes VALUES (?, ?)', PREFIXES)
        self.n = 0
        self.works = {}

    def mention(self, name, countries=(), numbers=(), source='crossref', record=None, ror=None):
        """One written funder name on a record. A new record (and paper) each time unless `record` is given."""
        self.n += 1
        mid = f'm{self.n}'
        record = record or f'10.1/{self.n}'
        work = self.works.setdefault(record, 1000 + len(self.works))
        self.con.execute('INSERT INTO funder_mentions VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                         [mid, source, record, work, name, funder_name_key(name), funder_leaf_key(name), ror])
        for c in countries:
            self.con.execute('INSERT INTO work_author_countries VALUES (?, ?)', [work, c])
        for a in numbers:
            self.con.execute('INSERT INTO funder_mention_numbers VALUES (?, ?)', [mid, a])
        return mid

    def shapes(self, funder, total, shapes):
        """What the funder's own numbers look like: total numbers on file, and n of them per shape, {('L' or 'G', shape): n}."""
        self.con.execute('INSERT INTO funder_number_shapes VALUES (?, ?, ?, ?, 1)', [funder, 'T', '', total])
        for (kind, shape), n in shapes.items():
            rk = 1 + sum(1 for (k2, _), n2 in shapes.items() if k2 == kind and n2 > n)
            self.con.execute('INSERT INTO funder_number_shapes VALUES (?, ?, ?, ?, ?)', [funder, kind, shape, n, rk])

    def registry(self, funder, number):
        self.con.execute('INSERT INTO funder_registry_keys VALUES (?, ?)', [funder, re.sub(r'[^a-z0-9]', '', number.lower())])

    def run(self):
        # each view is built as a table, in the file's order: the same text, and DuckDB need not re-plan the whole chain per query
        for stmt in [s for s in SQL.split(';\n') if 'CREATE OR REPLACE TEMP VIEW' in s]:
            self.con.execute(stmt.replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TEMP TABLE'))
        rows = self.con.execute('SELECT mention_id, funder_id, resolution_path, hold_reason, confirmed_by FROM funder_mention_resolution').fetchall()
        assert len(rows) == len({r[0] for r in rows}) == self.n                 # exactly one row per mention
        self.numbers = {}
        for mid, award, funder, kept, reason in self.con.execute(
                'SELECT mention_id, award_id, funder_id, kept, reason FROM funder_mention_number_resolution').fetchall():
            self.numbers.setdefault(mid, {})[award] = (kept, reason)
        return {r[0]: r[1:] for r in rows}


def one(name, countries=(), numbers=(), **kw):
    db = Db()
    m = db.mention(name, countries, numbers, **kw)
    return db.run()[m]


def link(name, countries=(), numbers=(), **kw):
    """The funder a mention is linked to (None when unresolved or held), and how."""
    funder, path, hold, confirmed = one(name, countries, numbers, **kw)
    return (None, hold) if hold or funder is None else (funder, path)


# ---------------------------------------------------------------- the file itself
def test_no_crossref_funder_id_anywhere():
    """Kyle, 19 Nov: stop matching funders by Crossref funder ID, everywhere. The resolver reads none."""
    low = SQL.lower()
    for banned in ('10.13039', 'fundref', 'funder_doi', 'crossref_id', 'funders.doi', 'f.doi'):
        assert banned not in low, banned


def test_plain_sql_only():
    """The same text runs on Databricks and in DuckDB: no Spark-only syntax, no backslashes inside patterns."""
    assert 'LATERAL VIEW' not in SQL and 'RLIKE' not in SQL and '\\' not in SQL


# ---------------------------------------------------------------- rule 1: the written name
def test_exact_name():
    assert link('Deutsche Forschungsgemeinschaft') == (DFG, 'exact')
    assert link('  deutsche forschungsgemeinschaft ') == (DFG, 'exact')


def test_escaped_names_resolve():
    """The brief's example: "Austrian Science Fund &#x28;FWF&#x29;" (PIPELINE-PLAN: W7225890836 serves no funder today)."""
    assert link('Austrian Science Fund &#x28;FWF&#x29;') == (FWF, 'variant')
    assert link('Austrian Science Fund &amp;#x28;FWF&amp;#x29;') == (FWF, 'variant')      # escaped twice
    assert link('Deutsche Forschungsgemeinschaft <i>(DFG)</i>') == (DFG, 'variant')


def test_variants_accents_punctuation_and_the():
    assert link('The Austrian Science Fund') == (FWF, 'variant')
    assert link('Fonds zur Forderung der wissenschaftlichen Forschung') == (FWF, 'variant')
    assert link('AUSTRIAN-SCIENCE FUND.') == (FWF, 'variant')


def test_own_acronym_before_or_after_the_name():
    assert link('FWF Austrian Science Fund') == (FWF, 'variant')
    assert link('Austrian Science Fund FWF') == (FWF, 'variant')
    assert link('Deutsche Forschungsgemeinschaft (DFG)') == (DFG, 'variant')
    assert link('NSF Austrian Science Fund')[0] is None                           # another funder's acronym proves nothing


def test_two_written_forms_of_one_acronym_still_give_one_answer():
    """A funder that lists "DFG" and "D.F.G." has two written forms with one key (the notebook's own assert caught this
    on dev, 19 Nov 2026: more than one answer for a mention)."""
    db = Db()
    db.con.execute('INSERT INTO funder_resolver_names VALUES (?, ?, ?, ?)', ['dfg', 'd.f.g.', DFG, False])
    m = db.mention('Deutsche Forschungsgemeinschaft (DFG)')
    assert db.run()[m][:2] == (DFG, 'variant')                                   # run() itself checks one row per mention


def test_piped_name_resolves_by_its_last_part():
    assert link('HHS | Deutsche Forschungsgemeinschaft') == (DFG, 'hierarchy')
    assert link('Bund ∣ German Research Foundation') == (DFG, 'hierarchy')      # the pipe some deposits use


def test_piped_name_last_part_takes_todays_exact_answer_when_two_funders_share_it():
    """"UKRI | Medical Research Council": two records go by the last part; today's lookup already chose one."""
    assert link('NSFGEO | National Science Foundation') == (NSF, 'hierarchy')


def test_exact_name_is_tested_as_written_and_a_variant_in_key_form():
    """Sri Lanka's NSF lists "National Science Foundation" too, so the name as written has two owners and is held. A name
    that only matches in key form is a variant: it needs one owner to have an answer at all, and gets the same holds."""
    assert link('National Science Foundation') == (None, 'duplicate_name_identity')
    assert one('Twin-Council') == (None, None, None, None)                        # two owners in key form: no answer, not a hold
    assert link('Alpha-Programme') == (None, 'target_ror_alias_scope')            # one owner in key form, held like the exact name


def test_two_letter_acronym_never_resolves_by_country():
    """"UK ..." is the country, not the University of Kentucky (gold set, 19 Nov 2026: 1 of 6 right)."""
    db = Db()
    for fid, cc in ((901, 'US'), (902, 'GB')):
        db.con.execute('INSERT INTO funder_resolver_catalogue VALUES (?, ?, ?, NULL, ?)', [fid, f'body {fid}', cc, f'G{fid}'])
        db.con.execute('INSERT INTO funder_resolver_names VALUES (?, ?, ?, ?)', ['uk', 'uk', fid, False])
    m = db.mention('UK Department for Business', ['US'])
    assert db.run()[m][0] is None


def test_reviewed_and_programme_aliases():
    assert link('US NIH') == (NIH, 'reviewed')
    assert link('Horizon Alpha') == (CHILD_A, 'programme')


def test_unknown_name_is_unresolved():
    assert one('Completely Unknown Body') == (None, None, None, None)


# ---------------------------------------------------------------- holds, and what confirms a held name
def test_shared_name_is_held_without_context():
    assert link('National Science Foundation') == (None, 'duplicate_name_identity')
    assert link('National Institutes of Health') == (None, 'global_name_ambiguity')     # a ROR organisation abroad has the name too


def test_tiebreak_confirms_a_held_name_by_author_country():
    funder, path, hold, confirmed = one('National Institutes of Health', ['US'])
    assert (funder, path, hold, confirmed) == (NIH, 'exact', None, 'country')
    assert link('Twin Council', ['FR']) == (None, 'duplicate_name_identity')              # nobody from Canada


def test_tiebreak_never_switches():
    """Authors in Sri Lanka: the tie-breaker would pick Sri Lanka's NSF. The name's own answer is the US NSF, so nothing is
    linked: not the US NSF (unconfirmed) and not Sri Lanka's (the tie-breaker only confirms)."""
    funder, path, hold, confirmed = one('National Science Foundation', ['LK'])
    assert hold == 'duplicate_name_identity' and confirmed is None
    assert link('National Science Foundation', ['LK']) == (None, 'duplicate_name_identity')


def test_tiebreak_never_answers_for_a_name_with_no_answer():
    """"Ministry of Education": two funders have it as their own name and the lookup has no entry. Korean authors alone
    don't make a link (the class scored 86.8% against the ID and 30 of 46 in the 19 Nov blind check)."""
    assert one('Ministry of Education', ['KR']) == (None, None, None, None)


def test_tiebreak_tie_goes_to_the_number():
    db = Db()
    db.registry(NSF, '1234567')
    a = db.mention('National Science Foundation', ['US', 'LK'], ['1234567'])
    b = db.mention('National Science Foundation', ['US', 'LK'])
    got = db.run()
    assert got[a][:3] == (NSF, 'exact', None) and got[a][3] == 'country_tie_registry'
    assert got[b][3] == 'country_tie_own_name'                                    # no number: whose own name it is


def test_reviewed_and_generic_holds_are_not_lifted():
    assert link('Goethe Society for Research', ['DE']) == (None, 'reviewed_generic_ambiguity')
    assert link('Goethe-Society for Research', ['DE']) == (None, 'reviewed_generic_ambiguity')   # held when written another way too
    assert link('Research and Development', ['DE']) == (None, 'generic_activity_name')


def test_one_word_name_of_a_funder_with_no_ror_is_held():
    assert link('Zeta') == (None, 'undocumented_short_name')
    assert link('Zeta', ['FR']) == (NOROR, 'exact')


def test_alias_of_a_funder_whose_ror_is_shared_is_held():
    assert link('Alpha Programme') == (None, 'target_ror_alias_scope')


# ---------------------------------------------------------------- rule 2: the funder's own grant DOI
def test_grant_doi_prefix_names_the_funder():
    """10.55776 is FWF's prefix (PIPELINE-PLAN: W7225885427 carries 10.55776/I6653)."""
    assert link('Some Unknown Programme', numbers=['10.55776/I6653']) == (FWF, 'grant DOI')
    assert link('Some Unknown Programme', numbers=['https://doi.org/10.55776/P36502']) == (FWF, 'grant DOI')
    assert link('Some Unknown Programme', numbers=['10.99999/X1'])[0] is None


def test_grant_doi_confirms_a_held_name_and_never_overrides_a_name():
    funder, path, hold, confirmed = one('FWF', numbers=['10.55776/COE12'])        # "FWF" alone: two owners
    assert (funder, path, hold, confirmed) == (FWF, 'exact', None, 'grant DOI')
    assert link('Deutsche Forschungsgemeinschaft', numbers=['10.55776/I6653']) == (DFG, 'exact')


# ---------------------------------------------------------------- rule 3: starts with a funder's name, in its country
def test_starts_with_needs_the_funders_country():
    name = 'Austrian Science Fund (FWF) doc.funds Biomolecular Structures and Interactions'
    assert link(name, ['AT', 'DE']) == (FWF, 'starts with')
    assert link(name, ['DE'])[0] is None
    assert link(name)[0] is None


def test_starts_with_stops_at_a_connector_or_another_funder():
    assert link('Austrian Science Fund and National Cancer Institute', ['AT'])[0] is None
    assert link('Austrian Science Fund of Tyrol', ['AT'])[0] is None
    assert link('Deutsche Forschungsgemeinschaft German Cancer Research Center', ['DE'])[0] is None    # two German funders in one string


def test_a_body_named_under_its_parent_goes_to_the_parent_never_to_a_namesake_abroad():
    """Jason's thesis check (oxjob #2367, 19 Nov 2026): the Academy of Finland's Medical Research Council was taken as
    the UK Medical Research Council. The words after the parent's name are a funder's name in another country, so the
    parent stands; and the bare council name is only linked on a paper with authors in that council's country."""
    assert link('Academy of Finland Medical Research Council', ['FI']) == (AKA, 'starts with')
    assert link('Academy of Finland, Medical Research Council', ['FI', 'SE']) == (AKA, 'starts with')
    assert link('Academy of Finland Medical Research Council', ['GB'])[0] is None          # no author in Finland: nothing, not the UK MRC
    assert link('Medical Research Council', ['FI']) == (None, 'global_name_ambiguity')
    assert link('Medical Research Council', ['GB']) == (MRC, 'exact')


def test_a_body_named_before_its_parent_goes_to_the_parent():
    """The council-first order of Jason's case (name-matcher-2, 19 Nov 2026): the string ends with the parent's name after
    "of", and the words before it are a funder's name in another country."""
    assert link('Medical Research Council of the Academy of Finland', ['FI']) == (AKA, 'ends with its parent')
    assert link('Medical Research Council at the Academy of Finland', ['FI', 'SE']) == (AKA, 'ends with its parent')
    assert link('Medical Research Council of the Academy of Finland', ['GB'])[0] is None    # no author in Finland: nothing, not the UK MRC
    assert link('Key Programme of the Academy of Finland', ['FI'])[0] is None               # not a namesake: left open
    assert link('German Cancer Research Center of the Deutsche Forschungsgemeinschaft', ['DE'])[0] is None   # same country


def test_a_pdf_pair_of_names_reads_as_the_parent():
    """The PDF step stages two names that sit side by side as one name (LinkPdfAwardsIncremental drops the body's own match)."""
    # "Academy of Finland's Medical Research Council" is staged as the two names with a space between (TagPdfAwardsIncremental 3b)
    assert link('Academy of Finland Medical Research Council', ['FI'], source='pdf') == (AKA, 'starts with')
    assert link('Medical Research Council of the Academy of Finland', ['FI'], source='pdf') == (AKA, 'ends with its parent')
    assert link('Medical Research Council', ['FI'], source='pdf') == (None, 'global_name_ambiguity')   # alone, on a Finnish paper: nothing
    assert link('Medical Research Council', ['GB'], source='pdf') == (MRC, 'exact')                  # a UK author: the UK council


def test_shared_acronym_at_the_start_resolves_by_country():
    """With Kyle's call 2 switched on (fr_settings.acronym_and_country true; his default is off, see the next test)."""
    global SQL
    keep = SQL
    try:
        SQL = keep.replace('SELECT false acronym_and_country', 'SELECT true acronym_and_country')
        assert link('FWF Cluster of Excellence COE 17', ['AT']) == (FWF, 'acronym and country')
        assert link('FWF Cluster of Excellence COE 17', ['AU']) == (FIONA, 'acronym and country')
        assert link('FWF Cluster of Excellence COE 17', ['AT', 'AU'])[0] is None      # both owners are in the paper
        assert link('Fwf cluster of excellence', ['AT'])[0] is None                   # not written as an acronym
    finally:
        SQL = keep


def test_acronym_and_country_switch():
    """Kyle's call 2 (BOT-KYLE-PLAN-1123, default: drop): fr_settings.acronym_and_country is false, so the shared-acronym start
    rule is off and nothing else changes; true turns it back on."""
    global SQL
    assert 'SELECT false acronym_and_country' in SQL
    assert link('FWF Cluster of Excellence COE 17', ['AT'])[0] is None
    assert link('Deutsche Forschungsgemeinschaft') == (DFG, 'exact')
    keep = SQL
    try:
        SQL = keep.replace('SELECT false acronym_and_country', 'SELECT true acronym_and_country')
        assert link('FWF Cluster of Excellence COE 17', ['AT']) == (FWF, 'acronym and country')
    finally:
        SQL = keep


def test_bare_shared_acronym_is_confirmed_by_country():
    assert link('FWF', ['AT']) == (FWF, 'exact')
    assert link('FWF', ['AU']) == (None, 'duplicate_name_identity')               # the lookup's answer is Austria's: no switch
    assert link('FWF') == (None, 'duplicate_name_identity')


# ---------------------------------------------------------------- deposit RORs
def test_crossref_deposit_ror_is_ignored():
    assert link('Completely Unknown Body', source='crossref', ror='rdfg00000')[0] is None
    assert link('Austrian Science Fund', source='crossref', ror='rdfg00000') == (FWF, 'exact')


def test_datacite_ror_is_trusted():
    assert link('Completely Unknown Body', source='datacite', ror='rdfg00000') == (DFG, 'ROR')
    assert link('Deutsche Forschungsgemeinschaft', source='datacite', ror='rdfg00000') == (DFG, 'ROR')
    assert link('National Institutes of Health', source='datacite', ror='rnih00000') == (NIH, 'ROR')   # settles a held name
    assert link('Completely Unknown Body', source='datacite', ror='rshared00')[0] is None             # two funders share that ROR


def test_datacite_ror_and_clean_name_that_disagree_are_held():
    """The 927 live pairs (kyle-q2-datacite-ror, 19 Nov): of 60 read, the name was right in 26 and the ROR in 7."""
    funder, path, hold, confirmed = one('Austrian Science Fund', source='datacite', ror='rdfg00000')
    assert hold == 'ror_and_name_disagree'
    assert link('National Science Foundation', source='datacite', ror='rnsflk000') == (NSF_LK, 'ROR')  # the name is held, so the ROR decides


# ---------------------------------------------------------------- numbers
def test_a_name_match_keeps_its_numbers():
    """#1303's rule (a name match is a link with no numbers) is gone."""
    db = Db()
    m = db.mention('Deutsche Forschungsgemeinschaft', numbers=['SFB 1234', 'TRR 99'])
    db.run()
    assert db.numbers[m] == {'SFB 1234': (True, 'one funder'), 'TRR 99': (True, 'one funder')}


def test_cross_listed_number_is_held_unless_registry_or_format():
    """One deposit, every number under every funder (MDPI, Hindawi): single-funder numbers were right 97.1%, cross-listed
    37.8% (step1-names, 18 Nov)."""
    db = Db()
    db.registry(DFG, 'SFB 1234')
    rec = '10.3390/x'
    f = db.mention('Austrian Science Fund', numbers=['P 36502', 'SFB 1234', '2023YFA0001'], record=rec)
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['P 36502', 'SFB 1234', '2023YFA0001'], record=rec)
    u = db.mention('Completely Unknown Body', numbers=['P 36502', 'SFB 1234', '2023YFA0001'], record=rec)
    got = db.run()
    assert got[f][0] == FWF and got[d][0] == DFG and got[u][0] is None            # the links stand
    assert db.numbers[f] == {'P 36502': (True, 'fits the format'), 'SFB 1234': (False, 'held: another funder on the record owns it'),
                             '2023YFA0001': (False, 'held: cross-listed')}
    assert db.numbers[d] == {'P 36502': (False, 'held: another funder on the record owns it'), 'SFB 1234': (True, 'in the registry'),
                             '2023YFA0001': (False, 'held: cross-listed')}
    assert u not in db.numbers                                                    # no funder, no numbers


def test_same_number_under_one_family_is_not_cross_listed():
    db = Db()
    rec = '10.1/nih'
    a = db.mention('National Cancer Institute', ['US'], ['CA123456'], record=rec)
    b = db.mention('US NIH', ['US'], ['CA123456'], record=rec)
    db.run()
    assert db.numbers[a] == {'CA123456': (True, 'one funder')} and db.numbers[b] == {'CA123456': (True, 'one funder')}


def test_a_held_mention_keeps_no_numbers_but_still_counts_as_a_lister():
    db = Db()
    rec = '10.1/held'
    h = db.mention('National Science Foundation', numbers=['ABC-1'], record=rec)   # held: no country on the paper
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['ABC-1'], record=rec)
    got = db.run()
    assert got[h][2] == 'duplicate_name_identity' and h not in db.numbers
    assert db.numbers[d] == {'ABC-1': (False, 'held: cross-listed')}


def test_another_funders_number_typed_under_this_name_is_held():
    """Blind check, 19 Nov 2026: 6 of 59 numbers listed under one funder were another funder's on the same paper
    (an NSFC number typed under the National Key R&D Program). Here 1234567 is exactly the US NSF's format."""
    db = Db()
    rec = '10.1/wrongname'
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['1234567', 'SFB 77'], record=rec)
    n = db.mention('National Science Foundation', ['US'], ['2222222'], record=rec)
    db.run()
    assert db.numbers[d] == {'1234567': (False, 'held: another funder on the record owns it'), 'SFB 77': (True, 'one funder')}
    assert db.numbers[n] == {'2222222': (True, 'fits the format')}


def test_a_format_must_be_the_whole_number():
    """The US NSF's seven digits inside a longer string are not its number (blind check: 173321KYSB20200002 "fitted" NSFC)."""
    db = Db()
    rec = '10.1/inside'
    n = db.mention('National Science Foundation', ['US'], ['KYSB-1234567-X'], record=rec)
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['KYSB-1234567-X'], record=rec)
    db.run()
    assert db.numbers[n] == {'KYSB-1234567-X': (False, 'held: cross-listed')} and db.numbers[d] == {'KYSB-1234567-X': (False, 'held: cross-listed')}


def test_cross_listed_number_goes_to_the_funder_whose_numbers_look_like_it():
    """Phase 1's blind check: 17 to 18 of 40 numbers held as cross-listed were right (MDPI and Hindawi list every number
    under every funder). A number shaped like one funder's own numbers, and not like the others', is kept for that funder."""
    db = Db()
    db.shapes(DFG, 2000, {('L', 'GRK 9999/9'): 40, ('G', 'AAA 9999/9'): 40})
    db.shapes(FWF, 5000, {('L', 'P 99999'): 3000, ('G', 'A 99999'): 3000})
    rec = '10.3390/shape'
    f = db.mention('Austrian Science Fund', numbers=['GRK 2340/2'], record=rec)
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['GRK 2340/2'], record=rec)
    db.run()
    assert db.numbers[d] == {'GRK 2340/2': (True, 'cross-listed, shaped like its numbers')}
    assert db.numbers[f] == {'GRK 2340/2': (False, 'held: cross-listed')}


def test_a_shape_two_funders_share_keeps_the_hold():
    db = Db()
    db.shapes(DFG, 2000, {('L', '9999999999'): 300, ('G', '9999999999'): 300})
    db.shapes(FWF, 5000, {('L', '9999999999'): 200, ('G', '9999999999'): 200})
    rec = '10.3390/tie'
    f = db.mention('Austrian Science Fund', numbers=['2015021094'], record=rec)
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['2015021094'], record=rec)
    db.run()
    assert db.numbers[d] == {'2015021094': (False, 'held: cross-listed')} and db.numbers[f] == {'2015021094': (False, 'held: cross-listed')}


def test_an_untestable_lister_blocks_a_digits_only_shape_but_not_a_lettered_one():
    db = Db()
    db.shapes(DFG, 2000, {('L', '9999999999'): 300, ('G', '9999999999'): 300, ('L', 'GRK 9999/9'): 40, ('G', 'AAA 9999/9'): 40})
    rec = '10.3390/unknown'
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['2015021094', 'GRK 2340/2'], record=rec)
    db.mention('Completely Unknown Body', numbers=['2015021094', 'GRK 2340/2'], record=rec)
    db.run()
    assert db.numbers[d] == {'2015021094': (False, 'held: cross-listed'), 'GRK 2340/2': (True, 'cross-listed, shaped like its numbers')}


def test_a_rare_shape_of_a_funder_does_not_win_the_number():
    """Second blind draw (19 Nov 2026): a funder's rare shapes are mostly other funders' numbers typed under its name."""
    db = Db()
    db.shapes(DFG, 2000, {('L', 'SFB 999'): 900, ('L', 'GRK 9999'): 500, ('L', 'TRR 999'): 300, ('L', 'GRK 9999/9'): 40})
    rec = '10.3390/rare'
    db.mention('Austrian Science Fund', numbers=['GRK 2340/2'], record=rec)
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['GRK 2340/2'], record=rec)
    db.run()
    assert db.numbers[d] == {'GRK 2340/2': (False, 'held: cross-listed')}           # its 4th shape


def test_the_number_goes_to_the_funder_not_its_family():
    """Second blind draw: kept for the owner's whole family, NSFC kept Jiangsu's numbers. NIH and NCI share a family here."""
    db = Db()
    db.shapes(NCI, 3000, {('L', 'CA999999'): 2000, ('G', 'AA999999'): 2000})
    db.shapes(NIH, 90000, {('L', 'R99'): 50000})
    rec = '10.3390/family'
    n = db.mention('National Cancer Institute', ['US'], ['CA123456'], record=rec)
    h = db.mention('US NIH', ['US'], ['CA123456'], record=rec)
    db.mention('Deutsche Forschungsgemeinschaft', numbers=['CA123456'], record=rec)
    db.run()
    assert db.numbers[n] == {'CA123456': (True, 'cross-listed, shaped like its numbers')}
    assert db.numbers[h] == {'CA123456': (False, 'held: cross-listed')}


def test_another_funders_number_stays_held_whatever_its_shape():
    """The "another funder on the record owns it" hold (37 of 40 truly wrong) comes first."""
    db = Db()
    db.shapes(DFG, 2000, {('L', '9999999'): 500, ('G', '9999999'): 500})
    rec = '10.1/owned'
    d = db.mention('Deutsche Forschungsgemeinschaft', numbers=['1234567'], record=rec)
    db.mention('National Science Foundation', ['US'], ['1234567'], record=rec)
    db.run()
    assert db.numbers[d] == {'1234567': (False, 'held: another funder on the record owns it')}


def test_one_row_per_mention_on_a_busy_record():
    db = Db()
    rec = '10.1/busy'
    for name in ('Austrian Science Fund', 'FWF', 'Austrian Science Fund (FWF)', 'National Institutes of Health', 'NIH', 'Unknown'):
        db.mention(name, ['AT', 'US'], ['P 1', 'R01'], record=rec)
    assert len(db.run()) == 6
