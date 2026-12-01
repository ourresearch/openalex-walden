"""v0.1 second pass of the shared funder name matcher (notebooks/funders/resolver/funder_resolver_loose.sql, oxjob #2373).

Runs funder_resolver.sql and then the second pass, both unchanged, in DuckDB over test_funder_resolver's small catalogue plus
a few funders the new rules need. A few more one-line macros stand in for Spark names. Skips without duckdb.
Run: python3 -m pytest notebooks/funders/tests/test_funder_resolver_loose.py -q
"""
import re
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'resolver'))
sys.path.insert(0, str(HERE))
from funder_name_key import funder_loose_key, funder_name_key, funder_skeleton_key  # noqa: E402

duckdb = pytest.importorskip('duckdb')
import test_funder_resolver as base  # noqa: E402

LOOSE = (HERE.parent / 'resolver' / 'funder_resolver_loose.sql').read_text()
LINEAGE = (HERE.parent / 'resolver' / 'funder_resolver_lineage.sql').read_text()
NAMES_ROR = (HERE.parent / 'resolver' / 'funder_resolver_names_ror.sql').read_text()
NSERC, CFI, NIDDK, NRF_KR, CNPQ, SHL, NHMRC, MSHE_PL, MSHE_RU, NSFC, IOWA, BAYLOR_EM, ANR, HEU, MSU, NSFC_DYS, FRF = range(101, 118)
MCTES, FCT, NSFC_YSF, NSFC_AUTO, NSFC_IRG, UT_ME, EERE, ANPCYT, FONCYT = range(118, 127)
JX, JS_OTHER = 127, 128
WELLCOME, SANGER = 129, 130
IMAR, FAPESP_T = 131, 132
CMAT, MINHO = 133, 134
HHS, VA, VA_ORD, NIH_CIT, CLC_CO, CSR_NIH, CSR_PRINCETON = range(135, 142)   # MEDLINE agency codes (pubmed-leg, 30 Nov)
UNIT_X = 160   # funder-catalogue (30 Nov): a unit whose ROR parent is none of our funders
EXTRA = [(NSERC, 'Natural Sciences and Engineering Research Council of Canada', ['NSERC'], 'CA', 'rnserc000', 'G101'),
         (CFI, 'Canada Foundation for Innovation', ['CFI'], 'CA', 'rcfi00000', 'G102'),
         (NIDDK, 'National Institute of Diabetes and Digestive and Kidney Diseases', ['NIDDK'], 'US', 'rniddk000', 'G5'),
         (NRF_KR, 'National Research Foundation of Korea', ['NRF'], 'KR', 'rnrfkr000', 'G104'),
         (CNPQ, 'Conselho Nacional de Desenvolvimento Científico e Tecnológico', ['CNPq'], 'BR', 'rcnpq0000', 'G105'),
         (SHL, 'Swedish Heart-Lung Foundation', ['Hjärt-Lungfonden'], 'SE', 'rshl00000', 'G106'),
         (NHMRC, 'National Health and Medical Research Council', ['NHMRC'], 'AU', 'rnhmrc000', 'G107'),
         (MSHE_PL, 'Ministry of Science and Higher Education', [], 'PL', 'rmshepl00', 'G108'),
         (MSHE_RU, 'Ministry of Science and Higher Education of the Russian Federation', [], 'RU', 'rmsheru00', 'G109'),
         (NSFC, 'National Natural Science Foundation of China', ['Natural Science Foundation of China'], 'CN', 'rnsfc0000', 'G110'),
         (IOWA, 'Iowa Department of Health and Human Services', ['Department of Health and Human Services'], 'US', 'riowa0000', 'G111'),
         (BAYLOR_EM, 'Department of Emergency Medicine, Baylor College of Medicine', ['Department of Emergency Medicine'], 'US', 'rbaylor00', 'G112'),
         (ANR, 'Agence Nationale de la Recherche', ['French National Research Agency'], 'FR', 'ranr00000', 'G113'),
         (HEU, 'Harbin Engineering University', [], 'CN', 'rheu00000', 'G114'),
         (MSU, 'Lomonosov Moscow State University', ['Moscow State University'], 'RU', 'rmsu00000', 'G115'),
         (NSFC_DYS, 'National Science Fund for Distinguished Young Scholars', [], 'CN', 'rnsfc0000', 'G110'),
         (FRF, 'Fundamental Research Funds for the Central Universities', [], 'CN', None, 'G117'),
         # v0.5 (name-matcher-1123): lineage from ROR parent links, a shared ROR, and the programme list
         (MCTES, 'Ministério da Ciência, Tecnologia e Ensino Superior', [], 'PT', 'rmctes000', 'G118'),
         (FCT, 'Fundação para a Ciência e a Tecnologia', ['FCT'], 'PT', 'rfct00000', 'G118'),
         (NSFC_YSF, 'Young Scientists Fund', [], 'CN', None, 'G110'),
         (NSFC_AUTO, 'China Automobile Industry Innovation and Development Joint Fund', [], 'CN', None, 'G110'),
         (NSFC_IRG, 'Innovative Research Group Project of the National Natural Science Foundation of China', [], 'CN', None, 'G110'),
         (UT_ME, 'Department of Mechanical Engineering, University of Texas at Austin', ['University of Texas'], 'US', 'rutaustin', 'G123'),
         (EERE, 'Office of Energy Efficiency and Renewable Energy', ['Energy Efficiency and Renewable Energy'], 'US', 'reere0000', 'G124'),
         (ANPCYT, 'Agencia Nacional de Promoción Científica y Tecnológica', ['ANPCyT'], 'AR', 'ranpcyt00', 'G125'),
         (FONCYT, 'Fondo para la Investigación Científica y Tecnológica', ['FONCyT'], 'AR', 'ranpcyt00', 'G125'),
         # a ROR child in another "family" (the old family table splits them)
         (WELLCOME, 'Wellcome Trust', [], 'GB', 'rwellcome', 'G129'),
         (SANGER, 'Wellcome Sanger Institute', [], 'GB', 'rsanger00', 'G130'),
         # round 5: word order and encoding damage
         (IMAR, 'Natural Science Foundation of Inner Mongolia Autonomous Region', [], 'CN', 'rimar0000', 'G131'),
         (FAPESP_T, 'Fundação de Amparo à Pesquisa do Estado de São Paulo', ['FAPESP'], 'BR', 'rfapesp00', 'G132'),
         # funder-catalogue (30 Nov): a unit holding its own ROR, which gives it no parent
         (CMAT, 'Centro de Matemática, Universidade do Minho', [], 'PT', 'rcmat0000', 'G133'),
         (MINHO, 'Universidade do Minho', [], 'PT', 'rminho000', 'G134'),
         # MEDLINE agency codes: the department, its agency's units, and US namesakes of their codes outside that lineage
         (HHS, 'U.S. Department of Health and Human Services', ['HHS'], 'US', 'rhhs00000', 'G135'),
         (VA, 'U.S. Department of Veterans Affairs', ['VA'], 'US', 'rva000000', 'G136'),
         (VA_ORD, 'Office of Research and Development', ['ORD'], 'US', 'rvaord000', 'G137'),
         (NIH_CIT, 'Center for Information Technology', ['CIT'], 'US', 'rnihcit00', 'G5'),
         (CLC_CO, 'Cancer League of Colorado', ['CLC'], 'US', 'rclcco000', 'G139'),
         (CSR_NIH, 'Center for Scientific Review', ['CSR'], 'US', 'rnihcsr00', 'G5'),
         (CSR_PRINCETON, 'Center for the Study of Religion', ['CSR'], 'US', 'rcsrpu000', 'G141'),
         (UNIT_X, 'Laboratório de Matemática, Universidade do Minho', [], 'PT', 'runitx000', 'G160')]
# ROR's own names for the records above whose name is their ROR's (so a programme on the same ROR is under them)
LOOSE_ROR_NAMES = [('National Natural Science Foundation of China', 'rnsfc0000', 'CN'), ('Fundação para a Ciência e a Tecnologia', 'rfct00000', 'PT'),
                   ('Ministério da Ciência, Tecnologia e Ensino Superior', 'rmctes000', 'PT'),
                   ('Agencia Nacional de Promoción Científica y Tecnológica', 'ranpcyt00', 'AR'), ('University of Texas at Austin', 'rutaustin', 'US'),
                   ('Universidade do Minho', 'rminho000', 'PT')]
ROR_PARENT = [('rfct00000', 'rmctes000'), ('rnci00000', 'rnih00000'), ('rsanger00', 'rwellcome'),
              ('rniddk000', 'rnih00000'), ('rnih00000', 'rhhs00000'), ('rnihcit00', 'rnih00000'), ('rnihcsr00', 'rnih00000'),
              ('rvaord000', 'rva000000'), ('runitx000', 'rnotours0')]
PROGRAMME_PARENTS = [(NSFC_YSF, 'rnsfc0000'), (NSFC_AUTO, 'rnsfc0000'), (NSFC_IRG, 'rnsfc0000'), (CMAT, 'rminho000'), (FCT, 'rnsfc0000'), (UNIT_X, 'rminho000')]


class Db(base.Db):
    def __init__(self):
        super().__init__()
        con = self.con
        con.execute("SET lambda_syntax='ENABLE_SINGLE_ARROW'")                 # Spark's x -> ... lambdas
        con.execute("CREATE MACRO explode(x) AS unnest(x)")
        con.execute("CREATE MACRO size(x) AS len(x)")
        con.execute("CREATE MACRO split(s, d) AS string_split(s, d)")
        con.execute("CREATE MACRO array_intersect(a, b) AS list_intersect(a, b)")
        con.execute("CREATE MACRO array_distinct(a) AS list_distinct(a)")
        con.execute("CREATE MACRO array_except(a, b) AS list_filter(a, x -> NOT list_contains(b, x))")
        con.create_function('funder_loose_key', funder_loose_key, ['VARCHAR'], 'VARCHAR')
        con.create_function('funder_skeleton_key', funder_skeleton_key, ['VARCHAR'], 'VARCHAR')
        con.execute("CREATE MACRO array_join(a, s) AS array_to_string(a, s)")
        for fid, name, others, cc, ror, fam in EXTRA:
            con.execute('INSERT INTO funder_resolver_catalogue VALUES (?, ?, ?, ?, ?)', [fid, funder_name_key(name), cc, ror, fam])
            for i, written in enumerate([name] + others):
                con.execute('INSERT INTO funder_resolver_names VALUES (?, ?, ?, ?)', [funder_name_key(written), written.strip().lower(), fid, i == 0])
        con.executemany('INSERT INTO funder_resolver_ror_names VALUES (?, ?, ?, ?)', [(funder_name_key(n), n.strip().lower(), r, c) for n, r, c in LOOSE_ROR_NAMES])
        con.execute('CREATE TABLE ror_parent (child_rk VARCHAR, parent_rk VARCHAR)')
        con.executemany('INSERT INTO ror_parent VALUES (?, ?)', ROR_PARENT)
        con.execute('CREATE TABLE funder_programme_parents (funder_id BIGINT, parent_ror VARCHAR)')
        con.executemany('INSERT INTO funder_programme_parents VALUES (?, ?)', PROGRAMME_PARENTS)
        con.execute(LINEAGE.replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TEMP TABLE'))
        con.execute('CREATE TABLE funder_resolver_loose_names AS SELECT DISTINCT funder_loose_key(raw_key) loose_key, funder_id FROM funder_resolver_names')
        con.execute('CREATE TABLE funder_resolver_ror_loose AS SELECT DISTINCT funder_loose_key(raw_key) loose_key, ror_key FROM funder_resolver_ror_names')
        # v0.4 reviewed name table: one name for everywhere, one name per country
        con.execute('CREATE TABLE funder_resolver_name_table (raw_key VARCHAR, country VARCHAR, funder_id BIGINT)')
        con.executemany('INSERT INTO funder_resolver_name_table VALUES (?, ?, ?)',
                        [('nichd nih hhs', '*', NIDDK), ('ministry of education', 'KR', base.MOE_KR), ('ministry of education', 'TW', base.MOE_TW)])

    def run(self, parent_ok=True):
        out = super().run()
        loose = LOOSE if parent_ok else LOOSE.replace('SELECT true inside_parent_ok', 'SELECT false inside_parent_ok')
        for stmt in [s for s in loose.split(';\n') if 'CREATE OR REPLACE TEMP VIEW' in s]:
            self.con.execute(stmt.replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TEMP TABLE'))
        rows = self.con.execute('SELECT mention_id, funder_id, resolution_path, hold_reason FROM funder_mention_resolution_loose').fetchall()
        assert len(rows) == len({r[0] for r in rows}) == self.n
        self.v0 = out
        return {r[0]: r[1:] for r in rows}


def link(name, countries=(), parent_ok=True, **kw):
    db = Db()
    m = db.mention(name, countries, **kw)
    funder, path, hold = db.run(parent_ok)[m]
    return (None, hold) if hold or funder is None else (funder, path)


def test_plain_sql_and_no_crossref_id():
    low = LOOSE.lower()
    assert 'LATERAL VIEW' not in LOOSE and 'RLIKE' not in LOOSE and '\\' not in LOOSE
    for banned in ('10.13039', 'fundref', 'funder_doi', 'crossref_id', 'funders.doi'):
        assert banned not in low, banned


def test_loose_key():
    assert funder_loose_key('Natural Science and Engineering Research Council of Canada') == funder_loose_key('Natural Sciences and Engineering Research Council of Canada')
    assert funder_loose_key('Canadian Foundation for Innovation') == funder_loose_key('Canada Foundation for Innovation')
    assert funder_loose_key('The Swedish Heart and Lung Foundation') == funder_loose_key('Swedish Heart-Lung Foundation')
    assert funder_loose_key('Austrian Science Fund') != funder_loose_key('Austrian Science Funds Agency')


def test_resolved_and_held_names_are_left_alone():
    """The second pass only answers names the resolver left with no answer: a held name stays held."""
    assert link('Deutsche Forschungsgemeinschaft') == (base.DFG, 'exact')
    assert link('Ministry of Education', ['FR'])[0] is None           # two records, no country rule for France: stays open


def test_agency_codes():
    assert link('NIDDK NIH HHS') == (NIDDK, 'agency code')
    assert link('NIDDK HHS') == (NIDDK, 'agency code')
    assert link('NCI NIH HHS') == (base.NCI, 'agency code')
    assert link('NIH HHS') == (base.NIH, 'agency code')


def test_agency_code_unit_must_sit_under_the_agency_or_department():
    """PubMed's leg on dev (30 Nov): the rule took any US owner of the code. "CLC NIH HHS" (NIH's Clinical Center) went to the
    Cancer League of Colorado; NB, ASPE and GAS to New Balance, plumbing engineers and the Georgia Academy of Science."""
    assert link('CLC NIH HHS') == (base.NIH, 'agency code')            # a US namesake outside NIH: the agency named
    assert link('NHMRC NIH HHS') == (base.NIH, 'agency code')          # an Australian namesake: likewise
    assert link('CIT NIH HHS') == (NIH_CIT, 'agency code')             # NIH's own centre, under NIH by ROR
    assert link('CSR NIH HHS') == (CSR_NIH, 'agency code')             # two US owners of CSR: the one under NIH
    assert link('CLC HHS')[0] is None                                  # no agency named and no unit under HHS: open


def test_agency_code_office_with_no_record_is_its_agency():
    """An office code with no record of its own is its agency's, as PubMed's own leg read it (DRS NIH HHS, 596 PubMed works)."""
    assert link('DRS NIH HHS') == (base.NIH, 'agency code')
    assert link('PHPPO CDC HHS')[0] is None                            # no CDC record in this catalogue: open


def test_agency_code_reads_veterans_affairs():
    assert link('ORD VA') == (VA_ORD, 'agency code')                   # VA's Office of Research and Development, under VA
    assert link('CSP VA') == (VA, 'agency code')                       # no record of its own: the department
    assert link('CLC VA') == (VA, 'agency code')                       # a namesake outside VA is never taken


def test_loose_names():
    assert link('Natural Science and Engineering Research Council of Canada') == (NSERC, 'loose name')
    assert link('Canadian Foundation for Innovation') == (CFI, 'loose name')
    assert link('The Swedish Heart and Lung Foundation') == (SHL, 'loose name')


def test_bracketed_acronym_needs_the_authors_country_and_shared_words():
    name = 'Conselho Nacional de Pesquisa e Desenvolvimento Tecnológico (CNPq)'
    assert link(name, ['BR']) == (CNPQ, 'bracketed acronym')
    assert link(name, ['FR'])[0] is None
    assert link('Brazilian Space Programme Office (CNPq)', ['BR'])[0] is None   # the words before it don't name CNPq


def test_typo_on_a_long_name_in_the_authors_country():
    assert link('Natural Sciences and Engineering Reseach Council of Canada', ['CA']) == (NSERC, 'typo')
    assert link('Natural Sciences and Engineering Reseach Council of Canada', ['US'])[0] is None


def test_funder_named_inside_a_longer_string():
    s = 'Climate Change Response Technology Development Program through the National Research Foundation of Korea (NRF) funded by the Ministry'
    assert link(s, ['KR']) == (NRF_KR, 'named inside')
    assert link(s, ['JP'])[0] is None                                              # not in the authors' country
    assert link('This project is financed by the Ministry of Science and Higher Education, Poland', ['PL']) == (MSHE_PL, 'named inside')
    # the longest name found wins over a shorter one inside it, and two funders of different families named together stay open
    assert link('Grant of the Ministry of Science and Higher Education of the Russian Federation No 075', ['RU']) == (MSHE_RU, 'named inside')
    assert link('Joint programme of the National Research Foundation of Korea and the Canada Foundation for Innovation', ['KR', 'CA'])[0] is None


def test_named_inside_skips_piped_names_and_sub_national_bodies():
    """The two wrong answers on the holdout (21 Nov): a piped HHS name read as Iowa's department, and a provincial
    foundation read as NSFC."""
    # v0's hierarchy rule reads it by its last part (NCI is unique in this small catalogue); never Iowa's department
    assert link('U.S. Department of Health & Human Services | NIH | National Cancer Institute', ['US']) == (base.NCI, 'hierarchy')
    assert link('HHS | Department of Health and Human Services programme | X', ['US'])[0] != IOWA
    assert link('Liaoning Provincial Natural Science Foundation of China', ['CN'])[0] is None
    assert link('Shenyang City Natural Science Foundation of China project', ['CN'])[0] is None
    # the national body itself, named inside a longer string with no sub-national word before it, still resolves
    assert link('General Program of the Natural Science Foundation of China (No 1234)', ['CN']) == (NSFC, 'named inside')


def test_named_inside_v02_guards():
    """From the first blind 200 on this rule (21 Nov): each of these read a different body."""
    assert link('Stanford Department of Emergency Medicine research grant', ['US'])[0] is None          # generic unit name
    assert link('Jiangxi Natural Science Foundation of China project', ['CN'])[0] is None              # a province before NSFC
    assert link('the 111 project to the Harbin Engineering University', ['CN'])[0] is None             # a recipient after "to"
    assert link('ANRT Agence Nationale de la Recherche et de la Technologie and ADEME', ['FR'])[0] is None
    # still found: the funder named plainly inside a longer string
    assert link('Programme blanc of the Agence Nationale de la Recherche (grant 12)', ['FR']) == (ANR, 'named inside')


def test_named_inside_v03_of_continuation_and_child_preference():
    assert link('Grant of Moscow State University of Civil Engineering (No 12)', ['RU'])[0] is None     # runs on with "of"
    assert link('Supported by Fundamental Research Funds for the Central Universities of China', ['CN']) == (FRF, 'named inside')
    # a child record of the found body's family, whose own words are in the string, wins over the parent
    assert link('Distinguished Youth Funds of National Natural Science Foundation of China (No 1)', ['CN']) == (NSFC_DYS, 'named inside')


def test_reviewed_name_table():
    assert link('NICHD NIH HHS') == (NIDDK, 'name table')                     # the table maps it (a stand-in id here)
    assert link('Ministry  of Education', ['KR']) == (base.MOE_KR, 'name table')   # a country row, spaces collapsed
    assert link('Ministry of Education', ['KR', 'TW'])[0] is None                  # two table countries on one paper: open
    db = Db(); m = db.mention('Ministry of Education Grant Office', ['KR'])  # not the table's name: no answer from the table
    assert db.run()[m][1] != 'name table'


def test_lineage_from_ror_shared_ror_and_programme_list():
    db = Db(); db.run()
    rows = set(db.con.execute('SELECT funder_id, ancestor_id, via FROM funder_resolver_lineage').fetchall())
    assert (FCT, MCTES, 'ror parent') in rows                       # ROR parent link
    assert (base.NCI, base.NIH, 'ror parent') in rows
    assert (NSFC_DYS, NSFC, 'same ror') in rows                     # on NSFC's ROR, and NSFC's name is that ROR's
    assert (FONCYT, ANPCYT, 'same ror') in rows
    assert (NSFC_YSF, NSFC, 'programme') in rows                    # no ROR of its own: the programme list
    assert not any(f == NSFC and a == NSFC_DYS for f, a, _ in rows)  # never the other way round
    assert (CMAT, MINHO, 'programme') in rows                       # its own ROR gives no parent: the listed row counts
    assert not any(f == FCT and a == NSFC for f, a, _ in rows)       # ROR gives FCT a parent: a listed row never overrides it
    assert (UNIT_X, MINHO, 'programme') in rows                     # its ROR parent is none of our funders: the listed row counts


def test_named_inside_v05_most_specific_body():
    """Second blind 200 (21 Nov): the parent was picked where the string names its child too."""
    assert link('Ministério da Ciência, Tecnologia e Ensino Superior - Fundação para a Ciência e a Tecnologia', ['PT']) == (FCT, 'named inside')


def test_named_inside_v05_child_needs_its_own_words():
    """A child replaces the body only when the string carries its own words: v0.3 took a sibling on generic words."""
    assert link('Distinguished Youth Funds of National Natural Science Foundation of China (No 1)', ['CN']) == (NSFC_DYS, 'named inside')
    # "Young Scientists" alone isn't the Young Scientists Fund, nor the Distinguished Young Scholars fund: the body named
    assert link('National Natural Science Foundation of China for Distinguished Young Scientists', ['CN']) == (NSFC, 'named inside')
    # the automobile joint fund shares "innovation and development joint fund" but not its own words
    assert link('Regional Innovation and Development Joint Funds of National Natural Science Foundation of China', ['CN']) == (NSFC, 'named inside')
    assert link('China Automobile Industry Innovation and Development Joint Fund of the National Natural Science Foundation of China', ['CN'])[0] == NSFC_AUTO
    # the child's own acronym, written after its parent
    assert link('Grant from the Agencia Nacional de Promoción Científica y Tecnológica, FONCyT', ['AR']) == (FONCYT, 'named inside')


def test_named_inside_v05_host_alias():
    """A unit record's alias that is its host's name ("University of Texas") is not searched for; a unit's own short name is."""
    assert link('Population Research Center at the University of Texas at Austin', ['US'])[0] is None
    assert link('USDOE Energy Efficiency and Renewable Energy programme', ['US']) == (EERE, 'named inside')


def test_named_inside_v05_parent_switch():
    """Kyle's open question: with inside_parent_ok false, the body isn't answered when a programme or unit word is left over
    and no child record was found; a child found, or nothing left over, is still answered."""
    s = 'the Innovative Group Grant of the National Natural Science Foundation of China'
    assert link(s, ['CN']) == (NSFC, 'named inside')
    assert link(s, ['CN'], parent_ok=False)[0] is None
    assert link('Supported by the National Natural Science Foundation of China (NSFC) grant 12', ['CN'], parent_ok=False) == (NSFC, 'named inside')
    assert link('Distinguished Youth Funds of National Natural Science Foundation of China (No 1)', ['CN'], parent_ok=False) == (NSFC_DYS, 'named inside')


def test_notebook_builds_the_second_pass_into_the_rules_table():
    """FunderResolver (what the readers' job runs) builds the first pass, the lineage, then the second pass into
    funder_resolver_rules; FunderMatcherNightly then writes funder_mention_resolution (utils/funder_matcher/final.py) and
    FunderResolverNumbers keeps numbers on it. The resolver once ran the first pass alone."""
    nb = (HERE.parent / 'FunderResolver.sql').read_text()
    order = [nb.index('CREATE OR REPLACE TABLE openalex.funders.' + t + ' AS') for t in
             ('funder_resolver_first_pass', 'funder_resolver_lineage', 'funder_resolver_step_fl_inside', 'funder_resolver_rules')]
    assert order == sorted(order)
    assert nb.count('CREATE OR REPLACE TABLE openalex.funders.funder_resolver_rules AS') == 1
    assert 'CREATE OR REPLACE TABLE openalex.funders.funder_mention_resolution AS' not in nb
    assert 'funder_mention_number_resolution' not in nb
    assert 'VALUES\n (decode' not in nb and "the second pass lost or added a mention" in nb   # no function inside an inline table
    # every call names its schema (the job's warehouse has no default schema): only the Python bodies say funder_loose_key bare
    sql_cells = [c for c in nb.split('-- COMMAND ----------') if 'LANGUAGE PYTHON' not in c]
    assert not re.search(r'(?<![.\w])funder_(loose|skeleton)_key\(', ''.join(sql_cells))
    # the numbers notebook checks that the final answers are this run's before its steps replace their table
    num = (HERE.parent / 'FunderResolverNumbers.sql').read_text()
    assert num.index('the final answers are not this run') < num.index('CREATE OR REPLACE TABLE openalex.funders.funder_mention_number_resolution AS')
    assert 'CREATE OR REPLACE TABLE openalex.funders.funder_mention_resolution AS' not in num


def test_lineage_sql_reads_no_crossref_id():
    low = LINEAGE.lower()
    for banned in ('10.13039', 'fundref', 'funder_doi', 'crossref_id', 'oxjob624'):
        assert banned not in low or (banned == 'oxjob624' and 'replaces openalex.transient.oxjob624_funder_anc' in low), banned


def test_typo_v05_never_changes_a_place():
    """Frozen-cut blind check (23 Nov): "Jiangsu" read as "Jiangxi" by the typo rule. A typo never turns one province into
    another; a misspelt word that is no place still is a typo."""
    db = Db()
    for fid, name in ((JX, 'Key Research and Development Program of Jiangxi Province'), (JS_OTHER, 'Jiangsu Normal University')):
        db.con.execute('INSERT INTO funder_resolver_catalogue VALUES (?, ?, ?, ?, ?)', [fid, funder_name_key(name), 'CN', None, 'G%d' % fid])
        db.con.execute('INSERT INTO funder_resolver_names VALUES (?, ?, ?, ?)', [funder_name_key(name), name.lower(), fid, True])
    db.con.execute('DELETE FROM funder_resolver_loose_names')
    db.con.execute('INSERT INTO funder_resolver_loose_names SELECT DISTINCT funder_loose_key(raw_key), funder_id FROM funder_resolver_names')
    real = db.mention('Key Research and Development Program of Jiangsu Province', ['CN'])
    typo = db.mention('Key Research and Development Program of Jiangxxi Province', ['CN'])
    out = db.run()
    assert out[real][0] is None or out[real][1] != 'typo'
    assert out[typo][:2] == (JX, 'typo')


def test_second_pass_answers_keep_their_numbers_in_the_notebook_order():
    """The notebook runs the first pass's number steps after the second pass, on the final answers (crossref-purge's ORDER.md:
    name matches must keep their grant numbers, or the Crossref step stops every forward number). Here, a funder named inside a
    longer string keeps its number; read in the file's own order (numbers before the second pass) it has none."""
    db = Db()
    s = 'Climate Change Response Technology Development Program through the National Research Foundation of Korea (NRF) funded by the Ministry'
    m = db.mention(s, ['KR'], numbers=['2020R1A2C1234567'])
    assert db.run()[m][:2] == (NRF_KR, 'named inside')
    assert not any(kept for kept, _ in db.numbers.get(m, {}).values())          # the file's order: no number for it
    first = base.SQL
    cut = first.rindex(';\n', 0, first.index('CREATE OR REPLACE TEMP VIEW fr_record_funders AS')) + 2
    for stmt in [x for x in first[cut:].split(';\n') if 'CREATE OR REPLACE TEMP VIEW' in x]:
        db.con.execute(stmt.replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TEMP TABLE')
                       .replace('FROM funder_mention_resolution r', 'FROM funder_mention_resolution_loose r'))
    rows = db.con.execute('SELECT award_id, funder_id, kept FROM funder_mention_number_resolution WHERE mention_id = ?', [m]).fetchall()
    assert rows == [('2020R1A2C1234567', NRF_KR, True)]


def test_named_inside_v05_unit_of_its_parent_and_two_families():
    """Independent review (23 Nov): "X of the Y" kept the parent, because the "of" guard dropped X before the most-specific
    step; and a parent and child in two old "families" were left open by the family check, which now runs after it."""
    assert link('Grant of the National Cancer Institute of the National Institutes of Health (R01)', ['US']) == (base.NCI, 'named inside')
    assert link('Grant of Moscow State University of Civil Engineering (No 12)', ['RU'])[0] is None      # still a longer body
    assert link('Core funding of the Wellcome Sanger Institute and the Wellcome Trust (grant 1)', ['GB']) == (SANGER, 'named inside')


def test_word_order_and_encoding_damage():
    """Round 4's classes (OPEN-CLASSES.md): the same words in another order, and text whose accented letters were lost."""
    assert link('Inner Mongolia Autonomous Region Natural Science Foundation', ['CN']) == (IMAR, 'word order')
    assert link('Funda??o de Amparo ? Pesquisa do Estado de S?o Paulo', ['BR']) == (FAPESP_T, 'encoding damage')
    assert link('FundaÃ§Ã£o de Amparo Ã  Pesquisa do Estado de SÃ£o Paulo', ['BR']) == (FAPESP_T, 'encoding damage')
    assert link('Research Council Natural Science', ['CN'])[0] is None          # generic words only: never by word order


def test_names_from_the_funders_own_ror_and_its_renames():
    """FunderResolver adds every name ROR gives the funder's own ROR record, and the names of a ROR record ROR lists as its
    predecessor or successor when no funder record carries it; never a ROR record that several of our records share."""
    con = duckdb.connect()
    con.execute('CREATE TABLE funder_resolver_catalogue (funder_id BIGINT, display_key VARCHAR, country_code VARCHAR, ror_key VARCHAR, family_id VARCHAR)')
    con.executemany('INSERT INTO funder_resolver_catalogue VALUES (?, ?, ?, ?, ?)', [
        (1, 'science and engineering research board', 'IN', 'rserb0000', 'G1'),
        (2, 'shared body', 'XX', 'rshared00', 'G2'), (3, 'shared body programme', 'XX', 'rshared00', 'G2'),
        (4, 'other twin', 'YY', 'rtwin0000', 'G4'), (5, 'other twin b', 'YY', 'rtwin0000', 'G4')])
    con.execute('CREATE TABLE funder_resolver_own_names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT, is_display BOOLEAN)')
    con.executemany('INSERT INTO funder_resolver_own_names VALUES (?, ?, ?, ?)', [('science and engineering research board', 'x', 1, True), ('serb', 'serb', 1, False),
                                                                                 ('ncrr', 'ncrr', 6, True)])
    con.execute('CREATE TABLE funder_resolver_ror_names (name_key VARCHAR, raw_key VARCHAR, ror_key VARCHAR, country_code VARCHAR)')
    con.executemany('INSERT INTO funder_resolver_ror_names VALUES (?, ?, ?, ?)', [
        ('science and engineering research board', 'x', 'rserb0000', 'IN'), ('serb', 'serb', 'rserb0000', 'IN'),
        ('anusandhan national research foundation', 'a', 'ranrf0000', 'IN'), ('anrf', 'anrf', 'ranrf0000', 'IN'),
        ('shared body', 's', 'rshared00', 'XX'), ('sb', 'sb', 'rshared00', 'XX'), ('twin acronym', 't', 'rtwin0000', 'YY'),
        ('ncrr', 'ncrr', 'rserb0000', 'IN')])
    con.execute('CREATE TABLE ror_renames (old_rk VARCHAR, new_rk VARCHAR)')
    con.execute("INSERT INTO ror_renames VALUES ('rserb0000', 'ranrf0000')")
    con.execute(NAMES_ROR.replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TABLE'))
    rows = set(con.execute('SELECT name_key, funder_id FROM funder_resolver_names').fetchall())
    assert ('anusandhan national research foundation', 1) in rows and ('anrf', 1) in rows   # the rename
    assert ('sb', 2) in rows and ('sb', 3) not in rows          # several records on one ROR: only the one named as the ROR is
    assert not any(f in (4, 5) for _, f in rows if _ == 'twin acronym')   # neither twin's display name is the ROR's: no one
    assert len([r for r in rows if r == ('serb', 1)]) == 1     # not repeated
    assert ('ncrr', 1) not in rows and ('ncrr', 6) in rows     # never a name another funder of ours already owns
