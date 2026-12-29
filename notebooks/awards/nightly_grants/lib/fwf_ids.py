"""FWF's grant numbers read by FWF's own guide (oxjob #1765; FWF Data Management's award-ID guide, forwarded by Kyle 9 Dec 2026).

The guide says how an FWF id is built (1-3 letters for the funding scheme, then 1-7 digits: P36672, DOC46, F8100) and how
researchers miswrite it. The scheme list, aliases, suffixes and named ids are data in ../fwf/ (README.md there); this file has
no per-scheme code. Three rules, all for FWF (funder 4320321181) only:

1. NOT FWF. A number on a scheme FWF says it doesn't fund (LAP; and BAS COM DL IPN K NFG OOE TST, which FWF only evaluated for
   another funder) is no FWF grant number. Its raw and paper observations under FWF are dropped, as grant_doi.py rule 2 drops a
   bare DOI prefix: the record goes GONE and the paper keeps FWF as funder. 8 Dec: 20 records, 72 paper links.
2. FWF'S SPELLINGS. A shell of FWF (a paper-only record) whose number reads as an FWF id that FWF's own record (rank 1) carries
   retires into it through the shell rule: shell_targets' last route, after generic, sharp and grant DOI. The reader:
   - takes off a DOI head (10.55776/), a lead-in ('FWF', 'Austrian Science Fund', 'Project No.') and end punctuation;
   - maps a scheme alias (SFB -> F, START -> Y or STA, DOC.fund -> DOC, ESPRIT -> ESP; a row with on=0 only when config
     fwf_ids.aliases_on names its word). A row with exact=1 (DK -> W, not in FWF's guide) reads only tier 1 below: its
     reading must be FWF's id as written, never a named or main id ('Project DK9', sub-project 9 of W1214, is not W9 = W901);
   - reads letters, digits and an optional suffix; the letters must be an FWF scheme, the suffix one of FWF's 151 valid ones
     (B21, N, BBL, ...) or two digits, a dashed part (F50-06 = F5006).
   Candidates, in tiers; the lowest tier that hits an own record decides, and it must hit exactly one:
     1 the id as written; 2 its named id (W9 -> W901, FG37 -> FG3700); 3 for the schemes with parts (CM F FG S ZK), the main id:
     the last two digits dropped when they are 00-25 (F7302 -> F73); 4 that main id's named id (F8108 -> F81 -> F8100).
   8 Dec: 3,219 records into 1,960 grants.
3. 00 TWINS. FWF registered 14 grant DOIs without the 00 its API carries (10.55776/fg37 beside FG3700). registry_twin.doi_twins
   pairs them: FWF's own record also offers, as a T side, the DOI of each named id that maps to it (twin_sides).

4. THE DOI AS AN ALTERNATE ID (DOI-ID-CARD option B, 10 Dec). FWF asks to be cited by its grant DOI (guide line 3: "We consider
   the DOIs for our awards also as our award ids"). FWF's own record lists its DOI as alternate_funder_award_ids
   (10.55776/P36672 beside the shown P36672, as FWF's Crossref deposit pairs them and as the 31 other grant-DOI funders keep the
   number as the main id), so the API's funder_award_id filter finds it by either. Only when the DOI is exactly 10.55776/<the
   shown number>, and only when no other served award shows that DOI as its number or DOI or in another alternate list (the
   10.55776/F65 placeholders, #3124): a lookup finds one award. Config fwf_ids.doi_alternate, with the top-level alternate_ids.

5. SCHEME NAMES (15 Dec). FWF's own records carry the scheme from FWF's API. An FWF award with no scheme, whose number reads as
   one FWF number (the reader's tier 1), gets the scheme's name from FWF's list (schemes.csv `name`). The reader alone also takes
   other funders' numbers (AR072123 and DK59936 are NIH's, SFB 1283 is DFG's), so the digits must be as many as FWF uses for the
   scheme (schemes.csv `digits`), leading zeros aside: alone, with a part 00-25 (F3502), before a dashed part (W1206-06)
   or before one added 0 (P257160 for P25716). 15 Dec: 512 of the 596 read get a name. Config fwf_ids.scheme_names.

Off unless config fwf_ids (e.g. {"aliases_on": []}); with it absent every statement renders as before.
Every pattern is anchored and the only many-place rewrite is translate(), so the same SQL runs on Spark and in DuckDB (tests).
"""
import csv
from pathlib import Path

FWF = 4320321181
DASHES = "‐‑‒–—―−﹘﹣－"
SPACES = "       　"
DOI_HEAD = "^(HTTPS?://(DX[.])?DOI[.]ORG/|DOI[: ]*)?(10[.]55776/)?"
LEAD_IN = "^([^A-Z0-9]|AUSTRIAN SCIENCE FUND|FWF|PROJECTS? NUMBER|PROJECTS?|PROJEKT|GRANTS? NUMBER|GRANTS?|AWARDS?|NUMBER|NO[.]|NR[.]|NO |NR |#)+"
TAIL = "[^A-Z0-9]*(FWF)?[^A-Z0-9]*$"
# letters, separators, digits, then an optional suffix (letters/digits, FWF's umlaut suffixes included) and nothing else
PARSE = "^([A-Z]{1,3})[^A-Z0-9]*([0-9]{1,7})(?:[^A-Z0-9ÄÖÜ]*([A-Z0-9ÄÖÜ]{1,3}))?$"


def on(c):
    return bool(c.config.get('fwf_ids'))


def _read(root, name):
    with open(Path(root) / 'fwf' / name, newline='', encoding='utf-8') as fh:
        return [{k: (v or '').strip() for k, v in row.items()} for row in csv.DictReader(fh)]


class Rules:
    """The ../fwf/ tables. aliases_on: words of on=0 alias rows to read too (config fwf_ids.aliases_on)."""
    def __init__(self, root, aliases_on=()):
        self.schemes = _read(root, 'schemes.csv')
        self.fwf = sorted(r['code'] for r in self.schemes if r['status'] == 'fwf')
        self.not_fwf = sorted(r['code'] for r in self.schemes if r['status'] == 'not_fwf')
        self.parts = sorted(r['code'] for r in self.schemes if r['parts'] == '1')
        self.suffixes = sorted(r['suffix'] for r in _read(root, 'suffixes.csv'))
        self.ids = [(r['written'], r['grant']) for r in _read(root, 'ids.csv')]
        want = set(aliases_on)
        self.aliases = [r for r in _read(root, 'aliases.csv') if r['on'] == '1' or r['word'] in want]
        unknown = want - {r['word'] for r in _read(root, 'aliases.csv')}
        assert not unknown, ('fwf_ids.aliases_on names no alias row', sorted(unknown))
        assert set(self.parts) <= set(self.fwf) and not set(self.fwf) & set(self.not_fwf)
        assert all(r['scheme'] in self.fwf and r['exact'] in ('0', '1') for r in self.aliases)


def rules(c):
    return Rules(c.config['package_root'], (c.config.get('fwf_ids') or {}).get('aliases_on', ()))


def _lit(v):
    return "'" + v.replace("'", "''") + "'"


def _in(values):
    return '(' + ','.join(_lit(v) for v in values) + ')'


def _matches(expr, pattern):
    """A portable regex test (Spark RLIKE / DuckDB regexp_matches differ): every pattern here consumes at least one character."""
    return f"coalesce(regexp_extract({expr},{_lit(pattern)},0),'')<>''"


def head_sql(number):
    """The number upper-cased, its DOI head, lead-in words and end punctuation off: 'FWF-Project P 32903-B.' -> 'P 32903-B'."""
    t = f"translate(upper(trim({number})),{_lit(DASHES + SPACES)},{_lit('-' * len(DASHES) + ' ' * len(SPACES))})"
    t = f"regexp_replace({t},{_lit(DOI_HEAD)},'')"
    t = f"regexp_replace({t},{_lit(LEAD_IN)},'')"
    return f"regexp_replace({t},{_lit(TAIL)},'')"


def not_fwf_sql(number, r):
    """Rule 1: true when the number names a scheme FWF doesn't fund ('IPN 57-B22', 'K129065', 'LAP374'). K is K plus digits only."""
    return _matches(head_sql(number), '^(' + '|'.join(r.not_fwf) + ')[^A-Z0-9]*[0-9]')


def keep_number(c, number, funder):
    """Rule 1 as an AND clause on raw and paper observations, or '' when off."""
    if not on(c):
        return ''
    # coalesce: a NULL funder is not FWF. Without it NOT(NULL AND true) is NULL and the WHERE dropped the row: 163 no-funder
    # DataCite records (10.82286/k041-b956 ...) went GONE in the dev checks of 9 Dec.
    return f" AND NOT (coalesce({funder}={FWF},false) AND coalesce({not_fwf_sql(number, rules(c))},false))"


# 'SFB 1225' without FWF's F: DFG numbers its SFBs the same way, so 100-1999 is no FWF number ('SFB F4502', 'SFB 041', 'SFB 4305' are).
# On 10 Dec the route merged DFG's SFB 1225 and SFB 824 into FWF's F12 and F8.
# Separators may stand between the digits: the reader joins a two-digit end part, so 'SFB 12 25' is 1225 too.
SFB_NO_F = '^SFB~0*([1-9]~[0-9]~[0-9]|1~[0-9]~[0-9]~[0-9])([^0-9]|$)'.replace('~', '[^A-Z0-9]*')


def reads_sql(keys, r):
    """(award_key, tier, fid): every candidate FWF id of each number in `keys` (a query with one column award_key)."""
    alias_rows = []
    for a in r.aliases:
        test = f"^(?:{a['pattern']})[^A-Z0-9]*(?:{a['scheme']})?[^A-Z]*[0-9]"
        rest = f"^(?:{a['pattern']})[^A-Z0-9]*(?:{a['scheme']})?(.*)$"
        alias_rows.append((_matches('s0', test), f"concat({_lit(a['scheme'])},regexp_extract(s0,{_lit(rest)},1))", a['exact']))
    none = ' AND '.join(f"NOT {t}" for t, _, _ in alias_rows) or 'TRUE'
    ex = any(e == '1' for _, _, e in alias_rows)   # an exact alias is on: carry the flag; else render exactly as without it
    col, flag = (',exact', lambda e: f",{int(e == '1')} exact") if ex else ('', lambda e: '')
    tier1 = lambda q: f" AND {q}exact=0" if ex else ''
    heads = [f"SELECT award_key,s0 h{flag('0')} FROM b WHERE {none}"] + [
        f"SELECT award_key,{h}{flag(e)} FROM b WHERE {t}" for t, h, e in alias_rows]
    part = f"x IN {_in(r.suffixes)} OR {_matches('x', '^[0-9]{2}$')}"
    parts = f"l IN {_in(r.parts)} AND length(d)>=3 AND CAST(right(d,2) AS INT)<=25"
    ids = 'SELECT * FROM (VALUES ' + ','.join(f"({_lit(w)},{_lit(g)})" for w, g in r.ids) + ') AS i(written,grant_id)'
    g = lambda n: f"coalesce(regexp_extract(h,{_lit(PARSE)},{n}),'')"
    return f"""WITH b AS (SELECT DISTINCT award_key,{head_sql('award_key')} s0 FROM ({keys}) k
        WHERE award_key IS NOT NULL AND NOT {_matches(head_sql('award_key'), SFB_NO_F)}),
      a AS ({' UNION ALL '.join(heads)}),
      p AS (SELECT award_key,{g(1)} l,{g(2)} d,{g(3)} x{col} FROM a),
      q AS (SELECT award_key,l,CASE WHEN {_matches('x', '^[0-9]{2}$')} THEN concat(d,x) ELSE d END d{col} FROM p
        WHERE l IN {_in(r.fwf)} AND (x='' OR {part})),
      nid AS ({ids}),
      c AS (SELECT award_key,1 tier,concat(l,d) fid FROM q
        UNION ALL SELECT q.award_key,2,nid.grant_id FROM q JOIN nid ON nid.written=concat(q.l,q.d){(' WHERE q.exact=0') if ex else ''}
        UNION ALL SELECT award_key,3,concat(l,left(d,length(d)-2)) FROM q WHERE {parts}{tier1('')}
        UNION ALL SELECT q.award_key,4,nid.grant_id FROM q JOIN nid ON nid.written=concat(q.l,left(q.d,length(q.d)-2)) WHERE {parts}{tier1('q.')})
      SELECT DISTINCT award_key,tier,fid FROM c"""


def targets_sql(reads, own):
    """(award_key, n, target_id, tier): the lowest tier with an own record decides; n>1 proposes nothing (the caller checks n=1)."""
    return f"""WITH h AS (SELECT r.award_key,r.tier,o.stable_id FROM {reads} r JOIN {own} o ON o.fid=r.fid),
      m AS (SELECT award_key,min(tier) tier FROM h GROUP BY award_key)
      SELECT h.award_key,count(DISTINCT h.stable_id) n,min(h.stable_id) target_id,min(h.tier) tier
      FROM h JOIN m ON m.award_key=h.award_key AND m.tier=h.tier GROUP BY h.award_key"""


def route(c, shells, resolved):
    """Rule 2 as shell_targets' last route: (observation_key, n, target_id), or None when off. `resolved`: the resolved
    observations shell_targets reads; `shells`: its CTE of non-direct observations."""
    if not on(c):
        return None
    r, rl = c.r, rules(c)
    c.artifact('fwf_own', f"""SELECT DISTINCT stable_id,upper(award_key) fid FROM {resolved}
      WHERE is_direct AND source_rank=1 AND funder_id={FWF} AND award_key IS NOT NULL""")
    c.artifact('fwf_reads', reads_sql(f"SELECT DISTINCT award_key FROM {resolved} WHERE NOT is_direct AND funder_id={FWF}", rl))
    c.artifact('fwf_targets', targets_sql(r + 'fwf_reads', r + 'fwf_own'))
    c.count('fwf_number_targets', f"(SELECT * FROM {r}fwf_targets WHERE n=1) t")
    return f"""SELECT s.observation_key,t.n,t.target_id FROM {shells} s JOIN {r}fwf_targets t ON t.award_key=s.award_key
        WHERE s.funder_id={FWF}"""


def scheme_names(c, metadata):
    """Rule 5: the relation (award_id, name) of FWF awards that get a scheme name tonight, or None when off. `metadata`: the
    elected records build_awards.project serves. Count fwf_scheme_names."""
    if not (c.config.get('fwf_ids') or {}).get('scheme_names'):
        return None
    r, rl = c.r, rules(c)
    c.artifact('fwf_scheme_blank', f"""SELECT m.stable_id award_id,upper(trim(m.payload.funder_award_id)) award_key FROM {metadata} m
      JOIN {r}state_candidate e USING(stable_id)
      WHERE e.status='ACTIVE' AND e.funder_id={FWF} AND m.payload.funder_scheme IS NULL AND m.payload.funder_award_id IS NOT NULL""")
    c.artifact('fwf_scheme_reads', reads_sql(f'SELECT DISTINCT award_key FROM {r}fwf_scheme_blank', rl))
    c.artifact('fwf_scheme_names', scheme_names_sql(r + 'fwf_scheme_blank', r + 'fwf_scheme_reads', rl))
    c.count('fwf_scheme_names', r + 'fwf_scheme_names')
    return r + 'fwf_scheme_names'


def scheme_names_sql(blank, reads, r):
    names = ','.join(f"({_lit(s['code'])},{_lit(' ' + s['digits'] + ' ')},{s['parts']},{_lit(s['name'])})"
                     for s in r.schemes if s['status'] == 'fwf')
    has = lambda n: f"s.digits LIKE concat('% ',CAST({n} AS STRING),' %')"
    fits = lambda v: f"({has(f'length({v})')} OR (s.parts=1 AND {has(f'length({v})-2')} AND right({v},2)<='25'))"
    # n: the digits, a dashed part included; b: without that part
    return f"""WITH t AS (SELECT award_key,regexp_extract(fid,'^([A-Z]+)',1) l,regexp_extract(fid,'^[A-Z]+0*([0-9]+)$',1) n,
        coalesce(regexp_extract({head_sql('award_key')},'[^A-Z0-9]([0-9]{{2}})$',1),'') x FROM {reads} WHERE tier=1),
      u AS (SELECT award_key,l,n,CASE WHEN x='' THEN n ELSE left(n,greatest(length(n)-2,0)) END b FROM t),
      s AS (SELECT * FROM (VALUES {names}) AS v(code,digits,parts,name))
      SELECT a.award_id,min(s.name) name FROM {blank} a JOIN u ON u.award_key=a.award_key JOIN s ON s.code=u.l
      WHERE {fits('u.n')} OR {fits('u.b')} OR (u.b LIKE '%0' AND {fits('left(u.b,length(u.b)-1)')})
      GROUP BY a.award_id HAVING count(DISTINCT s.name)=1"""


def twin_sides(c, r):
    """Rule 3: extra T sides for registry_twin.doi_twins, the DOI of each named id on the own record it maps to, or ''."""
    if not on(c):
        return ''
    ids = ','.join(f"({_lit('10.55776/' + w.lower())},{_lit(g)})" for w, g in rules(c).ids)
    return f"""
      UNION SELECT DISTINCT 'T',o.stable_id,i.doi FROM {r}fwf_own o JOIN (VALUES {ids}) AS i(doi,grant_id) ON i.grant_id=o.fid"""


DOI_PREFIX = '10.55776/'


def alternate_ids(c, others=()):
    """Rule 4: [the list] of (id, alternate_funder_award_ids) for FWF's own records, or [] when off. `others`: tonight's other
    alternate lists (nih_fold.alternate_ids_relation): a DOI must not collide with their values, and an award on one of them is
    held (ALTERNATE_IDS_ONE_LIST would stop the run). Gate FWF_ALTERNATE_IDS_SHAPE; counts fwf_alternate_ids_records and
    fwf_alternate_ids_held (a DOI another award also answers to, or an award listed already)."""
    import nih_fold
    from stable_award_ids import norm_doi_sql
    if not (nih_fold.alternate_ids_on(c) and on(c) and (c.config.get('fwf_ids') or {}).get('doi_alternate')):
        return []
    r, col = c.r, nih_fold.ALTERNATE_IDS
    keys = " UNION ALL ".join([f"SELECT id,lower(trim(funder_award_id)) k FROM {r}awards_candidate",
                               f"SELECT id,{norm_doi_sql('doi')} k FROM {r}awards_candidate"]
                              + [f"SELECT l.id,lower(trim(e)) k FROM {x} l LATERAL VIEW explode(l.{col}) t AS e" for x in others])
    c.artifact('fwf_doi_own', f"""SELECT a.id,trim(a.funder_award_id) n,{norm_doi_sql('a.doi')} d FROM {r}awards_candidate a
      JOIN (SELECT DISTINCT stable_id FROM {r}fwf_own) o ON o.stable_id=a.id
      WHERE a.funder_id={FWF} AND {norm_doi_sql('a.doi')}='{DOI_PREFIX}'||lower(trim(a.funder_award_id))""")
    listed = "".join(f" UNION SELECT o.id,o.d FROM {r}fwf_doi_own o JOIN {x} l ON l.id=o.id" for x in others)   # one list per award
    c.artifact('fwf_doi_held', f"""SELECT DISTINCT o.id,o.d FROM {r}fwf_doi_own o JOIN ({keys}) k ON k.k=o.d AND k.id<>o.id{listed}""")
    c.artifact('fwf_alternate_ids', f"""SELECT o.id,array('{DOI_PREFIX}'||o.n) {col} FROM {r}fwf_doi_own o
      LEFT ANTI JOIN {r}fwf_doi_held h ON h.id=o.id""")
    # by construction today; stops a later edit that lists another record, another value, or the shown number
    c.zero('FWF_ALTERNATE_IDS_SHAPE', f"""SELECT l.id FROM {r}fwf_alternate_ids l LEFT JOIN {r}awards_candidate a ON a.id=l.id
      LEFT JOIN (SELECT DISTINCT stable_id FROM {r}fwf_own) o ON o.stable_id=l.id
      WHERE o.stable_id IS NULL OR a.funder_id IS NULL OR a.funder_id<>{FWF} OR size(l.{col})<>1
        OR l.{col}[0]<>'{DOI_PREFIX}'||trim(a.funder_award_id) OR lower(l.{col}[0])<>{norm_doi_sql('a.doi')}""")
    c.count('fwf_alternate_ids_records', r + 'fwf_alternate_ids')
    c.count('fwf_alternate_ids_held', r + 'fwf_doi_held')
    return [r + 'fwf_alternate_ids']
