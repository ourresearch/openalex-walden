"""A number that can't be one grant's number makes no grant (oxjob #2176; rule v8 of #2952's kit 2, blind 10 Dec 2026).

A paper's funding note gives (funder F, string G), and the Nightly made a grant of every pair. On 10 Dec about 970 of those strings
named a programme, a call year or the start of a number ('HORIZON2020', 'PICT-2012', 'N00014'), with 1.1M paper links: each paper
was tied to one 'grant' that thousands of unrelated teams cite. One grant funds one team under one number, so a paper-side string is
dropped when both halves hold. The fake grant goes (GONE, under GONE_FUSE), as grant_doi.py rule 2. The paper keeps its funder: the
claim stays in funding_links as a funder's (funder_claims; on 14 Dec 7,002 papers had that funder from such a number alone).

SHAPE: G's form can't be one grant's number. One of
  year     a year, or a span of years running 1 to SPAN years forward ('2012', '2014-2020', '2007/13').
  nodigit  letters, and no digit once year tokens are out ('PRIN 2017', 'CAREER'). A year glued to more digits or letters is part of
           a number ('2020NTSFXF'). Not when F numbers grants as that letter prefix and 4 digits (series: 'ABC 2015' beside 'ABC 1204').
  stub     the start of longer numbers F has on file: CHILDREN or more of them, or CONT or more when G ends at a separator
           ('DE-AC02-'), and G has fewer digits than F's usual (median) number. A renewal year, a supplement or a bare year is no
           child. A grant with a few parts stays a grant, and so does a whole contract number whose parts are many
           ('451-03-68/2022-14' before each institute's code).
SPREAD: the papers naming (F, G) come from many teams, institutions and fields, each counted on MIN_PAPERS or more papers that have it:
  the most frequent author is on under TEAM_SHARE of them, and the 95% upper bound of the top author's, institution's and field's share
  is under its line (LINES). A project named like a programme fails one of these and stays: CEITEC 2020 (one institute), AIDA-2020 (one
  field). A string that is already out (no grant of F's carried it last night) comes back only when a share itself reaches its line, so
  one more paper can't move a string in and out: 24 of 1,979 strings crossed a single line between 11 and 14 Dec.

KEPT whatever the two halves say (Kyle, 17 Nov: never drop a string we can confirm is a real grant number):
  - F's own data or a reviewed link list names G (letters and digits equal), or F's own data holds OWN_SHAPE or more of G's shape;
  - G fits F's tested number format (oxjob #690; identity/tested_formats.sql, written by scripts/gen_award_norm_key.py);
  - G is one grant's short name: a word that stands alone in the title of one to SHORT_NAME_TITLES grants in any funder's own data,
    every spelling counted ('Science and Innovation with Neutrons in Europe 2020 – SINE2020'; 'Horizon 2020' is in more titles);
  - G is on the shared allowlist (grant_doi.ALLOWLIST);
  - a direct record or a reviewed list says it (ranks 1-3, the relink and list legs): only paper-side rows are ever dropped.

The spread is read from work_observations_in, the night's claims BEFORE any rule drops one, never from the links we serve, so a drop
can't remove its own evidence. Last night's grants (awards_v) say only which strings are already out. The same inputs give the same set.
No funder or number is named here.

Config one_grant: true. Off when absent: every statement then renders as before.
"""
from stable_award_ids import literal
import award_source_rank

SPAN = 12
CHILDREN, CONT = 30, 10
MIN_PAPERS = 25
TEAM_SHARE, LINES = 0.1, {'team': 0.2, 'inst': 0.5, 'field': 0.6}
SHORT_NAME_TITLES = 3
OWN_SHAPE = 5
SERIES_MIN, SERIES_SHARE = 5, 0.85
TABLE, DROPPED = 'not_one_grant', 'not_one_grant_claims'

YEAR = r'(19[5-9][0-9]|20[0-3][0-9])'
DASH = r'[-‐‑–—/]'
NOT_ALNUM = r'[^\p{L}\p{N}]'   # in any script
EDGE = NOT_ALNUM + '*'
TITLE_BREAK = r'\s[-‐-―]+\s?|\s?[-‐-―]+\s|[:;()\[\]"“”|]'   # 'Science with Neutrons in Europe 2020 – SINE2020'
ONE_WORD = r'^\S*\p{L}\S*$'
YEARS = '^' + EDGE + YEAR + r'(\s*(' + DASH + r'|to)\s*([0-9]{2,4}))?' + EDGE + '$'   # groups 1 and 4
YEAR_TOKEN = r'(?<![0-9])' + YEAR + r'(?![A-Za-z0-9])'
YEAR_PREFIX = r'([A-Z]+)[ ._/-]?(?:19[5-9][0-9]|20[0-3][0-9])(?![A-Za-z0-9])'   # the letters before a year
SERIES_NUMBER = r'([A-Z]+)[ ._/-]?([0-9]{4})(?![0-9])'
DANGLING = r'[-/_ ‐‑–—]$'
NOT_A_CHILD = r'^([0-9]{1,2}([A-Z][0-9]{1,2})?|(19|20)[0-9]{2})$'   # -01, -40S1, a bare year
A_LIST = r'[,\x3B&]| AND '   # the rest names a second number


def on(c):
    return bool(c.config.get('one_grant'))


def alnum(k):
    return f"regexp_replace(lower({k}),'[^a-z0-9]','')"


def key(k):
    """Letters and digits of any script: the papers pooled for one string's spread ('РНФ-2020' is not '2020')."""
    return f"regexp_replace(lower({k}),{literal(NOT_ALNUM)},'')"


def shape(k):
    return f"regexp_replace(regexp_replace(upper(trim({k})),'[0-9]','9'),'[A-Z]','A')"


def year_sql(k):
    """k is a year, or a span running 1 to SPAN years forward."""
    y1, y2 = (f"regexp_extract({k},{literal(YEARS)},{i})" for i in (1, 4))
    start, end = f"try_cast({y1} AS INT)", f"try_cast({y2} AS INT)"
    return (f"({k} RLIKE {literal(YEARS)} AND ({y2}='' OR length({y2})=4 AND {end}-{start} BETWEEN 1 AND {SPAN}"
            f" OR length({y2})=2 AND ({end}-{start}%100+100)%100 BETWEEN 1 AND {SPAN}))")


def nodigit_sql(k, series):
    """k has a letter, and no digit once its year tokens are out; not a letter prefix F counts its grants under (series: array)."""
    return (f"({k} RLIKE '[A-Za-z]' AND NOT regexp_replace({k},{literal(YEAR_TOKEN)},'') RLIKE '[0-9]'"
            f" AND NOT arrays_overlap(regexp_extract_all(upper({k}),{literal(YEAR_PREFIX)},1),coalesce({series},array())))")


def stub_sql(k, children):
    return f"({children}>={CHILDREN} OR {children}>={CONT} AND {k} RLIKE {literal(DANGLING)})"


def share_ub(share, n):
    """Wilson's 95% upper bound of a share of n."""
    return f"({share}+3.8416/(2*{n})+1.96*sqrt({share}*(1-{share})/{n}+3.8416/(4*{n}*{n})))/(1+3.8416/{n})"


def prepare(c):
    """not_one_grant: (source_funder_id, award_key, funder_id, rule, works, ...), each paper-side string dropped tonight, one row per
    funder id a source may write (merged funders included). Read by keep_number in build_awards and work_awards. After bind_inputs,
    before raw_observations."""
    if not on(c):
        return None
    r, direct = c.r, award_source_rank.is_direct_sql('x')
    canon = lambda a: f"LEFT JOIN funder_map_v m ON m.source_funder_id={a}.funder_id"
    c.artifact('og_numbers', f"""SELECT coalesce(m.canonical_funder_id,x.funder_id) funder_id,lower(x.funder_award_id) award_key,
        bool_or({direct}) is_direct FROM raw_v x {canon('x')} WHERE x.funder_id IS NOT NULL AND x.funder_award_id IS NOT NULL GROUP BY 1,2
      UNION ALL SELECT DISTINCT coalesce(m.canonical_funder_id,g.funder_id),lower(g.funder_award_id),true FROM gtr_v g {canon('g')}
        WHERE g.funder_id IS NOT NULL AND g.funder_award_id IS NOT NULL""")
    digits = lambda k: f"length(regexp_replace({k},'[^0-9]',''))"
    c.artifact('og_usual_digits', f"""SELECT funder_id,median(d) usual FROM (SELECT funder_id,{digits('award_key')} d FROM {r}og_numbers) WHERE d>0 GROUP BY 1""")
    c.artifact('og_short_names', f"""SELECT nk FROM (SELECT DISTINCT lower(display_name) title,{key('part')} nk,part RLIKE {literal(ONE_WORD)} word
        FROM (SELECT x.display_name,trim(p) part FROM raw_v x LATERAL VIEW explode(split(x.display_name,{literal(TITLE_BREAK)})) t AS p WHERE {direct}))
      WHERE nk<>'' GROUP BY 1 HAVING bool_or(word) AND count(DISTINCT title)<={SHORT_NAME_TITLES}""")
    listed = f"SELECT m.canonical_funder_id,{alnum('w.award_key')} FROM work_observations_in_v w JOIN funder_map_v m ON m.source_funder_id=w.source_funder_id WHERE w.is_direct"
    c.artifact('og_claimed', f"""SELECT DISTINCT funder_id,award_key FROM (SELECT funder_id,award_key FROM {r}og_numbers WHERE NOT is_direct
        UNION ALL SELECT m.canonical_funder_id,w.award_key FROM work_observations_in_v w JOIN funder_map_v m ON m.source_funder_id=w.source_funder_id
          WHERE NOT w.is_direct)
      WHERE length(trim(award_key))>=2 AND award_key RLIKE '[0-9a-z]'""")
    c.artifact('og_series', f"""SELECT funder_id,collect_set(pfx) pfxs FROM (SELECT funder_id,pfx FROM (
        SELECT funder_id,regexp_extract(s,'^([A-Z]+)',1) pfx,CAST(regexp_extract(s,'([0-9]{{4}})$',1) AS INT) n
        FROM {r}og_numbers LATERAL VIEW explode(regexp_extract_all(upper(award_key),{literal(SERIES_NUMBER)},0)) t AS s)
      GROUP BY 1,2 HAVING count(DISTINCT CASE WHEN n NOT BETWEEN 1950 AND 2035 THEN n END)>=greatest({SERIES_MIN},{SERIES_SHARE}*count(DISTINCT n)))
      GROUP BY 1""")
    # children: distinct longer numbers of F that start with G and go on with a digit, at a separator or after a letter
    rest = "regexp_replace(substr(l,p+1),'^[-/._ ]','')"
    c.artifact('og_children', f"""WITH l AS (SELECT DISTINCT funder_id,upper(trim(award_key)) l FROM {r}og_numbers WHERE length(trim(award_key)) BETWEEN 3 AND 80),
        g AS (SELECT DISTINCT funder_id,upper(trim(award_key)) g FROM {r}og_claimed),
        p AS (SELECT funder_id,l,substr(l,1,p) head,{rest} rest FROM l LATERAL VIEW explode(sequence(2,length(l)-1)) t AS p
          WHERE (substr(l,p+1) RLIKE '^[-/._ ][0-9]' OR substr(l,p,1) RLIKE '[^0-9]' AND substr(l,p+1) RLIKE '^[0-9]')
            AND NOT substr(l,p+1) RLIKE {literal(A_LIST)})
      SELECT g.funder_id,g.g,count(DISTINCT regexp_replace(p.l,'[^A-Z0-9]','')) children FROM g JOIN p ON p.funder_id=g.funder_id AND p.head=g.g
      WHERE {shape('p.rest')}<>{shape('g.g')} AND NOT trim(p.rest) RLIKE {literal(NOT_A_CHILD)} GROUP BY 1,2 HAVING children>={CONT}""")
    allow = ("LEFT ANTI JOIN (SELECT DISTINCT lower(trim(funder_award_id)) k FROM award_id_allowlist_v) al ON al.k=trim(s.award_key)"
             if c.has_extra('award_id_allowlist') else '')
    c.artifact('og_shapes', f"""WITH own AS (SELECT funder_id,{alnum('award_key')} k FROM {r}og_numbers WHERE is_direct UNION {listed}),
        own_shapes AS (SELECT funder_id,{shape('award_key')} shape FROM {r}og_numbers WHERE is_direct
          GROUP BY 1,2 HAVING count(DISTINCT upper(trim(award_key)))>={OWN_SHAPE}),
        s AS (SELECT x.*,coalesce(h.children,0) children,z.pfxs FROM (SELECT funder_id,award_key,trim(award_key) k FROM {r}og_claimed) x
          LEFT JOIN {r}og_children h ON h.funder_id=x.funder_id AND h.g=upper(x.k) LEFT JOIN {r}og_series z ON z.funder_id=x.funder_id),
        ids AS (SELECT canonical_funder_id funder_id,collect_set(source_funder_id) fids FROM funder_map_v GROUP BY 1),
        t AS (SELECT s.funder_id,s.award_key,s.children,{key('s.k')} nk,CASE WHEN {year_sql('s.k')} THEN 'year'
          WHEN {nodigit_sql('s.k', 's.pfxs')} THEN 'nodigit' WHEN {stub_sql('s.k', 's.children')} AND {digits('s.k')}<u.usual THEN 'stub' END rule
          FROM s LEFT JOIN {r}og_usual_digits u ON u.funder_id=s.funder_id {allow})
      SELECT t.*,coalesce(exists(ids.fids,fid->{tested_format(c, 'fid', 't.award_key')}),false) tested_format FROM t
        LEFT JOIN ids ON ids.funder_id=t.funder_id LEFT ANTI JOIN own o ON o.funder_id=t.funder_id AND o.k={alnum('t.award_key')}
        LEFT ANTI JOIN own_shapes z ON z.funder_id=t.funder_id AND z.shape={shape('t.award_key')}
        LEFT ANTI JOIN {r}og_short_names n ON n.nk=t.nk AND t.rule='nodigit' WHERE t.rule IS NOT NULL""")
    # the spread of each (funder, letters and digits): every spelling's papers count together
    c.artifact('og_papers', f"""SELECT DISTINCT s.funder_id,s.nk,w.work_id FROM work_observations_in_v w JOIN funder_map_v m ON m.source_funder_id=w.source_funder_id
      JOIN (SELECT DISTINCT funder_id,nk FROM {r}og_shapes WHERE nk<>'') s ON s.funder_id=m.canonical_funder_id AND s.nk={key('w.award_key')}
      WHERE NOT w.is_direct""")
    c.artifact('og_paper_facts', f"""SELECT p.funder_id,p.nk,p.work_id,array_distinct(filter(transform(v.authorships,a->a.author.id),x->x IS NOT NULL)) authors,
        array_distinct(filter(flatten(transform(v.authorships,a->transform(coalesce(a.institutions,array()),i->i.id))),x->x IS NOT NULL)) insts,
        v.primary_topic.field.id field FROM {r}og_papers p JOIN works_v v ON v.id=p.work_id""")

    def top(col):   # (funder, nk, n: papers with any, top: papers with the most frequent one)
        each = f"explode({col})" if col != 'field' else 'explode(array(field))'
        return f"""(SELECT a.funder_id,a.nk,max(a.c) top FROM (SELECT funder_id,nk,v,count(*) c FROM {r}og_paper_facts
          LATERAL VIEW {each} t AS v WHERE v IS NOT NULL GROUP BY 1,2,3) a GROUP BY 1,2)"""
    c.artifact('og_spread', f"""WITH n AS (SELECT funder_id,nk,count(*) works,count_if(size(authors)>0) n_team,count_if(size(insts)>0) n_inst,
          count(field) n_field FROM {r}og_paper_facts GROUP BY 1,2)
      SELECT n.*,ta.top/n.n_team team_share,ti.top/n.n_inst inst_share,tf.top/n.n_field field_share FROM n
        LEFT JOIN {top('authors')} ta ON ta.funder_id=n.funder_id AND ta.nk=n.nk LEFT JOIN {top('insts')} ti ON ti.funder_id=n.funder_id AND ti.nk=n.nk
        LEFT JOIN {top('field')} tf ON tf.funder_id=n.funder_id AND tf.nk=n.nk""")
    enough = f"least(d.n_team,d.n_inst,d.n_field)>={MIN_PAPERS}"
    out = ' AND '.join([enough, f"d.team_share<{TEAM_SHARE}"] + [f"{share_ub(f'd.{w}_share', f'd.n_{w}')}<{line}" for w, line in LINES.items()])
    stay_out = ' AND '.join([enough] + [f"d.{w}_share<{line}" for w, line in LINES.items()])
    c.artifact('og_decided', f"""WITH served AS (SELECT DISTINCT m.canonical_funder_id funder_id,{key('a.funder_award_id')} nk FROM awards_v a
          JOIN funder_map_v m ON m.source_funder_id=a.funder_id WHERE a.funder_award_id IS NOT NULL)
      SELECT s.*,d.* EXCEPT(funder_id,nk),v.nk IS NULL is_out,coalesce({out} OR v.nk IS NULL AND {stay_out},false) many_teams FROM {r}og_shapes s
        LEFT JOIN {r}og_spread d ON d.funder_id=s.funder_id AND d.nk=s.nk LEFT JOIN served v ON v.funder_id=s.funder_id AND v.nk=s.nk""")
    table = c.artifact(TABLE, f"""SELECT m.source_funder_id,d.award_key,d.funder_id,d.rule,d.works FROM {r}og_decided d
      JOIN funder_map_v m ON m.canonical_funder_id=d.funder_id WHERE d.many_teams AND NOT d.tested_format""")
    c.zero('ONE_GRANT_UNIQUE', f"SELECT source_funder_id,award_key FROM {table} GROUP BY 1,2 HAVING count(*)>1")
    for row in c.sql(f"SELECT rule,count(DISTINCT funder_id,award_key) n FROM {table} GROUP BY 1").collect():
        c.counts['one_grant_' + row.rule] = int(row.n)
    return table


def tested_format(c, funder, number):
    return '(' + c.identity_file('tested_formats.sql').strip().replace('{funder}', funder).replace('{number}', number) + ')'


def join(c, number, funder, r=None):
    """keep_number's lookup, for the caller's FROM; number: the string as the source wrote it, or its lower case."""
    return f" LEFT JOIN {r or c.r}{TABLE} nog ON nog.source_funder_id={funder} AND nog.award_key=lower({number})" if on(c) else ''


def keep_number(c, direct, dropped=False):
    """The AND clause that drops a paper-side row whose number is no one grant's, or ''; dropped: the clause that keeps only those.
    direct: SQL true for a grant's own record."""
    kept = f"(nog.award_key IS NULL OR coalesce({direct},false))"
    return f" AND {'NOT ' if dropped else ''}{kept}" if on(c) else ''


def funder_claims(c):
    """funding_links' leg (work_id, funder_id, leg, evidence): a paper that named F with a dropped string still says F funded it.
    work_awards.run writes the table: the rows this rule, and no other, took out of work_observations."""
    return f"\n      UNION ALL SELECT work_id,source_funder_id,source,award_key FROM {c.r}{DROPPED}" if on(c) else ''
