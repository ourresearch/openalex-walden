"""Innovate UK's two numbers for one project (oxjob #2014, 12 Dec 2026).

Innovate UK's list gives a project a Project Number (104689, the grant's number here) and, for 97% of them, an Application
Number (49521-361188, 00018181, or a Knowledge Transfer Partnership's KTP number without its letters: 00008633). Papers print
either, so a paper-only record of Innovate UK (a shell) named by the Application Number, or by the Project Number inside other
words, stayed apart from the project's own record. This is the last route of shell_targets, beside fwf_ids: such a shell
retires into the project through the shell rule (old id redirects, links move, date_guard holds it when its papers are too old).

A shell's number is read as:
  h  two numbers joined by a dash or underscore (44781-321208): an Application Number, as written
  k  the number after KTP: only ever a Knowledge Transfer Partnership's own number
  n  every run of 5 or more digits, leading zeros off, whole (a 9-digit EU number is never cut to 8)
It folds when exactly one project explains EVERY k and n in it, and at least one of them is strong: an h, a k, or an n of 6 or
more digits that is the project's Project or Application Number. A shorter number alone proves nothing (10918 and 11540 are
unrelated projects), and a number the project doesn't explain means a second grant or somebody else's. A number in another
UK funder's form never folds here: a research council's code (EP/, TS/, the MRC's G0901404), NIHR129801, Wellcome's 104689/Z/14/Z
or WT104689, or a backslash (the Royal Society's).

Config iuk_ids = {"list": "<the object sources.csv's innovate_uk row names>"}; absent, every statement renders as before.
The same SQL runs on Spark and, through sqlglot, in DuckDB (tests/test_iuk_ids.py): no backslash, no lookaround.
"""
import re

from fwf_ids import DASHES, SPACES

IUK = 4320335087
KTP_TYPE = 'Knowledge Transfer Partnership'
# the research councils' codes (G101404 is the MRC's older form), NIHR's and Wellcome's, whose six digits are in our range
OTHERS = "(^|[^A-Z])((EP|BB|NE|MR|ES|AH|ST|TS) ?/|(G|NIHR|WT) ?[0-9])|/[A-Z]/[0-9][0-9]/[A-Z]"
PAIR = "[0-9]+ ?- ?[0-9]+"


def on(c):
    return bool(c.config.get('iuk_ids'))


def clean_sql(x):
    return f"translate(upper(trim({x})),'_{DASHES + SPACES}','-{'-' * len(DASHES) + ' ' * len(SPACES)}')"


def _bare(x):
    return f"regexp_replace({x},'^0+','')"


def _pair(x):
    """'00044781 - 321208' -> '44781-321208'."""
    joined = f"translate({x},' ','')"
    return f"regexp_replace({_bare(joined)},'-0+','-')"


def keys_sql(source, own):
    """(project, target_id, kind, k, strong): what each project on the list explains. `source`: the list's rows (project_number,
    application_number, product_type); `own`: (stable_id, number), Innovate UK's own records. A project we don't hold yet has no
    target_id and still counts: a number that names it and one we hold is nobody's."""
    return f"""WITH p AS (SELECT DISTINCT o.stable_id target_id,CAST(s.project_number AS STRING) n,{clean_sql('s.application_number')} a,
        s.product_type='{KTP_TYPE}' ktp FROM {source} s LEFT JOIN {own} o ON o.number=CAST(s.project_number AS STRING)),
      d AS (SELECT n project,target_id,false ktp,n k FROM p
        UNION ALL SELECT n,target_id,ktp,{_bare("regexp_extract(a,'^[0-9]+$',0)")} FROM p WHERE a IS NOT NULL),
      h AS (SELECT n project,target_id,{_pair(f"regexp_extract(a,'^{PAIR}$',0)")} k FROM p WHERE a IS NOT NULL)
      SELECT project,target_id,kind,k,max(strong) strong FROM (
        SELECT project,target_id,'n' kind,k,CASE WHEN length(k)>=6 THEN 1 ELSE 0 END strong FROM d
        UNION ALL SELECT project,target_id,'k',k,1 FROM d WHERE ktp
        UNION ALL SELECT project,target_id,'h',k,1 FROM h
        UNION ALL SELECT project,target_id,'n',regexp_extract(k,'^[0-9]+',0),0 FROM h
        UNION ALL SELECT project,target_id,'n',regexp_extract(k,'[0-9]+$',0),0 FROM h) x
      WHERE k<>'' GROUP BY project,target_id,kind,k"""


def reads_sql(keys):
    """(award_key, kind, k): the numbers in each award_key of `keys` (a query with one column award_key), other funders' forms left out."""
    each = lambda kind, pattern, group: (f"SELECT award_key,'{kind}' kind,explode(regexp_extract_all(s,'{pattern}',{group})) k FROM b")
    return f"""WITH b AS (SELECT award_key,{clean_sql('award_key')} s FROM (SELECT DISTINCT award_key FROM ({keys}) x WHERE award_key IS NOT NULL) y
        WHERE coalesce(regexp_extract({clean_sql('award_key')},'{OTHERS}',0),'')='' AND instr(award_key,chr(92))=0),
      t AS ({each('h', PAIR, 0)} UNION ALL {each('k', 'KTP[^0-9]*([0-9]+)', 1)} UNION ALL {each('n', '[0-9]+', 0)})
      SELECT DISTINCT award_key,kind,CASE WHEN kind='h' THEN {_pair('k')} ELSE {_bare('k')} END k FROM t
      WHERE kind<>'n' OR length({_bare('k')})>=5"""


def targets_sql(reads, keys):
    """(award_key, n, target_id): how many projects explain every k and n of the number with one strong match, and the one we hold;
    n>1 folds nothing (shell_targets checks n=1), nor does a project we don't hold yet."""
    return f"""WITH need AS (SELECT award_key,count_if(kind<>'h') want FROM {reads} GROUP BY award_key),
      hit AS (SELECT r.award_key,k.project,k.target_id,count_if(r.kind<>'h') got,max(k.strong) strong FROM {reads} r
        JOIN {keys} k ON k.kind=r.kind AND k.k=r.k GROUP BY r.award_key,k.project,k.target_id)
      SELECT h.award_key,count(*) n,min(h.target_id) target_id FROM hit h JOIN need w ON w.award_key=h.award_key
      WHERE h.strong=1 AND h.got=w.want GROUP BY h.award_key HAVING count(h.target_id)>0"""


def route(c, shells, resolved):
    """The route for shell_targets: (observation_key, n, target_id), or None when off. `resolved`: the resolved observations
    shell_targets reads; `shells`: its CTE of non-direct observations."""
    if not on(c):
        return None
    r, source = c.r, c.config['iuk_ids']['list']
    # the object, or a dev check's copy of it
    if not re.fullmatch(r"s3://openalex-ingest/awards/innovateuk/[a-z0-9_]+[.]parquet|openalex_dev[.]rohan_lab[.][a-z0-9_]+", source):
        raise ValueError(f'iuk_ids.list: {source}')
    rows = f"read_files('{source}',format=>'parquet')" if source.startswith('s3://') else source
    c.artifact('iuk_own', f"""SELECT DISTINCT stable_id,trim(award_key) number FROM {resolved}
      WHERE is_direct AND source_rank=1 AND funder_id={IUK} AND award_key IS NOT NULL""")
    c.artifact('iuk_keys', keys_sql(rows, r + 'iuk_own'))
    c.artifact('iuk_reads', reads_sql(f"SELECT award_key FROM {resolved} WHERE NOT is_direct AND funder_id={IUK}"))
    c.artifact('iuk_targets', targets_sql(r + 'iuk_reads', r + 'iuk_keys'))
    # the list names nearly every own record: a wrong or half-read object stops the night before a fold is proposed from it
    c.zero('IUK_LIST_COVERS_OWN', f"""SELECT n,t FROM (SELECT count(k.target_id) n,count(*) t FROM {r}iuk_own o
      LEFT JOIN (SELECT DISTINCT target_id FROM {r}iuk_keys) k ON k.target_id=o.stable_id) WHERE n<0.98*t""")
    c.count('iuk_number_targets', f"(SELECT * FROM {r}iuk_targets WHERE n=1) t")
    return f"""SELECT s.observation_key,t.n,t.target_id FROM {shells} s JOIN {r}iuk_targets t ON t.award_key=s.award_key
        WHERE s.funder_id={IUK}"""
