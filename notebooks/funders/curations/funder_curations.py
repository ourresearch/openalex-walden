"""Funder Curations (oxjob #3033): the SQL the Funder Curations job runs between the users-api mirrors and the jobs that read them.

Inputs (SyncFunderCurations mirrors users-api's views, migrations 139 and 140; ids are bare numbers, values as users-api stored
them: canonical JSON for a person or a reported grant, plain decimals, upper-case currencies, a release as 'null'):
  funder_field   openalex.funders.funder_field_curations   curation_id, funder_id, property, action, value, user_id, decided_by
                 ('staff' | 'funder'), created, watch_reason
  author_award   openalex.awards.author_award_curations    curation_id, author_id, property, action, value, award_id,
                 reported_funder_id, reported_number, reported_title, user_id, decided_by ('staff' | 'researcher', from the
                 writer's account in the sync), created, watch_reason
  upload         openalex.awards.funder_upload_awards      one row per grant of an agreed or loaded 'grants' upload, with
                 upload_agreed_at, upload_status and is_latest_upload

Outputs (each rebuilt whole; a failed step leaves yesterday's table):
  names         openalex.funders.funder_curated_names             the resolver's curated name rows: alternate names (a written
                name that means this funder) and excluded names (a written name that must never mean it), decided_by 'funder' or 'staff'
  patterns      openalex.funders.funder_curated_number_patterns   a funder's grant-number formats, each as a checked regex
  descriptions  openalex.funders.funder_curated_descriptions      CreateFundersAPI serves the latest one
  outcomes      openalex.funders.funder_curation_outcomes         what became of each funder curation, for CurationReceipts
  checks        openalex.awards.researcher_award_checks           each reported grant: checked (and by what), held, ...
  raw           openalex.awards.curated_awards_raw                checked reported grants and the loaded uploads, in the raw
                awards contract (Nightly Grants reads it with config curations.new_records)
  loads         openalex.awards.funder_upload_loads               each upload: loaded or failed, and why

The last curation wins per slot. A slot is (funder, property) for description and merge_into, (funder, property, the name's
key) for names, (funder, property, pattern) for patterns, and (author, funder, the number's letters and digits) for a reported
grant. Between an alternate and an excluded name with the same key on one funder, the newer decides and the other is outranked.
A funder merge is never applied here: it is held for staff (funder records are ROR's; merges are reviewed in the Funders job).
"""
import re

TABLES = dict(
    funder_field="openalex.funders.funder_field_curations",
    author_award="openalex.awards.author_award_curations",
    upload="openalex.awards.funder_upload_awards",
    funders="openalex.funders.funders",
    authors="openalex.authors.openalex_authors",
    work_authors="openalex.works.work_authors_curated",
    mentions="openalex.funders.funder_mentions",
    mention_numbers="openalex.funders.funder_mention_numbers",
    grobid="openalex.pdf.grobid_award_matches",
    funding_links="openalex.awards.work_funding_links",
    names="openalex.funders.funder_curated_names",
    patterns="openalex.funders.funder_curated_number_patterns",
    descriptions="openalex.funders.funder_curated_descriptions",
    outcomes="openalex.funders.funder_curation_outcomes",
    checks="openalex.awards.researcher_award_checks",
    raw="openalex.awards.curated_awards_raw",
    loads="openalex.awards.funder_upload_loads",
)
NAME_KEY = "openalex.funders.funder_name_key"            # resolver/funder_name_key.py, published by FunderResolverFunctions
FITS_FORMAT = "openalex.awards.award_fits_format"         # resolver/award_fits_format.body.sql
FUNDER_PROPERTIES = ("alternate_names", "excluded_names", "award_id_patterns", "description", "merge_into")
MAX_PATTERN = 200
# a regex we refuse to run on every grant number: nested quantifiers (catastrophic backtracking), backreferences, lookarounds
UNSAFE_REGEX = re.compile(r"\([^()]*[+*}][^()]*\)\s*[+*{]|\\[1-9]|\(\?")
SAFE_REGEX = re.compile(r"(?:\\[dwsDWS.\-/()\[\]{}+*?|^$ ]|[A-Za-z0-9\[\]{}()|?*+.^$\-/ _:,#])+")
UPLOAD_DROP_MIN, UPLOAD_DROP_SHARE = 1000, 0.5          # an upload that would take away more grants than this is held
AFFILIATION = "STRUCT<name:STRING,country:STRING,ids:ARRAY<STRUCT<id:STRING,type:STRING,asserted_by:STRING>>>"
PERSON = f"STRUCT<given_name:STRING,family_name:STRING,orcid:STRING,role_start:DATE,affiliation:{AFFILIATION}>"
RAW_DDL = (f"(id BIGINT, display_name STRING, description STRING, funder_id BIGINT, funder_award_id STRING, amount DOUBLE, currency STRING, "
           f"funder STRUCT<id:STRING,display_name:STRING,ror_id:STRING,doi:STRING>, funding_type STRING, funder_scheme STRING, "
           f"provenance STRING, start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, lead_investigator {PERSON}, "
           f"co_lead_investigator {PERSON}, investigators ARRAY<{PERSON}>, landing_page_url STRING, doi STRING, works_api_url STRING, "
           f"created_date TIMESTAMP, updated_date TIMESTAMP, priority INT)")   # the raw awards contract (scripts/gen_awards_sql.py)
RAW_ID = "abs(xxhash64(concat(CAST({f} AS STRING),':',lower(trim({n}))))) % 9000000000"   # the Awards job's id: funder and number
DDL = {
    "names": "(name_key STRING, raw_key STRING, funder_id BIGINT, rule STRING, decided_by STRING, curation_id STRING, created TIMESTAMP)",
    "patterns": "(funder_id BIGINT, pattern STRING, regex STRING, shape STRING, curation_id STRING, created TIMESTAMP)",
    "descriptions": "(funder_id BIGINT, description STRING, curation_id STRING, created TIMESTAMP)",
    "outcomes": "(curation_id STRING, kind STRING, property STRING, funder_id BIGINT, outcome STRING, reason STRING, detail STRING, "
                "effect_live BOOLEAN)",
    "checks": "(curation_id STRING, author_id BIGINT, funder_id BIGINT, number STRING, raw_id BIGINT, status STRING, checked_by STRING, "
              "reason STRING, detail STRING, created TIMESTAMP)",
    "loads": "(upload_id STRING, funder_id BIGINT, status STRING, reason STRING, rows BIGINT, readable BIGINT, unreadable BIGINT, "
             "duplicates BIGINT, dropped BIGINT, changed_at TIMESTAMP)",
}


# ---------------------------------------------------------------------------------------------------------------------
# grant-number patterns

def pattern_regex(pattern):
    """A curator's grant-number format -> (regex, None) or (None, reason). Matched against the number upper-cased and trimmed.
    're:<regex>' is taken as written, anchored and case-blind, from a small safe subset (letters, digits, classes, groups,
    alternation, the usual quantifiers and \\d \\w \\s escapes; no lookarounds, backreferences or nested quantifiers), so Spark's
    Java regex and Python read it alike. Anything else is an example number: letters kept, each run of digits any run of that
    length, separators optional: 'P 31234-B30' -> '^P[ ._/-]?[0-9]{5}[ ._/-]?B[0-9]{2}$'."""
    if pattern is None or not pattern.strip():
        return None, "empty"
    p = pattern.strip()
    if len(p) > MAX_PATTERN:
        return None, "too_long"
    if p.lower().startswith("re:"):
        body = p[3:].strip().lstrip("^").rstrip("$")
        if not body:
            return None, "empty"
        if not SAFE_REGEX.fullmatch(body):
            return None, "unsupported_regex"
        if UNSAFE_REGEX.search(body):
            return None, "unsafe_regex"
        try:
            re.compile(body)
        except re.error:
            return None, "invalid_regex"
        return "(?i)^(?:" + body + ")$", None
    out = []
    for t in re.findall(r"[0-9]+|[A-Za-z]+|[ ._/-]+|.", p.upper()):
        if t.isdigit():
            out.append(f"[0-9]{{{len(t)}}}")
        elif t.isascii() and t.isalpha():
            out.append(t)
        elif re.fullmatch(r"[ ._/-]+", t):
            out.append("[ ._/-]?")
        else:
            out.append(re.escape(t))
    return "^" + "".join(out) + "$", None


def pattern_shape(pattern):
    """An example number's shape, the number upper-cased with separators dropped and every digit written 9 ('P 31234-B30' ->
    'P99999B99'): a number fits the example's regex exactly when its shape is this (number_shape_sql). None for a 're:' format."""
    if pattern is None or pattern.strip().lower().startswith("re:") or not pattern.strip():
        return None
    return re.sub(r"[0-9]", "9", re.sub(r"[ ._/-]", "", pattern.strip().upper()))


def number_shape_sql(col):
    """SQL twin of pattern_shape for a grant number column."""
    return f"translate(regexp_replace(upper(trim({col})),'[ ._/-]',''),'0123456789','9999999999')"


def fits(regex, number):
    """Python twin of the SQL test: regexp_like(upper(trim(number)), regex)."""
    return number is not None and re.search(regex, number.strip().upper()) is not None


# ---------------------------------------------------------------------------------------------------------------------
# funder curations

def funder_keyed_sql(t=TABLES, key=NAME_KEY):
    """One row per funder curation, with its slot, whether it decides its slot, and why not."""
    return f"""WITH x AS (SELECT curation_id,funder_id,property,action,value,decided_by,created FROM {t['funder_field']}
        WHERE property IN ({','.join(repr(p) for p in FUNDER_PROPERTIES)})),
      k AS (SELECT x.*,trim(x.value) v,coalesce(f.merge_into_id,f.funder_id) canonical_id,
          CASE WHEN x.property IN ('alternate_names','excluded_names') THEN coalesce({key}(trim(x.value)),'')
               WHEN x.property='award_id_patterns' THEN coalesce(trim(x.value),'') ELSE '' END slot_value,
          try_cast(regexp_extract(coalesce(x.value,''),'([0-9]+)$',1) AS BIGINT) target_raw
        FROM x LEFT JOIN {t['funders']} f ON f.funder_id=x.funder_id),
      v AS (SELECT k.*,coalesce(tf.merge_into_id,tf.funder_id) target_id,
          CASE WHEN k.canonical_id IS NULL THEN 'funder_not_found'
               WHEN k.property IN ('alternate_names','excluded_names','award_id_patterns') AND k.action NOT IN ('add','remove') THEN 'unsupported_action'
               WHEN k.property IN ('description') AND k.action<>'replace' THEN 'unsupported_action'
               WHEN k.property='merge_into' AND k.action NOT IN ('add','replace') THEN 'unsupported_action'
               WHEN k.property IN ('alternate_names','excluded_names','award_id_patterns') AND k.slot_value='' THEN 'invalid_value'
               WHEN k.property IN ('alternate_names','excluded_names') AND length(k.v)>300 THEN 'invalid_value'
               WHEN k.property='merge_into' AND (tf.funder_id IS NULL OR coalesce(tf.merge_into_id,tf.funder_id)=k.canonical_id) THEN 'invalid_target'
          END invalid
        FROM k LEFT JOIN {t['funders']} tf ON k.property='merge_into' AND tf.funder_id=k.target_raw)
      SELECT v.*,row_number() OVER (PARTITION BY v.canonical_id,v.property,v.slot_value,(v.invalid IS NULL)
          ORDER BY v.created DESC,v.curation_id DESC) rn,
        first_value(v.curation_id) OVER (PARTITION BY v.canonical_id,v.property,v.slot_value,(v.invalid IS NULL)
          ORDER BY v.created DESC,v.curation_id DESC) winner_id
      FROM v"""


def name_conflicts_sql(keyed):
    """An alternate and an excluded name with the same key on one funder, both winning adds: the newer decides."""
    return f"""SELECT a.curation_id loser_id,b.curation_id winner_id FROM {keyed} a JOIN {keyed} b
      ON a.canonical_id=b.canonical_id AND a.slot_value=b.slot_value AND a.property<>b.property
      WHERE a.property IN ('alternate_names','excluded_names') AND b.property IN ('alternate_names','excluded_names')
        AND a.invalid IS NULL AND b.invalid IS NULL AND a.rn=1 AND b.rn=1 AND a.action='add' AND b.action='add'
        AND (a.created,a.curation_id) < (b.created,b.curation_id)"""


def names_sql(keyed, conflicts):
    return f"""SELECT k.slot_value name_key,lower(trim(k.v)) raw_key,k.canonical_id funder_id,
        CASE k.property WHEN 'alternate_names' THEN 'alternate' ELSE 'excluded' END rule,
        CASE WHEN k.decided_by='staff' THEN 'staff' ELSE 'funder' END decided_by,k.curation_id,k.created
      FROM {keyed} k WHERE k.property IN ('alternate_names','excluded_names') AND k.invalid IS NULL AND k.rn=1 AND k.action='add'
        AND k.curation_id NOT IN (SELECT loser_id FROM {conflicts})"""


def pattern_winners_sql(keyed):
    return f"""SELECT canonical_id funder_id,v pattern,curation_id,created FROM {keyed}
      WHERE property='award_id_patterns' AND invalid IS NULL AND rn=1 AND action='add'"""


def descriptions_sql(keyed):
    return f"""SELECT canonical_id funder_id,v description,curation_id,created FROM {keyed}
      WHERE property='description' AND invalid IS NULL AND rn=1"""


def funder_outcomes_sql(keyed, conflicts, bad_patterns):
    """bad_patterns: (curation_id, reason) for winning patterns whose regex we refuse."""
    return f"""SELECT k.curation_id,'funder_field' kind,k.property,k.canonical_id funder_id,
        CASE WHEN k.invalid IS NOT NULL OR b.curation_id IS NOT NULL THEN 'rejected'
             WHEN k.rn>1 OR c.loser_id IS NOT NULL THEN 'outranked'
             WHEN k.property='merge_into' THEN 'held_unchecked'
             ELSE 'applied' END outcome,
        CASE WHEN k.invalid IS NOT NULL THEN k.invalid WHEN b.curation_id IS NOT NULL THEN b.reason
             WHEN k.rn>1 OR c.loser_id IS NOT NULL THEN 'by_curation'
             WHEN k.property='merge_into' THEN 'staff_review'
             WHEN k.action='remove' THEN 'removed' END reason,
        CASE WHEN k.invalid IS NULL AND b.curation_id IS NULL AND k.rn>1 THEN k.winner_id
             WHEN k.invalid IS NULL AND b.curation_id IS NULL AND c.loser_id IS NOT NULL THEN c.winner_id
             WHEN k.invalid IS NULL AND k.property='merge_into' THEN concat('https://openalex.org/F',CAST(k.target_id AS STRING)) END detail,
        k.invalid IS NULL AND b.curation_id IS NULL AND k.rn=1 AND c.loser_id IS NULL AND k.property<>'merge_into' effect_live
      FROM {keyed} k LEFT JOIN {conflicts} c ON c.loser_id=k.curation_id LEFT JOIN {bad_patterns} b ON b.curation_id=k.curation_id"""


# ---------------------------------------------------------------------------------------------------------------------
# reported grants (authors.reported_awards: {"funder": F url, "number": str, "title": str})

def reported_keyed_sql(t=TABLES):
    return f"""WITH x AS (SELECT curation_id,author_id,action,decided_by,created,
          coalesce(reported_funder_id,try_cast(regexp_extract(coalesce(get_json_object(value,'$.funder'),''),'([0-9]+)$',1) AS BIGINT)) funder_raw,
          trim(coalesce(reported_number,get_json_object(value,'$.number'))) number,
          nullif(trim(coalesce(reported_title,get_json_object(value,'$.title'))),'') title
        FROM {t['author_award']} WHERE property='reported_awards' AND action IN ('add','remove')),
      k AS (SELECT x.*,coalesce(f.merge_into_id,f.funder_id) funder_id,lower(regexp_replace(coalesce(x.number,''),'[^A-Za-z0-9]','')) nk
        FROM x LEFT JOIN {t['funders']} f ON f.funder_id=x.funder_raw)
      SELECT k.*,
        CASE WHEN k.funder_id IS NULL THEN 'funder_not_found' WHEN k.nk='' OR length(k.number)>100 THEN 'invalid_number' END invalid,
        row_number() OVER (PARTITION BY k.author_id,k.funder_id,k.nk ORDER BY k.created DESC,k.curation_id DESC) rn,
        first_value(k.curation_id) OVER (PARTITION BY k.author_id,k.funder_id,k.nk ORDER BY k.created DESC,k.curation_id DESC) winner_id,
        bool_or(k.action='add' AND k.decided_by IN ('staff','funder')) OVER (PARTITION BY k.author_id,k.funder_id,k.nk) confirmed
      FROM k"""


def reported_checks_sql(keyed, patterns, t=TABLES, fits_format=FITS_FORMAT):
    """researcher_award_checks: one row per reported-grant curation. A winning add is 'checked' when one check passes: staff
    confirmed it (the same add, written by a staff account; a funder's curator, once users-api says who wrote an author row),
    the number fits the funder's formats (its curated patterns or
    award_fits_format), or the number is among the grant numbers our sources read on the reporter's own works (funding
    metadata, acknowledgements, PDF grant matches, the funding links' own numbers). Otherwise 'held': private to the researcher
    and their funder until a check passes."""
    return f"""WITH w AS (SELECT * FROM {keyed} WHERE rn=1 AND action='add' AND invalid IS NULL),
      works AS (SELECT DISTINCT wa.author_id,wa.work_id FROM {t['work_authors']} wa WHERE wa.author_id IN (SELECT author_id FROM w)),
      nums AS (
        SELECT m.work_id,n.award_id num FROM {t['mentions']} m JOIN {t['mention_numbers']} n ON n.mention_id=m.mention_id
          WHERE m.work_id IN (SELECT work_id FROM works)
        UNION ALL SELECT paper_id,funder_award_id FROM {t['grobid']} WHERE paper_id IN (SELECT work_id FROM works)
        UNION ALL SELECT work_id,evidence FROM {t['funding_links']} WHERE target='award' AND evidence IS NOT NULL
          AND work_id IN (SELECT work_id FROM works)),
      seen AS (SELECT DISTINCT works.author_id,lower(regexp_replace(nums.num,'[^A-Za-z0-9]','')) nn
        FROM nums JOIN works ON works.work_id=nums.work_id WHERE nums.num IS NOT NULL),
      in_works AS (SELECT DISTINCT w.curation_id FROM w JOIN seen s ON s.author_id=w.author_id
        WHERE s.nn=w.nk OR (length(w.nk)>=6 AND length(s.nn)>=6 AND (instr(s.nn,w.nk)>0 OR instr(w.nk,s.nn)>0))),
      fits AS (SELECT DISTINCT w.curation_id FROM w JOIN {patterns} p ON p.funder_id=w.funder_id
          WHERE regexp_like(upper(trim(w.number)),p.regex)
        UNION SELECT curation_id FROM (SELECT curation_id,coalesce({fits_format}(funder_id,number),false) ok FROM w) f WHERE ok)
      SELECT k.curation_id,k.author_id,k.funder_id,k.number,
        CASE WHEN k.invalid IS NULL THEN {RAW_ID.format(f='k.funder_id', n='k.number')} END raw_id,
        CASE WHEN k.invalid IS NOT NULL THEN 'rejected' WHEN k.rn>1 THEN 'outranked' WHEN k.action='remove' THEN 'removed'
             WHEN k.confirmed OR fi.curation_id IS NOT NULL OR iw.curation_id IS NOT NULL THEN 'checked' ELSE 'held' END status,
        CASE WHEN k.invalid IS NOT NULL OR k.rn>1 OR k.action='remove' THEN NULL WHEN k.confirmed THEN 'confirmed'
             WHEN fi.curation_id IS NOT NULL THEN 'number_format' WHEN iw.curation_id IS NOT NULL THEN 'number_in_works' END checked_by,
        CASE WHEN k.invalid IS NOT NULL THEN k.invalid WHEN k.rn>1 THEN 'by_curation' WHEN k.action='remove' THEN 'removed'
             WHEN NOT (k.confirmed OR fi.curation_id IS NOT NULL OR iw.curation_id IS NOT NULL) THEN 'no_check_passed' END reason,
        CASE WHEN k.invalid IS NULL AND k.rn>1 THEN k.winner_id END detail,
        k.created
      FROM {keyed} k LEFT JOIN fits fi ON fi.curation_id=k.curation_id LEFT JOIN in_works iw ON iw.curation_id=k.curation_id"""


def researcher_raw_sql(checks, keyed, t=TABLES):
    """One raw row per checked (funder, number), with every reporter as an investigator (profile name and ORCID)."""
    return f"""WITH c AS (SELECT c.*,k.title FROM {checks} c JOIN {keyed} k ON k.curation_id=c.curation_id WHERE c.status='checked'),
      p AS (SELECT c.*,a.orcid,
          element_at(split(trim(a.display_name),' '),-1) family,
          CASE WHEN instr(trim(a.display_name),' ')>0 THEN trim(substring(trim(a.display_name),1,
            length(trim(a.display_name))-length(element_at(split(trim(a.display_name),' '),-1))-1)) END given
        FROM c LEFT JOIN {t['authors']} a ON a.id=c.author_id),
      g AS (SELECT raw_id,funder_id,min(trim(number)) number,max_by(title,created) title,min(created) created,max(created) updated,
          transform(array_sort(collect_list(named_struct('a',author_id,'given',given,'family',family,'orcid',orcid))),
            x -> named_struct('given_name',x.given,'family_name',x.family,'orcid',x.orcid,'role_start',CAST(NULL AS DATE),
              'affiliation',CAST(NULL AS {AFFILIATION}))) people
        FROM p GROUP BY raw_id,funder_id)
      SELECT g.raw_id id,g.title display_name,CAST(NULL AS STRING) description,g.funder_id,g.number funder_award_id,
        CAST(NULL AS DOUBLE) amount,CAST(NULL AS STRING) currency,
        named_struct('id',concat('https://openalex.org/F',CAST(g.funder_id AS STRING)),'display_name',f.display_name,'ror_id',f.ror_id,'doi',f.doi) funder,
        CAST(NULL AS STRING) funding_type,CAST(NULL AS STRING) funder_scheme,'researcher' provenance,
        CAST(NULL AS DATE) start_date,CAST(NULL AS DATE) end_date,CAST(NULL AS BIGINT) start_year,CAST(NULL AS BIGINT) end_year,
        CAST(NULL AS {PERSON}) lead_investigator,CAST(NULL AS {PERSON}) co_lead_investigator,g.people investigators,
        CAST(NULL AS STRING) landing_page_url,CAST(NULL AS STRING) doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',CAST(g.raw_id AS STRING)) works_api_url,
        g.created created_date,g.updated updated_date,0 priority
      FROM g JOIN {t['funders']} f ON f.funder_id=g.funder_id"""


# ---------------------------------------------------------------------------------------------------------------------
# funder uploads (source data, not curations): the newest agreed 'grants' upload of each funder replaces its last one

def curated_raw_sql(researcher, uploads):
    """Tonight's curated grant rows: the uploads, then the checked reported grants no upload of that funder already holds."""
    return f"""SELECT * FROM ({uploads}) u
      UNION ALL SELECT r.* FROM ({researcher}) r LEFT ANTI JOIN ({uploads}) u
        ON u.funder_id=r.funder_id AND lower(trim(u.funder_award_id))=lower(trim(r.funder_award_id))"""


def upload_decisions_sql(t=TABLES, current=None):
    """One row per funder's newest upload (users-api's is_latest_upload): load it, or keep what is loaded (a file with no
    readable row, or one that would take away more than max(1000, 50%) of the funder's loaded grants). current: the
    funder_upload rows loaded now."""
    current = current or f"(SELECT * FROM {t['raw']} WHERE provenance='funder_upload')"
    return f"""WITH up AS (SELECT u.*,coalesce(f.merge_into_id,f.funder_id) canon FROM {t['upload']} u LEFT JOIN {t['funders']} f ON f.funder_id=u.funder_id
        WHERE u.is_latest_upload),
      latest AS (SELECT canon funder_id,max_by(upload_id,struct(upload_agreed_at,upload_id)) upload_id FROM up WHERE canon IS NOT NULL GROUP BY canon),
      rows AS (SELECT u.*,lower(trim(u.funder_award_id)) nk,
          row_number() OVER (PARTITION BY u.upload_id,lower(trim(u.funder_award_id)) ORDER BY u.row_number) dup
        FROM up u JOIN latest l ON l.upload_id=u.upload_id AND l.funder_id=u.canon),
      stats AS (SELECT upload_id,canon funder_id,count(*) n_rows,count_if(coalesce(trim(funder_award_id),'')<>'' AND dup=1) readable,
          count_if(coalesce(trim(funder_award_id),'')='') unreadable,count_if(coalesce(trim(funder_award_id),'')<>'' AND dup>1) duplicates
        FROM rows GROUP BY upload_id,canon),
      cur AS (SELECT funder_id,lower(trim(funder_award_id)) nk FROM {current}),
      dropped AS (SELECT s.upload_id,count(c.nk) dropped,(SELECT count(*) FROM cur c2 WHERE c2.funder_id=s.funder_id) loaded
        FROM stats s LEFT JOIN cur c ON c.funder_id=s.funder_id
          AND c.nk NOT IN (SELECT r.nk FROM rows r WHERE r.upload_id=s.upload_id AND r.nk IS NOT NULL)
        GROUP BY s.upload_id,s.funder_id)
      SELECT s.upload_id,s.funder_id,
        CASE WHEN s.readable=0 THEN 'failed' WHEN d.dropped>greatest({UPLOAD_DROP_MIN},{UPLOAD_DROP_SHARE}*d.loaded) THEN 'failed' ELSE 'loaded' END status,
        CASE WHEN s.readable=0 THEN 'no_readable_rows'
             WHEN d.dropped>greatest({UPLOAD_DROP_MIN},{UPLOAD_DROP_SHARE}*d.loaded) THEN concat('would_remove_',CAST(d.dropped AS STRING),'_loaded_grants') END reason,
        s.n_rows rows,s.readable,s.unreadable,s.duplicates,d.dropped
      FROM stats s JOIN dropped d ON d.upload_id=s.upload_id"""


def upload_raw_sql(decisions, t=TABLES, current=None):
    """The funder_upload rows tonight: the newest upload's rows where it loads, else the rows loaded now (a funder with no
    upload in the mirror keeps its rows: a grant leaves only through a newer upload)."""
    current = current or f"(SELECT * FROM {t['raw']} WHERE provenance='funder_upload')"
    nn = lambda col: f"nullif(trim(CAST(u.{col} AS STRING)),'')"
    given, family, orcid = nn('lead_investigator_given_name'), nn('lead_investigator_family_name'), nn('lead_investigator_orcid')
    lead = (f"CASE WHEN coalesce({given},{family},{orcid},{nn('institution_name')},"
            f"{nn('institution_ror')}) IS NOT NULL THEN named_struct('given_name',{given},'family_name',{family},"
            f"'orcid',{orcid},'role_start',CAST(NULL AS DATE),'affiliation',CASE WHEN coalesce({nn('institution_name')},"
            f"{nn('institution_ror')}) IS NOT NULL THEN named_struct('name',{nn('institution_name')},'country',CAST(NULL AS STRING),"
            f"'ids',CASE WHEN {nn('institution_ror')} IS NOT NULL THEN array(named_struct('id',{nn('institution_ror')},'type','ROR',"
            f"'asserted_by','funder')) END) END) END")
    return f"""WITH load AS (SELECT upload_id,funder_id FROM {decisions} WHERE status='loaded'),
      up AS (SELECT u.*,l.funder_id canon,row_number() OVER (PARTITION BY u.upload_id,lower(trim(u.funder_award_id)) ORDER BY u.row_number) dup
        FROM {t['upload']} u JOIN load l ON l.upload_id=u.upload_id WHERE coalesce(trim(u.funder_award_id),'')<>''),
      new_rows AS (SELECT {RAW_ID.format(f='u.canon', n='u.funder_award_id')} id,{nn('title')} display_name,{nn('description')} description,
          u.canon funder_id,trim(u.funder_award_id) funder_award_id,try_cast(u.amount AS DOUBLE) amount,upper({nn('currency')}) currency,
          named_struct('id',concat('https://openalex.org/F',CAST(u.canon AS STRING)),'display_name',f.display_name,'ror_id',f.ror_id,'doi',f.doi) funder,
          {nn('funding_type')} funding_type,{nn('funder_scheme')} funder_scheme,'funder_upload' provenance,
          try_cast(u.start_date AS DATE) start_date,try_cast(u.end_date AS DATE) end_date,
          CAST(year(try_cast(u.start_date AS DATE)) AS BIGINT) start_year,CAST(year(try_cast(u.end_date AS DATE)) AS BIGINT) end_year,
          {lead} lead_investigator,CAST(NULL AS {PERSON}) co_lead_investigator,CAST(NULL AS ARRAY<{PERSON}>) investigators,
          {nn('landing_page_url')} landing_page_url,{nn('doi')} doi,
          concat('https://api.openalex.org/works?filter=awards.id:G',CAST({RAW_ID.format(f='u.canon', n='u.funder_award_id')} AS STRING)) works_api_url,
          CAST(u.upload_agreed_at AS TIMESTAMP) created_date,CAST(u.upload_agreed_at AS TIMESTAMP) updated_date,3 priority
        FROM up u JOIN {t['funders']} f ON f.funder_id=u.canon WHERE u.dup=1)
      SELECT * FROM new_rows
      UNION ALL SELECT c.* FROM {current} c WHERE c.funder_id NOT IN (SELECT funder_id FROM load)"""
