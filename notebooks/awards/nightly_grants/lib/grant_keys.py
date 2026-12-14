"""One grant is one award, keyed by (funder family, scope, number), declared once per loader (award identity, oxjob #2485).

A record is what one source row loaded, keyed on the exact string that source wrote; it never changes, so no G id, alias,
curation or recipient row is orphaned. A grant is what the funder keeps unique: (funder family, scope, number). Both are
declared in two reviewed files beside owners/source_owners.csv, read here and nowhere else (the Nightly fold, the matcher and
the one check at record creation all read these rows):

- identity/funder_families.csv, one row per member funder, by OpenAlex id (never a registry id: #2373). A funder not listed is
  a family of its own with every default. Family-level cells sit on the family's head row only:
    normalizer   how a number becomes the grant key: generic (the default; today's nk: a-z0-9), script (letters of any script
                 and digits), keep:<chars> (generic, but the listed separators stay), boundary (one '-' wherever a separator
                 stood, so IUT2-22 is not IUT22-2);
    cite_form    how papers' numbers are compared (default: the normalizer);
    grammar      where the family's number format already lives, never a copy of it: sharp (identity/udf_award_norm_key's
                 registry side; the default for a head in identity/sharp_funders.json), dir:<folder> (grammar as data under
                 nightly_grants/, in the FWF kit's shape), rule:<name> (a funder_twin.FUNDER_RULES entry);
    on_mismatch  what the one check at record creation does with a number of the family that fails its grammar: keep (the
                 default: a drafted grammar drops nothing), drop (not a grant number of this funder), hold (kept, not folded,
                 not offered to the PDF tagger).
- identity/grant_keys.csv, one row per loader (the provenance it writes):
    unit         the field that names one grant: blank = funder_award_id; before:<sep> = the number up to the first sep;
    scope        what the funder keeps the unit unique within: blank = the family; field:<payload field>;
    projection   how the survivor shows a grant of several records: elect (the default: the best record, as today);
                 instalments (amounts summed, dates spanned) and parts are declared, not yet built: a fold=1 row on an
                 unbuilt projection waits (folding() leaves it out) until its projection is in PROJECTIONS_BUILT;
    unique_query, unique_date, held_keys   the measurement that the unit is unique within the scope (blank query =
                 unique_sql() below); held_keys = keys whose records the proof below can't fold, at that date (titles differ,
                 or the one title they share is carried by other keys too and their dates and amount differ);
    fold         1 = the loader's records that share a grant key fold by rule every night; 0 = declared, not folded;
    source_note  why.

The rule (config grant_keys.fold, off unless set; unset, every statement renders as before). Every night, the ACTIVE direct
records of loaders declared fold=1 that share a grant key fold into one survivor, by rule, with one proof, and the survivor
keeps every link: the loser's id becomes a redirect (retirement_sources GRANT_KEY_FOLD), its observations, and so its recipient
rows and aliases (keyed by STAGING triple), resolve to the survivor. On the fold night the survivor shows its own record; from
the next night the loser's observations bind to it too and the election picks among them as for any grant of several records
(rank, then the newest updated_date): both have one rank, so from the second night on the survivor may show the loser's record.
  Survivor, one tie-break for every fold: best rank (award_source_rank), most served links, earliest start, smallest id.
  Proof, always (also for loaders measured unique): at least one of the same DOI; the same distinctive title (letters and
  digits of any script, 12+, carried by no other grant key of the family: a programme title such as USDA's "Rural Housing
  Preservation Grants", on 312 keys, proves nothing); the same start, end and amount (>0), unless the two carry different
  titles; the same recipient institution with overlapping dates, when one of the two has no title at all (two titles that
  differ name two grants, short ones too: on 10 Dec NAFOSTED listed two crop projects at one institute as NVQG.2023/ĐT.13 and
  NVQG-2023/ĐT.13). Two different DOIs name two grants, whatever else agrees. Partners, held whatever else agrees: two
  different lead investigators (letters and digits of the full name), or two recipient institutions with none in common when
  the two don't name one investigator. One joint project lists each partner as its own award under one number and title
  (blind k1c, 11 Dec: FWO, NCBR, VLAIO, NAFOSTED); they wait for the parts projection. An investigator never proves a fold.
  Where neither record names anyone, the proof above decides alone. A key needs 4+ characters with a digit, so placeholder
  numbers never pair, and is never a slug of its own record's title (Mitacs: 'project-coordinator-2').
  A pair that fails is HELD: not retired tonight, counted by reason, proved again the next night (HELD_REASONS).
  GRANT_KEY_HELD_FUSE stops the run above max(100, 1% of the candidates) plus the folding loaders' measured baseline (the
  sum of their held_keys: keys measured as held by design): beyond it is a broken input, not drift.
  GRANT_KEY_FOLD_FUSE stops it above config grant_keys.fold_fuse pairs (a bug, not a size).
  Recipient rows need no step here: they resolve by STAGING triple through the redirect to the survivor and are
  de-duplicated per award (award_recipients, award_recipient_orgs; RECIPIENT_NO_LOSS counts every raw row).
No lock, no exception list, no per-record rows, no new fold class: a new case is a row in grant_keys.csv. Never across
families by number, and a pair needs one funder tonight (RETIREMENT_SAME_FUNDER).
"""
import csv
import json
import re
from pathlib import Path

from stable_award_ids import literal, norm_doi_sql

PACKAGE = Path(__file__).resolve().parents[1]          # nightly_grants/
FAMILIES_CSV = "identity/funder_families.csv"
SOURCES_CSV = "identity/grant_keys.csv"
SHARP_JSON = "identity/sharp_funders.json"
FAMILY_COLUMNS = ["family", "funder_id", "role", "normalizer", "cite_form", "grammar", "on_mismatch", "source"]
SOURCE_COLUMNS = ["source", "unit", "scope", "projection", "unique_query", "unique_date", "held_keys", "fold", "source_note"]
HEAD_ONLY = ("normalizer", "cite_form", "grammar", "on_mismatch")
ON_MISMATCH = ("keep", "drop", "hold")
PROJECTIONS = ("elect", "instalments", "parts")
PROJECTIONS_BUILT = ("", "elect")                      # instalment sources wait for the summing projection (K2)
FOLD_SOURCE = "GRANT_KEY_FOLD"                         # retirement_sources.source
FOLD_FUSE = 10_000                                     # K1 ~4K pairs; config grant_keys.fold_fuse overrides (a bug, not a size)
HELD_REASONS = ("NO_AGREEMENT", "PARTNERS", "MANY_KEYS", "FUNDER", "TARGET_RETIRING", "LOSER_RETIRING", "LOSER_IS_TARGET",
                "MANIFEST_TARGET")
MIN_TITLE = 12                                         # letters and digits of any script
MIN_ORG = 6
MIN_LEAD = 3                                           # a lead investigator's name, letters and digits
SLUG_LETTERS = 8                                       # a number whose 8+ letters run inside its own title is spelled from it
ACCENTED, PLAIN = "áàâäãåéèêëíìîïóòôöõúùûüçñýÿ", "aaaaaaeeeeiiiiooooouuuucnyy"   # how a slug spells a Latin title


# --- the two files -----------------------------------------------------------------------------------------------------------

def _rows(path, columns):
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != columns:
            raise ValueError(f"{path.name}: columns {reader.fieldnames}, expected {columns}")
        return [{k: (v or "").strip() for k, v in row.items()} for row in reader]


def _root(package_root):
    return Path(package_root) if package_root else PACKAGE


def normalizer_ok(value):
    return value in ("", "generic", "script", "boundary") or bool(re.fullmatch(r"keep:[^A-Za-z0-9\s',\\]+", value))


def grammar_ok(value, root=None):
    if value in ("", "sharp") or re.fullmatch(r"rule:[a-z][a-z0-9_]*", value):
        return True
    found = re.fullmatch(r"dir:([a-z][a-z0-9_]*)", value)
    return bool(found) and (root is None or (root / found.group(1)).is_dir())


def families(package_root=None):
    """The rows of identity/funder_families.csv, checked: one family per funder, one head per family, family-level cells on
    the head row only, known values, a dir: grammar that exists. Raises ValueError on a file the rule cannot mean."""
    root = _root(package_root)
    rows = _rows(root / FAMILIES_CSV, FAMILY_COLUMNS)
    seen, heads = set(), {}
    for i, row in enumerate(rows, 2):
        where = f"{FAMILIES_CSV} line {i}"
        if not re.fullmatch(r"[a-z][a-z0-9_]*", row["family"]):
            raise ValueError(f"{where}: family {row['family']!r} is not a slug")
        if not re.fullmatch(r"[1-9][0-9]*", row["funder_id"]):
            raise ValueError(f"{where}: funder_id {row['funder_id']!r} is not an OpenAlex funder id (digits)")
        if row["funder_id"] in seen:
            raise ValueError(f"{where}: funder {row['funder_id']} is in two rows")
        seen.add(row["funder_id"])
        if row["role"] not in ("head", "member"):
            raise ValueError(f"{where}: role {row['role']!r}: head or member")
        if row["role"] == "head":
            if row["family"] in heads:
                raise ValueError(f"{where}: family {row['family']} has two heads")
            heads[row["family"]] = row
        elif any(row[k] for k in HEAD_ONLY):
            raise ValueError(f"{where}: {', '.join(HEAD_ONLY)} go on the family's head row only")
        if not normalizer_ok(row["normalizer"]) or not normalizer_ok(row["cite_form"]):
            raise ValueError(f"{where}: unknown normalizer or cite_form")
        if not grammar_ok(row["grammar"], root):
            raise ValueError(f"{where}: grammar {row['grammar']!r}: sharp, rule:<name> or dir:<an existing folder>")
        if row["on_mismatch"] not in ("",) + ON_MISMATCH:
            raise ValueError(f"{where}: on_mismatch {row['on_mismatch']!r}: keep, drop or hold")
        if not row["source"]:
            raise ValueError(f"{where}: say where the row comes from")
    for fam in sorted({r["family"] for r in rows} - set(heads)):
        raise ValueError(f"{FAMILIES_CSV}: family {fam} has no head row")
    return rows


def family_members(family, package_root=None):
    """A family's funder ids, in file order."""
    return tuple(int(r["funder_id"]) for r in families(package_root) if r["family"] == family)


def sharp_funders(package_root=None):
    with open(_root(package_root) / SHARP_JSON, encoding="utf-8") as f:
        return {int(x) for x in json.load(f)["sharp_funders"]}


def family_of(funder_id, package_root=None):
    """What the one check at record creation reads for a funder: {family, head, normalizer, cite_form, grammar,
    grammar_funder, on_mismatch}, every default filled in. A funder not listed is its own family (slug f<id>). A blank grammar
    is `sharp` when the funder itself, or else its family's head, is in identity/sharp_funders.json; grammar_funder names whose
    side of udf_award_norm_key that is (a member keeps its own: ONR's N-numbers are not DoD's)."""
    rows = families(package_root)
    funder_id = int(funder_id)
    mine = next((r for r in rows if int(r["funder_id"]) == funder_id), None)
    head = next((r for r in rows if mine and r["family"] == mine["family"] and r["role"] == "head"), None) or {}
    head_id = int(head["funder_id"]) if head else funder_id
    normalizer = head.get("normalizer") or "generic"
    sharp = sharp_funders(package_root)
    grammar_funder = funder_id if funder_id in sharp else head_id
    grammar = head.get("grammar") or ("sharp" if grammar_funder in sharp else "")
    return {"family": mine["family"] if mine else f"f{funder_id}", "head": head_id, "normalizer": normalizer,
            "cite_form": head.get("cite_form") or normalizer, "grammar": grammar,
            "grammar_funder": grammar_funder if grammar == "sharp" else None, "on_mismatch": head.get("on_mismatch") or "keep"}


def folding(package_root=None):
    """The loaders that fold tonight: fold=1 and a built projection. A record of an instalment source (USAspending files each
    spelling of a FAIN as its own award) holds only the amounts and dates filed under it, so electing one record would serve
    part of the grant; those sources wait for the summing projection."""
    return [s for s in sources(package_root) if s["fold"] == "1" and s["projection"] in PROJECTIONS_BUILT]


def sources(package_root=None):
    """The rows of identity/grant_keys.csv, checked. A loader declares fold=1 only with its uniqueness measured (a date and a
    count); it folds once its projection is built (folding())."""
    rows = _rows(_root(package_root) / SOURCES_CSV, SOURCE_COLUMNS)
    seen = set()
    for i, row in enumerate(rows, 2):
        where = f"{SOURCES_CSV} line {i}"
        if not re.fullmatch(r"[a-z][a-z0-9_]*", row["source"]) or row["source"] in seen:
            raise ValueError(f"{where}: source {row['source']!r} is not a loader name, or is listed twice")
        seen.add(row["source"])
        if row["unit"] and not re.fullmatch(r"before:[^A-Za-z0-9\s',\\]+", row["unit"]):
            raise ValueError(f"{where}: unit {row['unit']!r}: blank or before:<separator>")
        if row["scope"] and not re.fullmatch(r"field:[a-z][a-z0-9_]*", row["scope"]):
            raise ValueError(f"{where}: scope {row['scope']!r}: blank or field:<payload field>")
        if row["projection"] not in ("",) + PROJECTIONS:
            raise ValueError(f"{where}: projection {row['projection']!r}")
        if row["fold"] not in ("0", "1"):
            raise ValueError(f"{where}: fold is 0 or 1")
        if row["unique_date"] and not re.fullmatch(r"20[0-9]{2}-[01][0-9]-[0-3][0-9]", row["unique_date"]):
            raise ValueError(f"{where}: unique_date {row['unique_date']!r} is not a date")
        if row["held_keys"] and not row["held_keys"].isdigit():
            raise ValueError(f"{where}: held_keys {row['held_keys']!r}")
        if row["fold"] == "1" and not (row["unique_date"] and row["held_keys"]):
            raise ValueError(f"{where}: a loader folds by rule only once its uniqueness is measured (unique_date, held_keys)")
        if not row["source_note"]:
            raise ValueError(f"{where}: say why (source_note)")
    return rows


# --- keys as SQL -------------------------------------------------------------------------------------------------------------

def key_sql(normalizer, expr):
    """The grant key of `expr` (a number) under a family normalizer. generic is stable_award_ids.generic_sql's character rule."""
    if normalizer in ("", "generic"):
        return f"regexp_replace(lower({expr}),'[^a-z0-9]','')"
    if normalizer == "script":
        return f"lower(regexp_replace({expr},'[^\\\\p{{L}}\\\\p{{N}}]',''))"
    if normalizer == "boundary":
        return f"regexp_replace(regexp_replace(lower({expr}),'[^a-z0-9]+','-'),'^-+|-+$','')"
    if normalizer.startswith("keep:"):
        kept = "".join("\\\\" + ch for ch in normalizer[len("keep:"):])
        return f"regexp_replace(lower({expr}),'[^a-z0-9{kept}]','')"
    raise ValueError(f"normalizer {normalizer!r}")


def unit_sql(unit, expr):
    return expr if not unit else f"substring_index({expr},{literal(unit[len('before:'):])},1)"


def scope_sql(scope, payload):
    return "''" if not scope else f"coalesce(CAST({payload}.{scope[len('field:'):]} AS STRING),'')"


def text_key_sql(expr):
    """Letters and digits of any script, lower-cased: the title and institution form of the proof."""
    return f"lower(regexp_replace(coalesce({expr},''),'[^\\\\p{{L}}\\\\p{{N}}]',''))"


def slug_sql(key, title):
    """True when a generic key is spelled from its record's title (Mitacs: 'project-coordinator-2' for 'Project Coordinator'):
    its 8+ Latin letters run inside the title's, accents dropped. Such a "number" names a title, not a grant: no grant key."""
    letters = f"regexp_replace({key},'[^a-z]','')"
    return (f"(length({letters})>={SLUG_LETTERS} AND "
            f"instr(regexp_replace(translate(lower(coalesce({title},'')),'{ACCENTED}','{PLAIN}'),'[^a-z]',''),{letters})>0)")


def unique_sql(source, awards="openalex.awards.openalex_awards"):
    """The uniqueness measurement for a loader (grant_keys.csv unique_date / held_keys, read-only): among its served records, the
    generic keys held by 2+ records, and how many of those the proof can't fold (served fields stand in for tonight's: the lead
    investigator, and the lead's affiliation with the served recipients for institutions)."""
    t, k = text_key_sql("display_name"), key_sql("", "funder_award_id")
    lead = text_key_sql("concat_ws(' ',lead_investigator.given_name,lead_investigator.family_name)")
    org, rorg = text_key_sql("lead_investigator.affiliation.name"), text_key_sql("o.display_name")
    return f"""WITH a0 AS (SELECT id,funder_id,{k} k,display_name,{t} t,{norm_doi_sql('doi')} d,start_date,end_date,amount,
          CASE WHEN length({lead})>={MIN_LEAD} THEN {lead} ELSE '' END l,
          filter(array_distinct(concat(array({org}),coalesce(transform(recipients,o -> {rorg}),array()))),o -> length(o)>={MIN_ORG}) os
        FROM {awards} WHERE provenance={literal(source)}),
      a AS (SELECT * FROM a0 WHERE NOT {slug_sql('k', 'display_name')}),
      tk AS (SELECT funder_id,t,count(DISTINCT k) keys FROM a WHERE length(t)>={MIN_TITLE} GROUP BY 1,2),
      p AS (SELECT x.funder_id,x.k,coalesce(NOT (x.d IS NOT NULL AND y.d IS NOT NULL AND x.d<>y.d)
          AND NOT (x.l<>'' AND y.l<>'' AND x.l<>y.l)
          AND NOT (size(x.os)>0 AND size(y.os)>0 AND NOT arrays_overlap(x.os,y.os) AND NOT (x.l<>'' AND x.l=y.l))
          AND (x.d=y.d OR (x.t=y.t AND tk.keys=1) OR (x.start_date=y.start_date AND x.end_date=y.end_date AND x.amount=y.amount
            AND x.amount>0 AND NOT (x.t<>'' AND y.t<>'' AND x.t<>y.t))),false) folds
        FROM a x JOIN a y ON x.funder_id=y.funder_id AND x.k=y.k AND x.id<y.id LEFT JOIN tk ON tk.funder_id=x.funder_id AND tk.t=x.t
        WHERE length(x.k)>=4 AND x.k RLIKE '[0-9]')
      SELECT {literal(source)} source,count(DISTINCT funder_id,k) keys,count(DISTINCT CASE WHEN NOT folds THEN concat(funder_id,':',k) END) held_keys FROM p"""

# --- the nightly fold --------------------------------------------------------------------------------------------------------

def cfg(c):
    return c.config.get("grant_keys") or {}


def on(c):
    return bool(cfg(c).get("fold"))


def _values(rows, cols):
    body = ",".join("(" + ",".join(str(v) if isinstance(v, int) else literal(v) for v in row) + ")" for row in rows)
    return f"(SELECT * FROM VALUES {body} AS t({','.join(cols)}))"


def fold(c, manifest, twins, curated=None):
    """Tonight's (old_id, canonical_id) pairs of the rule fold, or None when config grant_keys.fold is unset or no loader is
    declared fold=1 (nothing rendered). Called by build_awards.plan() after the shell rule, the manifest, the DOI twins and
    the curated merges: a pair that touches one of their retirements is held. manifest: retirements_manifest exists."""
    if not on(c):
        return None
    root = c.config.get("package_root")
    fams = families(root)
    folding_now = folding(root)
    if not folding_now:
        return None
    r = c.r
    heads = {f["family"]: f for f in fams if f["role"] == "head"}
    members = _values([(int(f["funder_id"]), f["family"]) for f in fams], ("funder_id", "family"))
    src = "coalesce(b.payload.provenance,b.family)"
    unit = f"CASE {src} " + " ".join(f"WHEN {literal(s['source'])} THEN {unit_sql(s['unit'], 'b.award_key')}" for s in folding_now) + " END"
    scope = f"CASE {src} " + " ".join(f"WHEN {literal(s['source'])} THEN {scope_sql(s['scope'], 'b.payload')}" for s in folding_now) + " END"
    shaped = [(name, h["normalizer"]) for name, h in sorted(heads.items()) if h["normalizer"] not in ("", "generic")]
    key = ("CASE " + " ".join(f"WHEN o.family={literal(n)} THEN {key_sql(v, 'o.unit')}" for n, v in shaped)
           + f" ELSE {key_sql('', 'o.unit')} END") if shaped else key_sql("", "o.unit")
    names = ",".join(literal(s["source"]) for s in folding_now)
    # the declared loaders' direct observations, narrow (op16: the wide payload never travels through a join)
    c.artifact("gk_obs", f"""SELECT b.stable_id,{src} source,{unit} unit,{scope} scope,b.payload.display_name title
      FROM {r}bindings b WHERE b.is_direct AND {src} IN ({names})""")
    # op21: materialize observations x plan first, then one join on the family
    c.artifact("gk_obs_plan", f"""SELECT o.*,p.funder_id FROM {r}gk_obs o JOIN {r}ownership_plan p USING(stable_id)
      JOIN {r}entities_allocated e ON e.stable_id=o.stable_id AND e.status='ACTIVE' WHERE p.funder_id IS NOT NULL""")
    c.artifact("gk_keys", f"""WITH o AS (SELECT o.*,coalesce(m.family,concat('f',CAST(o.funder_id AS STRING))) family
        FROM {r}gk_obs_plan o LEFT JOIN {members} m ON m.funder_id=o.funder_id)
      SELECT DISTINCT stable_id,funder_id,family,scope,gk FROM (SELECT o.stable_id,o.funder_id,o.family,o.scope,{key} gk,o.title FROM o)
      WHERE length(gk)>=4 AND gk RLIKE '[0-9]' AND NOT {slug_sql('gk', 'title')}""")
    c.artifact("gk_groups", f"""SELECT family,scope,gk,count(DISTINCT stable_id) records FROM {r}gk_keys
      GROUP BY family,scope,gk HAVING count(DISTINCT stable_id)>1""")
    c.artifact("gk_members", f"SELECT DISTINCT k.stable_id,k.funder_id,k.family,k.scope,k.gk FROM {r}gk_keys k JOIN {r}gk_groups g USING(family,scope,gk)")
    c.artifact("gk_many", f"""SELECT stable_id FROM {r}gk_members GROUP BY stable_id
      HAVING count(DISTINCT to_json(named_struct('f',family,'s',scope,'k',gk)))>1""")
    # what a record shows for the tie-break and the proof: every direct observation of the record, not only the loader's
    ndoi = norm_doi_sql("b.payload.doi")
    title, org = text_key_sql("b.payload.display_name"), text_key_sql("b.payload.lead_investigator.affiliation.name")
    lead = text_key_sql("concat_ws(' ',b.payload.lead_investigator.given_name,b.payload.lead_investigator.family_name)")
    c.artifact("gk_evidence", f"""SELECT b.stable_id,min(b.source_rank) best_rank,
        min(coalesce(b.payload.start_date,CASE WHEN b.payload.start_year BETWEEN 1900 AND 2100
          THEN make_date(CAST(b.payload.start_year AS INT),1,1) END)) start_date,
        max(coalesce(b.payload.end_date,CASE WHEN b.payload.end_year BETWEEN 1900 AND 2100
          THEN make_date(CAST(b.payload.end_year AS INT),12,31) END,b.payload.start_date)) end_date,
        collect_set({ndoi}) dois,collect_set(CASE WHEN length({title})>={MIN_TITLE} THEN {title} END) titles,
        coalesce(bool_or(length({title})>0),false) has_title,collect_set(nullif({title},'')) any_titles,
        collect_set(CASE WHEN b.payload.amount>0 THEN b.payload.amount END) amounts,
        collect_set(CASE WHEN length({org})>={MIN_ORG} THEN {org} END) orgs,
        collect_set(CASE WHEN length({lead})>={MIN_LEAD} THEN {lead} END) leads
      FROM {r}bindings b WHERE b.is_direct AND b.stable_id IN (SELECT stable_id FROM {r}gk_members) GROUP BY b.stable_id""")
    # a title is distinctive when no other grant key of the family carries it (over every keyed record, not only the groups)
    c.artifact("gk_title_keys", f"""SELECT family,title,count(DISTINCT gk) keys FROM (SELECT DISTINCT k.family,k.gk,{title} title
        FROM {r}gk_keys k JOIN {r}bindings b ON b.stable_id=k.stable_id WHERE b.is_direct AND length({title})>={MIN_TITLE})
      GROUP BY family,title""")
    c.artifact("gk_distinct_titles", f"""SELECT m.stable_id,collect_set(e.title) titles
      FROM (SELECT DISTINCT stable_id,family FROM {r}gk_members) m JOIN (SELECT stable_id,explode(titles) title FROM {r}gk_evidence) e
        USING(stable_id) JOIN {r}gk_title_keys t ON t.family=m.family AND t.title=e.title AND t.keys=1 GROUP BY m.stable_id""")
    orgs = f"SELECT stable_id,explode(orgs) org FROM {r}gk_evidence"
    if c.has_extra("award_recipients_raw"):   # recipient rows are keyed by STAGING triple: tonight's bindings name their record
        xorg = f"coalesce(lower(x.ror),{text_key_sql('x.name')})"
        orgs += f""" UNION SELECT b.stable_id,{xorg} org FROM award_recipients_raw_v x
          JOIN {r}bindings b ON b.staging_id=x.staging_id AND b.source_funder_id<=>x.funder_id AND b.award_key<=>x.award_key
          WHERE x.kind='organisation' AND b.is_direct AND b.stable_id IN (SELECT stable_id FROM {r}gk_members)
            AND length({xorg})>={MIN_ORG}"""
    c.artifact("gk_orgs", f"SELECT DISTINCT * FROM ({orgs}) WHERE org IS NOT NULL")
    live = c.outputs["work_awards"]
    c.artifact("gk_links", f"""SELECT CAST(regexp_extract(w.award.id,'([0-9]+)$',1) AS BIGINT) stable_id,count(DISTINCT w.work_id) links
      FROM {live} w WHERE w.award.id IN (SELECT concat('https://openalex.org/G',stable_id) FROM {r}gk_members) GROUP BY 1""")
    c.artifact("gk_ranked", f"""SELECT m.family,m.scope,m.gk,m.stable_id,e.best_rank,coalesce(l.links,0) links,e.start_date,
        row_number() OVER (PARTITION BY m.family,m.scope,m.gk ORDER BY e.best_rank,coalesce(l.links,0) DESC,
          e.start_date NULLS LAST,m.stable_id) pos
      FROM {r}gk_members m JOIN {r}gk_evidence e USING(stable_id) LEFT JOIN {r}gk_links l USING(stable_id)""")
    c.artifact("gk_candidates", f"""SELECT l.stable_id loser_id,t.stable_id target_id,l.family,l.scope,l.gk FROM {r}gk_ranked l
      JOIN {r}gk_ranked t ON t.family=l.family AND t.scope=l.scope AND t.gk=l.gk AND t.pos=1 WHERE l.pos>1""")
    c.artifact("gk_agree", f"""SELECT x.loser_id,x.target_id,
        arrays_overlap(a.dois,b.dois) same_doi,(size(a.dois)>0 AND size(b.dois)>0 AND NOT arrays_overlap(a.dois,b.dois)) two_dois,
        arrays_overlap(da.titles,db.titles) same_title,
        (a.start_date=b.start_date AND a.end_date=b.end_date AND arrays_overlap(a.amounts,b.amounts)
          AND NOT (size(a.any_titles)>0 AND size(b.any_titles)>0 AND NOT arrays_overlap(a.any_titles,b.any_titles))) same_facts,
        (EXISTS (SELECT 1 FROM {r}gk_orgs oa JOIN {r}gk_orgs ob ON ob.org=oa.org WHERE oa.stable_id=x.loser_id AND ob.stable_id=x.target_id)
          AND a.start_date<=coalesce(b.end_date,b.start_date) AND b.start_date<=coalesce(a.end_date,a.start_date)
          AND NOT (a.has_title AND b.has_title)) same_org_dates,
        (size(a.leads)>0 AND size(b.leads)>0 AND NOT arrays_overlap(a.leads,b.leads)) two_leads,
        (EXISTS (SELECT 1 FROM {r}gk_orgs oa WHERE oa.stable_id=x.loser_id) AND EXISTS (SELECT 1 FROM {r}gk_orgs ob WHERE ob.stable_id=x.target_id)
          AND NOT arrays_overlap(a.leads,b.leads) AND NOT EXISTS (SELECT 1 FROM {r}gk_orgs oa JOIN {r}gk_orgs ob ON ob.org=oa.org WHERE oa.stable_id=x.loser_id AND ob.stable_id=x.target_id)) two_orgs
      FROM {r}gk_candidates x JOIN {r}gk_evidence a ON a.stable_id=x.loser_id JOIN {r}gk_evidence b ON b.stable_id=x.target_id
      LEFT JOIN {r}gk_distinct_titles da ON da.stable_id=x.loser_id LEFT JOIN {r}gk_distinct_titles db ON db.stable_id=x.target_id""")
    retiring = [f"SELECT old_id,canonical_id FROM {r}retirements_rule", f"SELECT old_id,canonical_id FROM {twins}"]
    if manifest:
        retiring.append(f"SELECT old_id,canonical_id FROM {r}retirements_manifest")
    if curated:
        retiring.append(f"SELECT old_id,canonical_id FROM {curated}")
    c.artifact("gk_held", f"""WITH x AS (SELECT loser_id,target_id FROM {r}gk_candidates), t AS ({' UNION ALL '.join(retiring)})
      SELECT DISTINCT loser_id,reason FROM (
        SELECT g.loser_id,'NO_AGREEMENT' reason FROM {r}gk_agree g
          WHERE NOT (coalesce(g.same_doi,false) OR coalesce(g.same_title,false) OR coalesce(g.same_facts,false)
            OR coalesce(g.same_org_dates,false)) OR coalesce(g.two_dois,false)
        UNION ALL SELECT g.loser_id,'PARTNERS' FROM {r}gk_agree g WHERE coalesce(g.two_leads,false) OR coalesce(g.two_orgs,false)
        UNION ALL SELECT x.loser_id,'MANY_KEYS' FROM x JOIN {r}gk_many m ON m.stable_id IN (x.loser_id,x.target_id)
        UNION ALL SELECT x.loser_id,'FUNDER' FROM x JOIN {r}ownership_plan a ON a.stable_id=x.loser_id
          JOIN {r}ownership_plan b ON b.stable_id=x.target_id WHERE NOT (a.funder_id<=>b.funder_id)
        UNION ALL SELECT x.loser_id,'TARGET_RETIRING' FROM x JOIN t ON t.old_id=x.target_id
        UNION ALL SELECT x.loser_id,'LOSER_RETIRING' FROM x JOIN t ON t.old_id=x.loser_id
        UNION ALL SELECT x.loser_id,'LOSER_IS_TARGET' FROM x JOIN t ON t.canonical_id=x.loser_id
        {"UNION ALL SELECT x.loser_id,'MANIFEST_TARGET' FROM x JOIN migration_manifest_v m ON m.target_id=x.loser_id" if manifest else ""})""")
    pairs = c.artifact("gk_pairs", f"""SELECT DISTINCT x.loser_id old_id,x.target_id canonical_id FROM {r}gk_candidates x
      LEFT ANTI JOIN {r}gk_held h ON h.loser_id=x.loser_id""")
    n = c.count("grant_key_candidates", r + "gk_candidates")
    c.count("grant_key_pairs", pairs)
    c.count("grant_key_groups", r + "gk_groups")
    c.count("grant_key_held", f"(SELECT DISTINCT loser_id FROM {r}gk_held) h")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}gk_held GROUP BY 1").collect():
        c.counts["grant_key_held_" + row.reason.lower()] = int(row.n)
    baseline = sum(int(s["held_keys"] or 0) for s in folding_now)   # keys measured as held by design
    c.counts["grant_key_held_baseline"] = baseline
    c.zero("GRANT_KEY_HELD_FUSE", f"SELECT count(DISTINCT loser_id) n FROM {r}gk_held HAVING n>greatest(100,0.01*{int(n or 0)})+{baseline}")
    c.zero("GRANT_KEY_FOLD_FUSE", f"SELECT count(*) n FROM {pairs} HAVING n>{int(cfg(c).get('fold_fuse', FOLD_FUSE))}")
    return pairs


def link_conservation(c):
    """Link gates for tonight's grant-key folds, as the DOI twins' (registry_twin._conserve, not strict: a rule that runs every
    night): no candidate link on a loser; every link a loser had that tonight's producers still make lands on its survivor;
    every link the survivor had stays."""
    if not on(c) or not c.counts.get("grant_key_pairs"):
        return
    import award_relations
    import list_legs
    import registry_twin
    r = c.r
    live = c.outputs["work_awards"]
    c.artifact("gk_links_before", award_relations.to_top(c, f"""SELECT DISTINCT coalesce(sv.survivor_work_id,w.work_id) work_id,w.award.id award_id
      FROM {live} w LEFT JOIN {r}work_survivors sv ON sv.loser_work_id=w.work_id
      EXCEPT SELECT * FROM {list_legs.dropped_curation_pairs(c)}""", url="award_id"))
    c.artifact("gk_candidate_edges", f"SELECT DISTINCT work_id,award.id award_id FROM {r}work_awards_candidate")
    c.artifact("gk_applied", award_relations.to_top(c, f"""SELECT DISTINCT old_id loser_id,canonical_id target_id FROM {r}retirement_sources
      WHERE source={literal(FOLD_SOURCE)}""", "target_id"))
    registry_twin._conserve(c, "gk", "GRANT_KEY_FOLD", strict=False, before="gk_links_before", edges="gk_candidate_edges")
