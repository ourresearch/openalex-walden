"""NIH_PROJECT_YEAR_FOLD: fiscal-year / type-prefixed / spelling records of one NIH project retire into one project record.

Kyle 09-24: one grant per NIH project (activity + institute + serial, e.g. R01HL123456); the number shown is the form most papers
cite. Funder ruling (a), 09-28: the project keeps its institute funder; retirements may cross funders inside the NIH family.
The pairs come from the retirement list (extra input `migration_manifest`, one row per loser), including daily first listings
and later years. Before listing, only the lowest eligible feed ID shows the core, with its year searchable as an alternate.
Everything that is a judgement lives in that list's evidence_json and is re-checked, never re-decided, at night:
  {"core": "R01HL123456", "primary_award_id": "R01HL123456", "title_from": "5R01HL123456-07", "project_funder_id": <institute funder id, in NIH_FAMILY>}
This module adds what the class needs on top of the generic merge step:
  - survivor funder pinned to the listed project_funder_id (the institute), else to its current funder;
  - number normalization for a survivor's records looked up under each record's own funder, not the pinned one;
  - a per-night proof (same parsed project number, both ends in the NIH family, survivor is a non-supplement year record of the
    project or, with none, its bare number);
  - the project projection: shown number, title/people from one chosen year, dates spanning all years, amount per switch.
When no NIH pair is in the list every function is a no-op and the build renders byte-identically.

EU_GRANT_FAMILY_FOLD (oxjob #690, design: that job's work/EU-FAMILY-FOLD-DESIGN.md), the second family class on the same hooks.
An EU grant agreement number (6 digits, or 101 + 6) is one numbering space across every EU programme. The registries (feeds `erc`,
`cordis`) file a grant under one programme funder; papers, DataCite and Europe PMC name the same number under another EU funder
name (ERC vs H2020 ERC, EC vs H2020 FP ...), and same-funder shell retirement never joins those copies. A listed paper-side copy
retires into the one registry record of its number: {"number": "101002724", "registry": "erc"}. The survivor keeps its own
funder (the registry's; no project_funder_id) and its registry row (the copies have no direct observation, so they never win
the election); the pin, the exemptions, the own-funder lookups and link conservation are shared with the NIH class; the proof
(_eu_filter) and the published-row checks are its own. With no EU pair listed every statement renders exactly as before.
The nih_* artifact names are kept for both classes (survivors, own-funder lookups); EU-only artifacts are eu_*.
Sub-class B (oxjob #690 step 5; design: that job's sub-class B design note in work/): the EU registers a DOI for every grant agreement
(10.3030/<number>); Crossref's grant record of it is a direct grant-DOI record (rank 2, one NATIVE crossref_grant key) under a programme
funder, while CORDIS (rank 1) files the same grant under another EU funder and serves the same DOI. A B row carries the DOI:
{"number": "101000790", "registry": "cordis", "doi": "10.3030/101000790"}; it retires the grant-DOI record into the CORDIS record (the
funder's own data overwrites its grant DOI; the merged grant keeps every link). Its proof replaces the A
rows' paper-side-copy reasons (no direct, no NATIVE key) with B_*; with no B row listed every statement renders exactly as before.
"""
import json

import award_relations
import list_legs
from stable_award_ids import literal, norm_doi_sql

EU_CLASS = "EU_GRANT_FAMILY_FOLD"
# The 86 EU programme funders: openalex.funders.funders whose display_name matches EU_FAMILY_RLIKE (frozen 2026-11-23, the same
# family as the ERC call-code guard, notebooks/awards/tests/test_erc_call_code_guard.py). It holds the canonical ids of its three
# merged names (Horizon 2020 -> Horizon 2020 Framework Programme, Seventh Framework Programme twin, EIT). EU_FAMILY adds EU_BODIES,
# EU bodies outside those names whose grants carry EU grant agreement numbers (oxjob #2951).
EU_FAMILY_RLIKE = ("^(European Commission|European Research Council|Seventh Framework Programme|Horizon 2020( Framework Programme)?"
                   "|(FP7|H2020|HORIZON EUROPE) .+)$")
EU_PROGRAMME = (4320314745, 4320320300, 4320332999, 4320333065, 4320334322, 4320334678, 4320334960, 4320335254, 4320337662, 4320337663,
             4320337664, 4320337665, 4320337668, 4320337669, 4320337670, 4320337671, 4320337755, 4320337994, 4320337995, 4320337996,
             4320337998, 4320338014, 4320338015, 4320338016, 4320338017, 4320338018, 4320338019, 4320338020, 4320338335, 4320338336,
             4320338337, 4320338338, 4320338339, 4320338340, 4320338341, 4320338342, 4320338343, 4320338344, 4320338345, 4320338348,
             4320338349, 4320338350, 4320338351, 4320338352, 4320338353, 4320338357, 4320338358, 4320338359, 4320338360, 4320338361,
             4320338362, 4320338364, 4320338365, 4320338366, 4320338367, 4320338368, 4320338369, 4320338370, 4320338371, 4320338372,
             4320338373, 4320338374, 4320338375, 4320338376, 4320338377, 4320338438, 4320338439, 4320338440, 4320338441, 4320338442,
             4320338444, 4320338445, 4320338446, 4320338447, 4320338448, 4320338449, 4320338450, 4320338451, 4320338452, 4320338453,
             4320338475, 4320338476, 4320338477, 4320338480, 4320338481, 4320338482)
EU_BODIES = (4320326631,   # Innovative Medicines Initiative (joint undertaking; its grants are in CORDIS)
             4320327207,   # Electronic Components and Systems for European Leadership (joint undertaking)
             4320334323)   # Euratom Research and Training Programme
EU_FAMILY = tuple(sorted(EU_PROGRAMME + EU_BODIES))
EU_FAMILY_SQL = "(" + ",".join(str(f) for f in EU_FAMILY) + ")"
EU_NUMBER = "^([0-9]{6}|101[0-9]{6})$"   # an EU grant agreement number: FP7/H2020 6 digits, late H2020 and Horizon Europe 101 + 6
EU_REGISTRIES = ("erc", "cordis")
EU_HELD_REASONS = ("NUMBER", "NOT_IN_FAMILY", "TARGET_NOT_REGISTRY", "TARGET_NOT_UNIQUE", "LOSER_DIRECT", "LOSER_NATIVE",
                   "LOSER_IS_TARGET", "LOSER_RULE_RETIRING", "LOSER_RULE_TARGET", "TARGET_RETIRING", "NOT_BOUND", "NOT_ACTIVE")
EU_GRANT_DOI_PREFIX = "10.3030/"   # the EU's grant-agreement DOIs (Publications Office of the EU): 10.3030/<grant number>
EU_B_REGISTRY = "cordis"           # the registry that serves those DOIs
# sub-class B (a row with a doi) instead of LOSER_DIRECT and LOSER_NATIVE:
EU_B_HELD_REASONS = ("B_LOSER_KEYS", "B_LOSER_GRANT_DOI", "B_TARGET_DOI")

NIH_CLASS = "NIH_PROJECT_YEAR_FOLD"
NIH_FAMILY = (4320332161, 4320337611, 4320337356, 4320337376, 4320337472, 4320337358, 4320337593, 4320337375, 4320337355, 4320337362,
              4320337363, 4320337364, 4320337365, 4320337357, 4320337361, 4320337354, 4320337346, 4320337359, 4320337353, 4320337337,
              4320337330, 4320337352, 4320337347, 4320337534, 4320337372, 4320337351, 4320337374, 4320337350, 4320337338, 4320337348)
FAMILY_SQL = "(" + ",".join(str(f) for f in NIH_FAMILY) + ")"
# Project number parse, identical to the list builder (nih-port/build_sql.py, from the NIH lane's c02/c05): unicode dashes -> '-',
# whitespace dropped, upper-cased; strict form = optional type digit + activity(3) + institute(2) + serial(6), then '-' or end;
# otherwise the letters+digits-only form with the serial left-padded to 6 (spelling variants such as 'U01 DK63790').
NORM_SQL = "upper(regexp_replace(regexp_replace(trim({x}),'[\\\\x{{2010}}-\\\\x{{2015}}]','-'),'\\\\s',''))"
STRICT_SQL = "regexp_extract({n},'^[1-9]?([A-Z][A-Z0-9]{{2}}[A-Z]{{2}}[0-9]{{6}})($|-)',1)"
LOOSE_SQL = ("CASE WHEN regexp_replace({n},'[^A-Z0-9]','') RLIKE '^[1-9]?[A-Z][A-Z0-9]{{2}}[A-Z]{{2}}[0-9]{{1,6}}$' THEN concat("
             "regexp_extract(regexp_replace({n},'[^A-Z0-9]',''),'^[1-9]?([A-Z][A-Z0-9]{{2}}[A-Z]{{2}})[0-9]+$',1),"
             "lpad(regexp_extract(regexp_replace({n},'[^A-Z0-9]',''),'([0-9]+)$',1),6,'0')) END")
AMOUNT_POLICIES = ("null", "sum", "elected")        # Q2; default null; prod picks via config nih_fold.amount (Rohan 11-16: sum;
                                                    # 11-19: a sum only when every bound year has a cost, option B)
FY1985_START = "DATE'1984-10-01'"                  # NIH's first published fiscal year (ExPORTER and RePORTER) begins here


def began_in_data(start, data_from):
    """SQL: a grant that began before the source's data does has paid years no source shows, so it gets no total: a short total would
    look complete (Rohan 19 Nov 2026, option B). No start date holds nothing back. NIH here; grant_keys' loaders by their data_from."""
    return f"coalesce({start},{data_from})>={data_from}"
TITLE_POLICIES = ("chosen_year", "elected")         # Q5; default chosen_year (latest non-subproject, non-supplement year)


def norm(expr):
    return NORM_SQL.format(x=expr)


def core(expr):
    """Parsed project number of a grant number ('' when it does not parse)."""
    n = norm(expr)
    return f"coalesce(nullif({STRICT_SQL.format(n=n)},''),{LOOSE_SQL.format(n=n)},'')"


def multi(expr):
    """True when the text carries more than one project number (e.g. 'ZIAMH002786-15, ZIAMH002778-17'): never one project."""
    return (f"(size(regexp_extract_all(upper(regexp_replace({expr},'[^A-Za-z0-9]','')),"
            f"'([A-Z][0-9A-Z]{{2}}[A-Z]{{2}}[0-9]{{4,6}})',1))>1)")


IC_SERIAL_ONLY = "'^[A-Z]{2}[0-9]{5,6}$'"
EMBEDDED_NUMBER = "'([A-Z][0-9A-Z]{2}[A-Z]{2}[0-9]{4,6})'"
OTHER_IC_SERIAL = "'[A-Z]{2}[0-9]{4,6}'"


def ic_serial_names_core(expr, core_expr):
    """True when a number core() cannot read to core_expr still names that project: institute + serial alone ('CA148791',
    'HL-80682') or exactly one embedded project number ('NIH R35 GM143042', 'RO1 HL- 081823') and no other institute + serial
    beside it ('AI38022 R01-HL075822' names two grants; multi() misses it), whose institute + zero-padded serial (and activity
    code, letter O read as zero, when the text carries one) equal the core's. Rohan 11-02 (#1501, oxjob
    #1875 phase 2b, option (a)): core() stays a pure parse; that the institute + serial names only one ExPORTER project is
    checked separately (filter(): nih_exporter_ic_serial)."""
    an = f"upper(regexp_replace({expr},'[^A-Za-z0-9]',''))"
    emb = f"regexp_extract({an},{EMBEDDED_NUMBER},1)"
    return (f"(CASE WHEN {an} RLIKE {IC_SERIAL_ONLY} THEN concat(substr({an},1,2),lpad(substr({an},3),6,'0'))=substr({core_expr},4,8)"
            f" WHEN size(regexp_extract_all({an},{EMBEDDED_NUMBER},1))=1 AND NOT regexp_replace({an},{EMBEDDED_NUMBER},'') RLIKE {OTHER_IC_SERIAL}"
            f" THEN regexp_replace(substr({emb},1,3),'^([A-Z])O','$10')=substr({core_expr},1,3)"
            f" AND concat(substr({emb},4,2),lpad(substr({emb},6),6,'0'))=substr({core_expr},4,8) ELSE false END)")


def bare(expr):
    """True when the number is the project number itself: no fiscal-year suffix and no leading type digit."""
    n = norm(expr)
    return f"(NOT {n} RLIKE '[0-9]{{6}}-[0-9]{{2}}' AND NOT regexp_replace({n},'[^A-Z0-9]','') RLIKE '^[1-9]')"


def year_record(expr):
    """True when the number is one fiscal year of the project and not a supplement: [type digit]+project number+'-'+2-digit budget
    year, optionally amendments (A1...), never an S suffix."""
    n = norm(expr)
    return f"(regexp_replace({n},'[^A-Z0-9-]','') RLIKE '^[1-9]?[A-Z][A-Z0-9]{{2}}[A-Z]{{2}}[0-9]{{6}}-[0-9]{{2}}(A[0-9]+)*$')"


def _project_number(number, parsed):
    """Same admission rule before listing a year and before showing an unlisted award under its core."""
    return (f"{parsed}<>'' AND substr({parsed},1,3) NOT IN ('N01','N02','N43','N44')"
            f" AND NOT {multi(number)} AND NOT coalesce({number} RLIKE ':',false)"
            f" AND {one_number(f'trim({number})')}")  # an alternate must itself be a single searchable number


def _project_members(manifest, awards, transitions, entities=None):
    """Publication, append and its gate use the same unlisted members. Publication already has active rows
    with their original numbers. The append reads yesterday's display, so recover a hidden year from the
    active entity's key only if it parses to the same core."""
    numbers = "SELECT * FROM served"
    if entities:
        numbers = f"""SELECT a.id,a.funder_id,e.entity_kind,a.core,
          CASE WHEN a.funder_award_id=a.core AND {core('e.award_key')}=a.core THEN e.award_key
               ELSE a.funder_award_id END funder_award_id
        FROM served a JOIN {entities} e ON e.stable_id=a.id AND e.status='ACTIVE'"""
    return f"""WITH live AS (SELECT target_id,evidence_json,get_json_object(evidence_json,'$.core') core
        FROM {manifest} WHERE evidence_class={literal(NIH_CLASS)}),
      used AS (SELECT loser_id id FROM {manifest} UNION SELECT target_id FROM {manifest}),
      undone AS (SELECT DISTINCT stable_id id FROM {transitions} WHERE run_id LIKE 'undo:%'),
      feed_awards AS (SELECT o.id,o.funder_id,o.funder_award_id,{core('o.funder_award_id')} core FROM {awards} o
        WHERE o.funder_id IN {FAMILY_SQL} AND o.provenance='nih_exporter'),
      served AS (SELECT a.* FROM feed_awards a LEFT ANTI JOIN used u ON u.id=a.id LEFT ANTI JOIN undone x ON x.id=a.id),
      numbers AS ({numbers}),
      eligible AS (SELECT a.*,upper(regexp_replace(a.funder_award_id,'\\\\s','')) form FROM numbers a
        WHERE {_project_number('a.funder_award_id', 'a.core')}),
      members AS (SELECT a.* FROM eligible a LEFT ANTI JOIN live l ON l.core=a.core)"""


def settings(c):
    s = {"amount": "null", "title": "chosen_year", "by_year": None, **(c.config.get("nih_fold") or {})}
    c.require(s["amount"] in AMOUNT_POLICIES and s["title"] in TITLE_POLICIES and "alternate_ids" not in s,   # now top-level
              "NIH_FOLD_SETTINGS: " + json.dumps(s))
    # by_year: the NIH feed's prefix (the Awards job's nih_exporter row; every object it holds, _nih_by_year), or one object
    # (pinned, as a frozen Awards row); a list needs the summed amount it adds up to
    c.require(s["by_year"] is None or (s["amount"] == "sum" and str(s["by_year"]).startswith("s3://")
                                       and str(s["by_year"]).endswith(("/", ".parquet"))), "NIH_FOLD_SETTINGS: " + json.dumps(s))
    return s


# amounts_by_year on an award (oxjob #2326 decision 6): one entry per funded year record, as works' counts_by_year. [] for every
# award the fold does not build a list for.
BY_YEAR_TYPE = "ARRAY<STRUCT<year:INT,amount:DOUBLE,currency:STRING,funder_award_id:STRING>>"
EMPTY_BY_YEAR = f"(SELECT CAST(NULL AS BIGINT) id,CAST(NULL AS {BY_YEAR_TYPE}) amounts_by_year WHERE false)"


def by_year_relation(c):
    """(id, amounts_by_year) for api_payload.sql: tonight's NIH project lists and the yearly grants' (grant_keys.project), else an
    empty relation (the field is []). An award on two lists would be served twice, so BY_YEAR_ONE_LIST stops the run instead."""
    import grant_keys
    lists = [c.r + "nih_by_year"] if getattr(c, "nih", False) and settings(c)["by_year"] else []
    lists += grant_keys.by_year(c)
    if len(lists) < 2:
        return lists[0] if lists else EMPTY_BY_YEAR
    union = " UNION ALL ".join(f"SELECT id,amounts_by_year FROM {x}" for x in lists)
    c.zero("BY_YEAR_ONE_LIST", f"SELECT id FROM ({union}) l GROUP BY id HAVING count(*)>1")
    return f"({union})"


# The old numbers of an NIH project record (oxjob #2326, IAMHRF ask 3): every number bound to it, as it was served, other than
# the one it shows, so the API's funder_award_id filter finds the project by a year's number (5R01DE022069-03). [] for every
# other award. The field's name is this constant only (create_api, sync_awards and the mapping notebook read it): a rename is one line.
ALTERNATE_IDS = "alternate_funder_award_ids"
EMPTY_ALTERNATE_IDS = f"(SELECT CAST(NULL AS BIGINT) id,CAST(NULL AS ARRAY<STRING>) {ALTERNATE_IDS} WHERE false)"


def alternate_ids_on(c):
    """config alternate_ids, top-level: one switch for the field, every list that fills it and the sync's mapping requirement."""
    v = c.config.get("alternate_ids", False)
    c.require(isinstance(v, bool), "ALTERNATE_IDS_SETTING: " + json.dumps(v))
    return v


def alternate_ids_relation(c):
    """(id, alternate_funder_award_ids) for create_api: tonight's lists, else an empty relation (the field is []). The NIH projects'
    (built in project()), the records funder_twin copies retired into (built here: funder_twin.alternate_ids) and the grants
    grant_keys folded from two spellings. An award on two lists would be served twice, so ALTERNATE_IDS_ONE_LIST stops the run
    instead."""
    import funder_twin
    import fwf_ids
    import grant_keys
    lists = [c.r + "nih_alternate_ids"] if getattr(c, "nih", False) and alternate_ids_on(c) else []
    lists += funder_twin.alternate_ids(c)
    lists += grant_keys.alternate_ids(c, others=tuple(lists))
    lists += fwf_ids.alternate_ids(c, others=tuple(lists))   # FWF's own records: their grant DOI (fwf_ids rule 4)
    if len(lists) < 2:
        return lists[0] if lists else EMPTY_ALTERNATE_IDS
    union = " UNION ALL ".join(f"SELECT id,{ALTERNATE_IDS} FROM {x}" for x in lists)
    c.zero("ALTERNATE_IDS_ONE_LIST", f"SELECT id FROM ({union}) l GROUP BY id HAVING count(*)>1")
    return f"({union})"


def _listed(c, cls):
    if not c.has_extra("migration_manifest"):
        return False
    return bool(c.sql(f"SELECT 1 FROM migration_manifest_v WHERE evidence_class={literal(cls)} LIMIT 1").collect())


def active(c):
    return _listed(c, NIH_CLASS)


def eu_active(c):
    return _listed(c, EU_CLASS)


def _eu(c):
    """EU pairs listed tonight (set by pin_ownership; `is True` so a stand-in context that answers any attribute reads False)."""
    return getattr(c, "eu", False) is True


def _eu_b(c):
    """EU sub-class B rows (a grant-DOI record retiring into its CORDIS record) listed tonight, applied ones included."""
    return _eu(c) and getattr(c, "eu_b", False) is True


def eu_b_active(c):
    return bool(c.sql(f"SELECT 1 FROM migration_manifest_v WHERE get_json_object(evidence_json,'$.doi') IS NOT NULL"
                      f" AND evidence_class={literal(EU_CLASS)} LIMIT 1").collect())


def on(c):
    """True when either family class is listed: the hooks both classes share (survivor pin, exemptions, own-funder lookups)."""
    return getattr(c, "nih", False) or _eu(c)


def classes(c):
    """The family classes listed tonight, NIH first."""
    return tuple(k for k, listed in ((NIH_CLASS, getattr(c, "nih", False)), (EU_CLASS, _eu(c))) if listed)


def class_is(c, col, negate=False):
    """col is (or, negated, is not) one of tonight's family classes. One class renders as before EU: col='X' / col<>'X'."""
    cl = classes(c)
    if len(cl) == 1:
        return f"{col}{'<>' if negate else '='}{literal(cl[0])}"
    return f"{col} {'NOT IN' if negate else 'IN'} ({','.join(literal(x) for x in cl)})"


def not_in_family(c, class_col, funder_col):
    """The funder is outside its class's family (NIH institutes, or the EU programme funders). NIH-only form unchanged."""
    if not _eu(c):
        return f"{funder_col} NOT IN {FAMILY_SQL}"
    return (f"NOT (CASE {class_col} WHEN {literal(NIH_CLASS)} THEN {funder_col} IN {FAMILY_SQL}"
            f" WHEN {literal(EU_CLASS)} THEN {funder_col} IN {EU_FAMILY_SQL} ELSE false END)")


# ---------- plan(): ownership ----------
def pin_ownership(c):
    """Right after ownership_plan. Survivors (targets of the whole NIH list, applied or pending) take the funder the list gives them
    (evidence_json project_funder_id: the institute of the project's code, oxjob #1875) or, when it gives none, keep their current funder.
    EU survivors (registry records) give none: they take the canonical funder of their own registry observation tonight (erc/cordis,
    direct), else their recorded funder made canonical. So the copies' observations that bind to them through the redirect (ERC
    parent, H2020 FP ...) never move the record off its registry funder, and a registry refiling the grant still moves it."""
    c.nih = active(c); c.eu = eu_active(c)
    c.eu_b = c.eu and eu_b_active(c)
    if not on(c):
        return
    r = c.r; cls = class_is(c, "m.evidence_class")
    pin = "coalesce(CAST(get_json_object(m.evidence_json,'$.project_funder_id') AS BIGINT),e.funder_id)"
    fam = joins = ""
    if c.eu:
        registries = "(" + ",".join(literal(x) for x in EU_REGISTRIES) + ")"
        c.artifact("eu_registry_funder", f"""SELECT b.stable_id,min(f.canonical_funder_id) funder_id,count(DISTINCT f.canonical_funder_id) funders
          FROM {r}bindings b JOIN (SELECT DISTINCT target_id FROM migration_manifest_v WHERE evidence_class={literal(EU_CLASS)}) t
            ON t.target_id=b.stable_id JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id
          WHERE b.is_direct AND b.payload.provenance IN {registries} GROUP BY b.stable_id""")
        # a survivor is exempt from ENTITY_FUNDER_AMBIGUOUS (its copies' funders are expected); its registry rows still name one funder
        c.zero("EU_SURVIVOR_REGISTRY_ONE_FUNDER", f"SELECT * FROM {r}eu_registry_funder WHERE funders<>1")
        pin = f"CASE WHEN m.evidence_class={literal(EU_CLASS)} THEN coalesce(rf.funder_id,fc.canonical_funder_id,e.funder_id) ELSE {pin} END"
        fam = ",m.evidence_class family_class"
        joins = (f" LEFT JOIN {r}eu_registry_funder rf ON rf.stable_id=m.target_id"
                 f" LEFT JOIN {r}funder_canon fc ON fc.funder_id=e.funder_id")
    c.artifact("nih_survivors", f"""SELECT DISTINCT m.target_id stable_id,
        {pin} pinned_funder_id{fam}
      FROM migration_manifest_v m JOIN {r}entities_before e ON e.stable_id=m.target_id{joins} WHERE {cls}""")
    c.zero("NIH_SURVIVOR_ONE_FUNDER", f"SELECT stable_id FROM {r}nih_survivors GROUP BY stable_id HAVING count(*)<>1")
    c.zero("NIH_SURVIVOR_KNOWN", f"SELECT m.* FROM migration_manifest_v m LEFT ANTI JOIN {r}nih_survivors s ON s.stable_id=m.target_id WHERE {cls}")
    c.zero("NIH_SURVIVOR_FUNDER_IN_FAMILY", f"SELECT * FROM {r}nih_survivors WHERE pinned_funder_id IS NULL OR {not_in_family(c, 'family_class', 'pinned_funder_id')}")
    c.zero("NIH_SURVIVOR_BINDINGS_IN_FAMILY", f"""SELECT b.stable_id,f.canonical_funder_id FROM {r}bindings b JOIN {r}nih_survivors s USING(stable_id)
      LEFT JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id WHERE f.canonical_funder_id IS NULL OR {not_in_family(c, 's.family_class', 'f.canonical_funder_id')}""")
    if c.eu:
        # An EU survivor's funder is its registry's before and after the pin; only an NIH survivor moves (parent -> institute). Without
        # this, a survivor holding a copy's binding would read as min(funder ids) here (ERC parent < H2020 ERC), and legacy-alias
        # eligibility and the pre-pin same-funder checks would compare against that copy's funder.
        c.artifact("ownership_plan_unpinned", f"""SELECT o.stable_id,CASE WHEN s.family_class={literal(EU_CLASS)} THEN s.pinned_funder_id
            ELSE o.funder_id END funder_id,o.entity_kind FROM {r}ownership_plan o LEFT JOIN {r}nih_survivors s USING(stable_id)""")
    else:
        c.artifact("ownership_plan_unpinned", f"SELECT * FROM {r}ownership_plan")
    c.artifact("ownership_plan", f"""SELECT o.stable_id,coalesce(s.pinned_funder_id,o.funder_id) funder_id,o.entity_kind
      FROM {r}ownership_plan_unpinned o LEFT JOIN {r}nih_survivors s USING(stable_id)""")
    c.artifact("nih_obs_funder", f"""SELECT b.observation_key,f.canonical_funder_id funder_id FROM {r}bindings b
      JOIN {r}nih_survivors s USING(stable_id) JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id""")
    c.zero("FAMILY_SURVIVOR_FUNDER_AS_LISTED", f"""SELECT o.* FROM {r}ownership_plan o JOIN {r}nih_survivors s USING(stable_id)
      WHERE NOT (o.funder_id <=> s.pinned_funder_id)""")


def exempt_survivors(c, alias):
    """SQL fragment appended to ENTITY_FUNDER_AMBIGUOUS / DIRECT_CORRECTION_UNPROVEN: a pinned survivor's family funders are expected."""
    return f" LEFT ANTI JOIN {c.r}nih_survivors nih_s ON nih_s.stable_id={alias}.stable_id" if on(c) else ""


def lookup_join(c, bindings_alias):
    """Join that supplies a survivor-bound record's own canonical funder (year records sit under the NIH parent, the survivor under
    its institute); number normalization must use the record's funder. Empty when no NIH pair is listed."""
    return f" LEFT JOIN {c.r}nih_obs_funder nof ON nof.observation_key={bindings_alias}.observation_key" if on(c) else ""


def unpinned(c, relation):
    """Matching (shell_targets, public-shell numbers, paper linking keys in work_awards) must see each observation's own funder, not a
    survivor's pinned one; the pin is for display only. Pinning a survivor to its
    institute would otherwise leave a shell under the NIH parent with one fewer same-funder target and make the job's own shell rule retire
    it into another year record (fold rehearsal 10-09 N1: MIGRATION_CONFLICT_WITH_RULE, 5,551 listed losers + 3,537 unlisted shells).
    Without NIH pairs this is the plain relation (byte-identical build)."""
    if not on(c):
        return f"{c.r}{relation}"
    return (f"(SELECT o.* EXCEPT(funder_id),coalesce(nof.funder_id,o.funder_id) funder_id FROM {c.r}{relation} o "
            f"LEFT JOIN {c.r}nih_obs_funder nof USING(observation_key))")


def plan_for_matching(c):
    """The ownership plan as matching must see it: before the survivor pin (public-shell FUNDER hold). Plain plan without NIH pairs."""
    return f"{c.r}ownership_plan_unpinned" if on(c) else f"{c.r}ownership_plan"


def unpinned_owner_join(c, alias):
    """Join supplying the pre-pin owner funder for legacy-alias eligibility (work_awards.legacy_aliases). Empty without NIH pairs."""
    return f" LEFT JOIN {c.r}ownership_plan_unpinned nih_u ON nih_u.stable_id={alias}.stable_id" if on(c) else ""


def owner_funder(c, document_alias):
    """Legacy-alias eligibility compares the alias funder with the record's funder before the pin (a pinned survivor shows its
    institute; its aliases were made under the NIH parent). Without NIH pairs: the served document's funder, unchanged."""
    return f"coalesce(nih_u.funder_id,{document_alias}.funder_id)" if on(c) else f"{document_alias}.funder_id"


def norm_funder(c, owner_alias):
    return f"coalesce(nof.funder_id,{owner_alias}.funder_id)" if on(c) else f"{owner_alias}.funder_id"


# ---------- plan(): proof on pending pairs (held-pair filter, same pattern as 6f's public_shell_filter) ----------
def filter(c, mm):
    """Pending pairs of each listed family class failing tonight's proof are held (_nih_filter, then _eu_filter)."""
    if getattr(c, "nih", False):
        mm = _nih_filter(c, mm)
    if _eu(c):
        mm = _eu_filter(c, mm)
    return mm


def _nih_filter(c, mm):
    """Each pending NIH pair is re-proved tonight: loser and target parse to the listed project number (or the loser names it by
    institute + serial / one embedded number, ic_serial_names_core, and that institute + serial is still one ExPORTER project's: oxjob
    #1875 phase 2b, Rohan 11-02). The target shows a non-supplement fiscal year or the bare project number.
    Both ends are in the NIH family. No rule retires the target. The loser is not
    tonight's target of a rule retirement (LOSER_RULE_TARGET, as the EU, registry-twin, funder-twin and title-lead classes hold it:
    a shell the rule retires into a year record the list retires the same night would be a RETIREMENT_CHAIN and stop the run; the
    pair waits a night instead, oxjob #2326). Inputs move between nights, so a pair
    that fails is HELD (not retired tonight, counted by reason, re-proved next night). NIH_HELD_FUSE stops the run if more than
    max(100, 1%) of pending NIH pairs fail. A list that disagrees with itself (two choices for one project) stops the run.
    Returns the pending relation with held NIH pairs removed."""
    r = c.r; cls = literal(NIH_CLASS)
    c.artifact("nih_pairs", f"""SELECT m.loser_id,m.target_id,get_json_object(m.evidence_json,'$.core') core,
        get_json_object(m.evidence_json,'$.primary_award_id') primary_award_id,get_json_object(m.evidence_json,'$.title_from') title_from
      FROM {mm} m WHERE m.evidence_class={cls}""")
    c.zero("NIH_ONE_CHOICE_PER_TARGET", f"""SELECT target_id FROM {r}nih_pairs GROUP BY target_id
      HAVING count(DISTINCT core)<>1 OR count(DISTINCT primary_award_id)<>1 OR count(DISTINCT coalesce(title_from,''))<>1""")
    c.zero("NIH_PRIMARY_IS_PROJECT_FORM", f"SELECT * FROM {r}nih_pairs WHERE NOT COALESCE({core('primary_award_id')}=core,false)")
    # yesterday's published number and funder of each end: the same field the list was built from (openalex_awards)
    c.artifact("nih_pair_numbers", f"""SELECT p.*,lo.funder_award_id loser_number,ta.funder_award_id target_number,
        lo.funder_id loser_funder_id,ta.funder_id target_funder_id
      FROM {r}nih_pairs p LEFT JOIN awards_v lo ON lo.id=p.loser_id LEFT JOIN awards_v ta ON ta.id=p.target_id""")
    # ids of tonight's listed pairs that are bound: an equality join (NOT IN over 18M bindings with OR hung, dev 10-01)
    c.artifact("nih_bound", f"""SELECT DISTINCT b.stable_id FROM {r}bindings b JOIN (SELECT loser_id id FROM {r}nih_pairs
      UNION SELECT target_id FROM {r}nih_pairs) i ON i.id=b.stable_id""")
    # institute + serial -> how many ExPORTER projects carry it: an institute + serial spelling names the core only when it is the one
    c.artifact("nih_exporter_ic_serial", f"""SELECT substr(core,4,8) ic_serial,count(DISTINCT core) projects FROM (
        SELECT {core('funder_award_id')} core FROM awards_v WHERE provenance='nih_exporter' AND funder_id IN {FAMILY_SQL}) WHERE core<>'' GROUP BY 1""")
    c.artifact("nih_held", f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT n.loser_id,'NUMBER' reason FROM {r}nih_pair_numbers n LEFT JOIN {r}nih_exporter_ic_serial x ON x.ic_serial=substr(n.core,4,8)
          WHERE NOT COALESCE(({core('n.loser_number')}=n.core OR ({ic_serial_names_core('n.loser_number','n.core')} AND x.projects=1))
            AND {core('n.target_number')}=n.core,false)
        UNION ALL SELECT loser_id,'SUBPROJECT' FROM {r}nih_pair_numbers WHERE COALESCE(loser_number RLIKE ':[0-9]+$' OR target_number RLIKE ':[0-9]+$',false)
        UNION ALL SELECT loser_id,'MULTI_NUMBER' FROM {r}nih_pair_numbers WHERE COALESCE({multi('loser_number')} OR {multi('target_number')},true)
        UNION ALL SELECT loser_id,'TARGET_NOT_PROJECT_RECORD' FROM {r}nih_pair_numbers
          WHERE NOT COALESCE({year_record('target_number')} OR {bare('target_number')},false)
        UNION ALL SELECT loser_id,'NOT_IN_FAMILY' FROM {r}nih_pair_numbers
          WHERE NOT COALESCE(loser_funder_id IN {FAMILY_SQL} AND target_funder_id IN {FAMILY_SQL},false)
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}nih_pairs p JOIN {r}retirements_rule t ON t.old_id=p.target_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_TARGET' FROM {r}nih_pairs p JOIN {r}retirements_rule t ON t.canonical_id=p.loser_id
        UNION ALL SELECT p.loser_id,'NOT_BOUND' FROM {r}nih_pairs p LEFT JOIN {r}nih_bound bl ON bl.stable_id=p.loser_id
          LEFT JOIN {r}nih_bound bt ON bt.stable_id=p.target_id WHERE bl.stable_id IS NULL OR bt.stable_id IS NULL
        UNION ALL SELECT p.loser_id,'NOT_ACTIVE' FROM {r}nih_pairs p LEFT JOIN {r}entities_allocated l ON l.stable_id=p.loser_id
          LEFT JOIN {r}entities_allocated t ON t.stable_id=p.target_id WHERE NOT COALESCE(l.status='ACTIVE' AND t.status='ACTIVE',false))""")
    pairs = c.count("nih_pending_pairs", r + "nih_pairs"); c.count("nih_held", f"(SELECT DISTINCT loser_id FROM {r}nih_held) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}nih_held GROUP BY 1").collect():
        c.counts["nih_held_" + row.reason.lower()] = int(row.n)
    c.zero("NIH_HELD_FUSE", f"SELECT count(DISTINCT loser_id) n FROM {r}nih_held HAVING n>greatest(100,0.01*{pairs})")
    return c.artifact("migration_proven_nih", f"SELECT m.* FROM {mm} m LEFT ANTI JOIN {r}nih_held h ON h.loser_id=m.loser_id")


def _eu_filter(c, mm):
    """Each pending EU pair is re-proved tonight, on yesterday's served rows (awards_v, the table the list was built from) and
    tonight's identity build. A pair that fails is HELD (not retired tonight, counted by reason, re-proved next night):
      NUMBER              loser and target both serve the listed number (trimmed), an EU grant agreement number (EU_NUMBER);
      NOT_IN_FAMILY       both ends' served and plan funders are EU programme funders (the only cross-funder retirements allowed);
      TARGET_NOT_REGISTRY the target serves the listed registry's row (erc or cordis);
      TARGET_NOT_UNIQUE   the target is the one entity whose direct erc/cordis observations under an EU funder carry the number;
      LOSER_DIRECT, LOSER_NATIVE  the loser is a paper-side copy (no direct observation, no NATIVE key), so once its observations
                          bind to the survivor through the redirect the registry row still wins the election (direct first);
      LOSER_IS_TARGET, LOSER_RULE_RETIRING, LOSER_RULE_TARGET, TARGET_RETIRING  no chain with tonight's other retirements, and a
                          loser the shell rule retires elsewhere stays with the rule (the generic gates would stop the run);
      NOT_BOUND, NOT_ACTIVE  both ends bound tonight and ACTIVE.
    A list that disagrees with itself (a malformed row, two numbers or registries for one target, applied rows included) stops the
    run; EU_HELD_FUSE stops it if more than max(100, 1% of every listed EU pair) fail tonight (the whole list, not the pending rest,
    so a few hundred pairs still held after their batch applied never trip it the next night). A target that is another manifest
    row's loser is already a stop (MIGRATION_ACYCLIC reads the whole manifest). Returns the pending relation with held EU pairs removed."""
    r, reg_prefix = c.r, c.p; cls = literal(EU_CLASS); fam = EU_FAMILY_SQL
    registries = "(" + ",".join(literal(x) for x in EU_REGISTRIES) + ")"
    b = _eu_b(c)
    # sub-class B: the row's doi (NULL on an A row); without a B row listed these render as before
    doi_m, doi, a_only = (",get_json_object(m.evidence_json,'$.doi') doi", ",get_json_object(evidence_json,'$.doi') doi",
                          " WHERE p.doi IS NULL") if b else ("", "", "")
    c.artifact("eu_pairs", f"""SELECT m.loser_id,m.target_id,get_json_object(m.evidence_json,'$.number') number,
        get_json_object(m.evidence_json,'$.registry') registry{doi_m} FROM {mm} m WHERE m.evidence_class={cls}""")
    c.artifact("eu_listed", f"""SELECT loser_id,target_id,get_json_object(evidence_json,'$.number') number,
        get_json_object(evidence_json,'$.registry') registry{doi} FROM migration_manifest_v WHERE evidence_class={cls}""")
    # a B row's doi is the EU's own DOI of the listed number, and only CORDIS serves those
    b_shape = (f" AND (doi IS NULL OR (doi=concat('{EU_GRANT_DOI_PREFIX}',number) AND registry='{EU_B_REGISTRY}'))" if b else "")
    c.zero("EU_LISTED_SHAPE", f"SELECT * FROM {r}eu_listed WHERE NOT COALESCE(number RLIKE '{EU_NUMBER}' AND registry IN {registries}{b_shape},false)")
    c.zero("EU_ONE_NUMBER_PER_TARGET", f"""SELECT target_id FROM {r}eu_listed GROUP BY target_id
      HAVING count(DISTINCT number)<>1 OR count(DISTINCT registry)<>1""")
    c.artifact("eu_pair_numbers", f"""SELECT p.*,lo.funder_award_id loser_number,ta.funder_award_id target_number,
        lo.funder_id loser_funder_id,ta.funder_id target_funder_id,ta.provenance target_provenance,{'ta.doi target_doi,' if b else ''}
        ul.funder_id loser_plan_funder_id,ut.funder_id target_plan_funder_id
      FROM {r}eu_pairs p LEFT JOIN awards_v lo ON lo.id=p.loser_id LEFT JOIN awards_v ta ON ta.id=p.target_id
      LEFT JOIN {r}ownership_plan_unpinned ul ON ul.stable_id=p.loser_id LEFT JOIN {r}ownership_plan_unpinned ut ON ut.stable_id=p.target_id""")
    # tonight's entities with a direct erc/cordis observation under an EU funder carrying a listed number (provenance read narrow)
    c.artifact("eu_number_owners", f"""WITH d AS (SELECT o.stable_id,o.nk FROM {r}resolved_observations o
        JOIN (SELECT observation_key,payload.provenance provenance FROM {r}bindings WHERE is_direct) b USING(observation_key)
        WHERE o.is_direct AND o.funder_id IN {fam} AND b.provenance IN {registries})
      SELECT p.loser_id,count(DISTINCT d.stable_id) owners,min(d.stable_id) owner_id FROM {r}eu_pairs p JOIN d ON d.nk=p.number
      GROUP BY p.loser_id""")
    c.artifact("eu_bound", f"""SELECT DISTINCT b.stable_id FROM {r}bindings b JOIN (SELECT loser_id id FROM {r}eu_pairs
      UNION SELECT target_id FROM {r}eu_pairs) i ON i.id=b.stable_id""")
    c.artifact("eu_direct", f"""SELECT DISTINCT o.stable_id FROM {r}resolved_observations o JOIN {r}eu_pairs p ON p.loser_id=o.stable_id
      WHERE o.is_direct""")
    c.artifact("eu_held", f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT loser_id,'NUMBER' reason FROM {r}eu_pair_numbers
          WHERE NOT COALESCE(trim(loser_number)=number AND trim(target_number)=number AND number RLIKE '{EU_NUMBER}',false)
        UNION ALL SELECT loser_id,'NOT_IN_FAMILY' FROM {r}eu_pair_numbers WHERE NOT COALESCE(loser_funder_id IN {fam}
          AND target_funder_id IN {fam} AND loser_plan_funder_id IN {fam} AND target_plan_funder_id IN {fam},false)
        UNION ALL SELECT loser_id,'TARGET_NOT_REGISTRY' FROM {r}eu_pair_numbers WHERE NOT COALESCE(target_provenance=registry,false)
        UNION ALL SELECT p.loser_id,'TARGET_NOT_UNIQUE' FROM {r}eu_pairs p LEFT JOIN {r}eu_number_owners n USING(loser_id)
          WHERE NOT COALESCE(n.owners=1 AND n.owner_id=p.target_id,false)
        UNION ALL SELECT {'p.loser_id' if b else 'stable_id'},'LOSER_DIRECT' FROM {r}eu_direct{f' d JOIN {r}eu_pairs p ON p.loser_id=d.stable_id' + a_only if b else ''}
        UNION ALL SELECT p.loser_id,'LOSER_NATIVE' FROM {r}eu_pairs p JOIN {reg_prefix}award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'{a_only}{_eu_b_held(c) if b else ''}
        UNION ALL SELECT p.loser_id,'LOSER_IS_TARGET' FROM {r}eu_pairs p JOIN {r}migration_pending x ON x.target_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_RETIRING' FROM {r}eu_pairs p JOIN {r}retirements_rule_proposed t ON t.old_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_TARGET' FROM {r}eu_pairs p JOIN {r}retirements_rule t ON t.canonical_id=p.loser_id
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}eu_pairs p JOIN {r}retirements_rule t ON t.old_id=p.target_id
        UNION ALL SELECT p.loser_id,'NOT_BOUND' FROM {r}eu_pairs p LEFT JOIN {r}eu_bound bl ON bl.stable_id=p.loser_id
          LEFT JOIN {r}eu_bound bt ON bt.stable_id=p.target_id WHERE bl.stable_id IS NULL OR bt.stable_id IS NULL
        UNION ALL SELECT p.loser_id,'NOT_ACTIVE' FROM {r}eu_pairs p LEFT JOIN {r}entities_allocated l ON l.stable_id=p.loser_id
          LEFT JOIN {r}entities_allocated t ON t.stable_id=p.target_id WHERE NOT COALESCE(l.status='ACTIVE' AND t.status='ACTIVE',false))""")
    c.count("eu_pending_pairs", r + "eu_pairs"); c.count("eu_held", f"(SELECT DISTINCT loser_id FROM {r}eu_held) x")
    if b:
        c.count("eu_b_pending_pairs", f"(SELECT loser_id FROM {r}eu_pairs WHERE doi IS NOT NULL) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}eu_held GROUP BY 1").collect():
        c.counts["eu_held_" + row.reason.lower()] = int(row.n)
    listed = c.count("eu_listed_pairs", r + "eu_listed")
    c.zero("EU_HELD_FUSE", f"SELECT count(DISTINCT loser_id) n FROM {r}eu_held HAVING n>greatest(100,0.01*{listed})")
    return c.artifact("migration_proven_eu", f"SELECT m.* FROM {mm} m LEFT ANTI JOIN {r}eu_held h ON h.loser_id=m.loser_id")


def _eu_b_held(c):
    """The B rows' proof, in place of LOSER_DIRECT and LOSER_NATIVE (a grant-DOI record is direct and has a NATIVE key):
      B_LOSER_KEYS       the loser's NATIVE keys are exactly one, a crossref_grant key whose DOI is the listed doi (MIGRATION_DOI_KEYS' test,
                         read from award_keys, so a SEED-born record qualifies);
      B_LOSER_GRANT_DOI  every observation bound to the loser tonight is rank 2 or lower (award_source_rank: no funder's own row binds
                         to it; an unranked observation fails), so once they bind to the survivor through the redirect the registry's
                         rank-1 row still wins the election;
      B_TARGET_DOI       the target serves the listed doi (a CORDIS record without its DOI yet waits)."""
    r, p = c.r, c.p
    return (f"""
        UNION ALL SELECT p.loser_id,'B_LOSER_KEYS' FROM {r}eu_pairs p LEFT JOIN {p}award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'
          WHERE p.doi IS NOT NULL GROUP BY p.loser_id,p.doi
          HAVING NOT COALESCE(count(k.stable_id)=1 AND min(k.namespace)='crossref_grant' AND min({norm_doi_sql('k.source_record_id')})=p.doi,false)
        UNION ALL SELECT p.loser_id,'B_LOSER_GRANT_DOI' FROM {r}eu_pairs p LEFT JOIN {r}bindings b ON b.stable_id=p.loser_id
          WHERE p.doi IS NOT NULL GROUP BY p.loser_id HAVING NOT COALESCE(min(coalesce(b.source_rank,0))>=2,false)
        UNION ALL SELECT loser_id,'B_TARGET_DOI' FROM {r}eu_pair_numbers
          WHERE doi IS NOT NULL AND NOT COALESCE({norm_doi_sql('target_doi')}=doi,false)""")


def _eu_b_shell_exempt(c, retirements_alias):
    """After a B row applied, the grant-DOI record's direct observation binds to the CORDIS survivor under its own programme funder
    (unpinned()), so a new paper-side shell under that funder with the same number matches it in shell_targets and the shell rule
    retires the shell into the survivor, whose plan funder is the registry's: RETIREMENT_SAME_FUNDER would stop the night. Exempt
    exactly that and nothing wider (oxjob #690 night-2 reviews, 27 and 29 Nov): a shell-rule retirement (retirements_rule; never a
    manifest or DOI-twin one) into the target of a listed B row that has applied (its loser REDIRECTED to that target before tonight;
    a held or not-yet-applied row authorizes nothing), of a shell with no direct observation, when the B loser's funder (its entity's
    recorded funder, made canonical) is an EU programme funder other than the survivor's
    and is also the shell's plan funder before the pin and the funder of a shell observation carrying the B row's number, and the
    survivor holds the loser's own grant-DOI observation (direct, crossref_grant, the listed doi) under that funder with that number:
    the match the rule made. Any other cross-funder retirement still stops the night. A same-funder retirement needs no exemption.
    Counted as eu_rule_into_survivor."""
    r = c.r; cls = literal(EU_CLASS); ro = unpinned(c, "resolved_observations")
    # three steps (op21: a join predicate never references two earlier relations): the B rows with their loser's funder, the rule's
    # retirements into their targets, then the shell's and the survivor's observations
    c.artifact("eu_b_rows", f"""SELECT m.loser_id,m.target_id,get_json_object(m.evidence_json,'$.number') nk,
        get_json_object(m.evidence_json,'$.doi') doi,coalesce(fc.canonical_funder_id,e.funder_id) funder_id
      FROM migration_manifest_v m JOIN {r}entities_before e ON e.stable_id=m.loser_id AND e.status='REDIRECTED' AND e.redirect_to=m.target_id
      LEFT JOIN {r}funder_canon fc ON fc.funder_id=e.funder_id
      WHERE m.evidence_class={cls} AND get_json_object(m.evidence_json,'$.doi') IS NOT NULL""")
    c.artifact("eu_rule_shell_obs", f"""SELECT DISTINCT t.old_id,t.canonical_id,b.funder_id,b.nk,b.doi FROM {r}retirements_rule t
      JOIN {r}eu_b_rows b ON b.target_id=t.canonical_id
      JOIN {r}nih_survivors s ON s.stable_id=t.canonical_id AND s.family_class={cls}
      WHERE b.funder_id IN {EU_FAMILY_SQL} AND b.funder_id<>s.pinned_funder_id""")
    c.artifact("eu_rule_into_survivor", f"""SELECT DISTINCT x.old_id,x.canonical_id FROM {r}eu_rule_shell_obs x
      JOIN {r}ownership_plan_unpinned u ON u.stable_id=x.old_id AND u.funder_id=x.funder_id
      LEFT ANTI JOIN {r}resolved_observations sd ON sd.stable_id=x.old_id AND sd.is_direct
      LEFT SEMI JOIN {ro} so ON so.stable_id=x.old_id AND NOT so.is_direct AND so.funder_id=x.funder_id AND so.nk=x.nk
      LEFT SEMI JOIN {ro} d ON d.stable_id=x.canonical_id AND d.is_direct AND d.funder_id=x.funder_id AND d.nk=x.nk
        AND d.namespace='crossref_grant' AND {norm_doi_sql('d.source_record_id')}=x.doi""")
    c.count("eu_rule_into_survivor", r + "eu_rule_into_survivor")
    return (f" AND NOT EXISTS (SELECT 1 FROM {r}eu_rule_into_survivor e WHERE e.old_id={retirements_alias}.old_id"
            f" AND e.canonical_id={retirements_alias}.canonical_id)")


def native_loser_exempt(c, manifest_alias):
    """MIGRATION_LOSER_NO_NATIVE: a B row's loser is a grant-DOI record and has its one NATIVE key (_eu_b_held proves it). Empty
    without a B row listed."""
    if not _eu_b(c):
        return ""
    return (f" AND NOT ({manifest_alias}.evidence_class={literal(EU_CLASS)}"
            f" AND get_json_object({manifest_alias}.evidence_json,'$.doi') IS NOT NULL)")


def same_funder_exempt(c, retirements_alias):
    """Cross-funder retirements allowed only for the family classes and only inside each family (NOT_IN_FAMILY holds a pair whose
    ends leave it); and a retirement touching a pinned survivor is compared on its owners' funders BEFORE the pin (the shell rule
    matched on those, see unpinned()): fold rehearsal 10-09 N2, 30,764 rule retirements of NIH-parent shells into institute-pinned
    survivors."""
    if not on(c):
        return ""
    r = c.r
    c.artifact("nih_unpinned_same_funder", f"""SELECT t.old_id,t.canonical_id FROM {r}retirements t
      JOIN {r}ownership_plan_unpinned ua ON ua.stable_id=t.old_id JOIN {r}ownership_plan_unpinned ub ON ub.stable_id=t.canonical_id
      LEFT JOIN {r}nih_survivors so ON so.stable_id=t.old_id LEFT JOIN {r}nih_survivors sc ON sc.stable_id=t.canonical_id
      WHERE ua.funder_id=ub.funder_id AND (so.stable_id IS NOT NULL OR sc.stable_id IS NOT NULL)""")
    return (f" AND NOT EXISTS (SELECT 1 FROM migration_manifest_v nm WHERE {class_is(c, 'nm.evidence_class')}"
            f" AND nm.loser_id={retirements_alias}.old_id AND nm.target_id={retirements_alias}.canonical_id)"
            f" AND NOT EXISTS (SELECT 1 FROM {r}nih_unpinned_same_funder x WHERE x.old_id={retirements_alias}.old_id"
            f" AND x.canonical_id={retirements_alias}.canonical_id)"
            + (_eu_b_shell_exempt(c, retirements_alias) if _eu_b(c) else ""))


def with_class(c, base, shell_target=False):
    """A class list with tonight's family classes appended (unchanged when none is listed: byte-identical build). shell_target marks
    the gates that let a pair retire into a target with no direct observation (an NIH bare-number survivor may be a shell); an EU
    survivor is always a registry record, so the EU class never gets that exemption."""
    return tuple(base) + tuple(k for k in classes(c) if not (shell_target and k == EU_CLASS))


def exempt_where(c, clause, exemption):
    """The clause unchanged without family pairs (byte-identical build); with them, parenthesized and narrowed by the exemption."""
    return f"({clause}){exemption}" if on(c) else clause


def pair_same_funder_exempt(c, manifest_alias):
    return f" AND {class_is(c, manifest_alias + '.evidence_class', negate=True)}" if on(c) else ""


# ---------- project(): the project record ----------
def no_total(c):
    """Relations (stable_id) of tonight's NIH projects that show no amount on purpose (a year without a cost, or a start before
    FY1985: complete totals only). For registry_twin.conserve_fields: on 15 Dec 2026, 93 of the 3,574 projects that took a later
    year in."""
    return [f"(SELECT a.id stable_id FROM {c.r}awards_candidate a JOIN {c.r}nih_choice n ON n.stable_id=a.id WHERE a.amount IS NULL) n"] if getattr(c, "nih", False) else []


def project(c):
    """After awards_candidate is built: the NIH project record (_nih_project), then the EU survivors' published-row checks."""
    if getattr(c, "nih", False):
        _nih_project(c)
    if _eu(c):
        _eu_published(c)


def _eu_published(c):
    """EU survivors keep the registry's row on every night after their fold. Published under their pinned (registry) funder, else a
    stop. Published as the listed registry's row with the listed number: a survivor missing tonight or showing another row (its
    registry feed dropped the grant and a copy's observation won the election, or another source's direct row outranked it) is
    listed in eu_survivors_off_registry; EU_SURVIVOR_ROW_FUSE stops the run above max(100, 1%) of survivors, so a feed outage can't
    quietly turn registry grants into paper-side copies, while one withdrawn grant never stops a night."""
    r = c.r; cls = literal(EU_CLASS)
    c.artifact("eu_survivors", f"""SELECT s.stable_id,s.pinned_funder_id,l.number,l.registry FROM {r}nih_survivors s
      JOIN (SELECT DISTINCT target_id,number,registry FROM {r}eu_listed) l ON l.target_id=s.stable_id WHERE s.family_class={cls}""")
    c.zero("EU_SURVIVOR_FUNDER_PUBLISHED", f"""SELECT a.id,a.funder_id,s.pinned_funder_id FROM {r}awards_candidate a
      JOIN {r}eu_survivors s ON s.stable_id=a.id WHERE NOT (a.funder_id <=> s.pinned_funder_id)""")
    survivors = c.count("eu_survivors_listed", r + "eu_survivors")
    c.count("eu_survivors_published", f"(SELECT a.id FROM {r}awards_candidate a JOIN {r}eu_survivors s ON s.stable_id=a.id) x")
    c.artifact("eu_survivors_off_registry", f"""SELECT s.stable_id,s.number,s.registry,a.id published_id,a.provenance,a.funder_award_id
      FROM {r}eu_survivors s LEFT JOIN {r}awards_candidate a ON a.id=s.stable_id
      WHERE NOT COALESCE(a.provenance=s.registry AND trim(a.funder_award_id)=s.number,false)""")
    c.count("eu_survivors_off_registry", r + "eu_survivors_off_registry")
    c.zero("EU_SURVIVOR_ROW_FUSE", f"SELECT count(*) n FROM {r}eu_survivors_off_registry HAVING n>greatest(100,0.01*{survivors})")
    # the frozen family against tonight's funders table: a new EU programme funder is outside the fold until EU_FAMILY lists it
    # (counted, never a stop: such a pair is only held, NOT_IN_FAMILY)
    named = f"SELECT funder_id FROM funders_v WHERE coalesce(display_name,'') RLIKE '{EU_FAMILY_RLIKE}'"
    programme = "(" + ",".join(str(f) for f in EU_PROGRAMME) + ")"
    c.count("eu_family_drift", f"""(({named} EXCEPT SELECT explode(array{programme}))
      UNION ALL (SELECT explode(array{programme}) EXCEPT {named})) x""")


def _before_nih(awards):
    """Only the lowest eligible ID can take an unlisted core. Any other grant under the same funder
    already showing that core reserves it, regardless of source, case or spaces."""
    return f"""{_project_members('migration_manifest_v', awards, 'state_transitions_v')},
      earliest AS (SELECT id,funder_id,core FROM members QUALIFY id=min(id) OVER (PARTITION BY core)),
      unlisted AS (SELECT e.id,e.core FROM earliest e LEFT ANTI JOIN {awards} o
        ON o.funder_id=e.funder_id AND upper(regexp_replace(o.funder_award_id,'\\\\s',''))=e.core AND o.id<>e.id)
      SELECT a.*,u.core nih_unlisted_primary FROM {awards} a LEFT JOIN unlisted u ON u.id=a.id"""


def _nih_project(c):
    """Project listed survivors. Other eligible feed records change only their shown number and alternates."""
    r = c.r; s = settings(c)
    c.artifact("nih_choice", f"""SELECT DISTINCT target_id stable_id,get_json_object(evidence_json,'$.primary_award_id') primary_award_id,
        upper(get_json_object(evidence_json,'$.title_from')) title_from
      FROM migration_manifest_v WHERE evidence_class={literal(NIH_CLASS)}""")
    # every observation now bound to a survivor (its own + the retired years'), with the fields the projection uses
    c.artifact("nih_obs", f"""SELECT b.stable_id,b.observation_key,b.is_direct,b.priority,b.source_rank,upper(regexp_replace(b.payload.funder_award_id,'\\\\s','')) number,
        b.payload.provenance,b.payload.display_name,b.payload.description,b.payload.lead_investigator,b.payload.co_lead_investigator,b.payload.investigators,
        b.payload.start_date,b.payload.end_date,b.payload.amount,b.payload.currency,b.payload.updated_date
      FROM {r}bindings_final b JOIN {r}nih_choice n USING(stable_id)""")
    c.artifact("nih_title_row", f"""SELECT o.* FROM {r}nih_obs o JOIN {r}nih_choice n USING(stable_id) WHERE o.number=n.title_from
      QUALIFY row_number() OVER (PARTITION BY o.stable_id ORDER BY o.source_rank,o.priority DESC,o.updated_date DESC NULLS LAST,o.observation_key)=1""")
    # A chosen year with no description (none, or a placeholder the final projection blanks) or no lead shows the newest ExPORTER year
    # that has one, by support year (a project's years share their start date). next_record.fill can't: it lends only across sources.
    # The investigators list is not lent: another year's list names that year's other investigators (row 59, 23 Dec).
    from build_awards import PLACEHOLDER_TEXTS, tuple_sql   # here, not at the top: build_awards imports nih_fold
    no_text = lambda x: f"coalesce(lower(trim({x})) IN {tuple_sql(PLACEHOLDER_TEXTS)},true)"
    newest = lambda name, col, has: c.artifact(name, f"""SELECT stable_id,{col} FROM {r}nih_obs
      WHERE is_direct AND provenance='nih_exporter' AND {has}
      QUALIFY row_number() OVER (PARTITION BY stable_id ORDER BY regexp_extract(number,'-([0-9]{{2}})',1) DESC,number DESC,observation_key)=1""")
    newest("nih_description", "description", f"NOT {no_text('description')}")
    newest("nih_lead", "lead_investigator", "lead_investigator IS NOT NULL")
    # sum: the bound ExPORTER fiscal-year rows, one per number; supplements and amendments are their own awards and count; no other
    # source adds to it; a sum of zero or less is no amount (as HHS TAGGS); a project with any bound year that has no cost gets no
    # amount (Rohan 11-19, option B, complete totals only: ExPORTER's FY1985-1999 files and intramural years before FY2007 carry
    # no cost, and a short total would look complete). CreateNIHAwards writes one raw row per number, under one
    # funder, and a re-ingest keeps its observation key, so the one-per-number pick drops nothing today: nih_amount_twin_years
    # counts what it drops if a producer ever binds a number twice.
    c.artifact("nih_year_cost", f"""SELECT observation_key,amount,currency FROM {r}nih_obs WHERE is_direct AND provenance='nih_exporter'
      QUALIFY row_number() OVER (PARTITION BY stable_id,number ORDER BY priority DESC,updated_date DESC NULLS LAST,observation_key)=1""")
    c.artifact("nih_span", f"""SELECT o.stable_id,min(o.start_date) start_date,max(o.end_date) end_date,sum(y.amount) amount_sum,
        count(DISTINCT y.currency) currencies,count_if(y.observation_key IS NOT NULL AND y.amount IS NULL) years_without_cost
      FROM {r}nih_obs o LEFT JOIN {r}nih_year_cost y USING(observation_key) GROUP BY o.stable_id""")
    c.count("nih_title_from_missing", f"(SELECT n.stable_id FROM {r}nih_choice n LEFT ANTI JOIN {r}nih_title_row t USING(stable_id) WHERE n.title_from IS NOT NULL) x")
    c.count("nih_amount_twin_years", f"""(SELECT o.observation_key FROM {r}nih_obs o LEFT ANTI JOIN {r}nih_year_cost y USING(observation_key)
      WHERE o.is_direct AND o.provenance='nih_exporter') x""")
    # projects whose sum misses a bound year that has no cost (ExPORTER's FY1985-1999 project files carry none): under sum they get no
    # amount, so this counts the totals option B withholds
    c.count("nih_amount_partial", f"(SELECT stable_id FROM {r}nih_span WHERE amount_sum>0 AND years_without_cost>0) x")
    # NIH publishes no cost before FY1985 (ExPORTER and RePORTER both start there), so a project that began before 1 Oct 1984 has
    # funded years no source shows: no sum either. A project with no start date is not held back. Counts the totals withheld.
    c.count("nih_amount_before_fy1985", f"""(SELECT stable_id FROM {r}nih_span WHERE amount_sum>0 AND years_without_cost=0
      AND start_date<{FY1985_START}) x""")
    title = s["title"] == "chosen_year"
    amount = {"null": "CAST(NULL AS DOUBLE)", "sum": f"CASE WHEN sp.currencies<=1 AND sp.amount_sum>0 AND sp.years_without_cost=0 AND {began_in_data('sp.start_date', FY1985_START)} THEN sp.amount_sum END", "elected": "a.amount"}[s["amount"]]
    pick = lambda col, shown=None: (f"CASE WHEN n.stable_id IS NOT NULL AND t.stable_id IS NOT NULL THEN {shown or 't.' + col} ELSE a.{col} END"
                                    if title else f"a.{col}")
    alternates = alternate_ids_on(c)
    c.artifact("awards_candidate_before_nih", _before_nih(r + "awards_candidate") if alternates else f"SELECT * FROM {r}awards_candidate")
    own_number = "coalesce(a.nih_unlisted_primary,a.funder_award_id)" if alternates else "a.funder_award_id"
    over = {
        "funder_award_id": f"CASE WHEN n.stable_id IS NOT NULL THEN n.primary_award_id ELSE {own_number} END",
        "display_name": pick("display_name"),
        "description": pick("description", f"CASE WHEN {no_text('t.description')} THEN coalesce(d.description,t.description) ELSE t.description END"),
        "lead_investigator": pick("lead_investigator", "coalesce(t.lead_investigator,l.lead_investigator)"),
        "co_lead_investigator": pick("co_lead_investigator"), "investigators": pick("investigators"),
        "start_date": "CASE WHEN n.stable_id IS NOT NULL THEN coalesce(sp.start_date,a.start_date) ELSE a.start_date END",
        "end_date": "CASE WHEN n.stable_id IS NOT NULL THEN coalesce(sp.end_date,a.end_date) ELSE a.end_date END",
        "start_year": "CASE WHEN n.stable_id IS NOT NULL AND sp.start_date IS NOT NULL THEN year(sp.start_date) ELSE a.start_year END",
        "end_year": "CASE WHEN n.stable_id IS NOT NULL AND sp.end_date IS NOT NULL THEN year(sp.end_date) ELSE a.end_year END",
        "amount": f"CASE WHEN n.stable_id IS NOT NULL THEN {amount} ELSE a.amount END",
    }
    exclude = ",".join(over) + (",nih_unlisted_primary" if alternates else "")
    c.artifact("awards_candidate", f"""SELECT a.* EXCEPT({exclude}),{",".join(f"{v} {k}" for k, v in over.items())}
      FROM {r}awards_candidate_before_nih a LEFT JOIN {r}nih_choice n ON n.stable_id=a.id
      LEFT JOIN {r}nih_title_row t ON t.stable_id=a.id LEFT JOIN {r}nih_span sp ON sp.stable_id=a.id
      LEFT JOIN {r}nih_description d ON d.stable_id=a.id LEFT JOIN {r}nih_lead l ON l.stable_id=a.id""")
    c.zero("NIH_PROJECTION_SAME_ROWS", f"""(SELECT id FROM {r}awards_candidate EXCEPT ALL SELECT id FROM {r}awards_candidate_before_nih)
      UNION ALL (SELECT id FROM {r}awards_candidate_before_nih EXCEPT ALL SELECT id FROM {r}awards_candidate)""")
    c.zero("NIH_PRIMARY_PUBLISHED", f"""SELECT a.id,a.funder_award_id,n.primary_award_id FROM {r}awards_candidate a JOIN {r}nih_choice n ON n.stable_id=a.id
      WHERE NOT (a.funder_award_id <=> n.primary_award_id)""")
    c.zero("NIH_SURVIVOR_FUNDER_PUBLISHED", f"""SELECT a.id,a.funder_id,s.pinned_funder_id FROM {r}awards_candidate a JOIN {r}nih_survivors s ON s.stable_id=a.id
      WHERE NOT (a.funder_id <=> s.pinned_funder_id)""")
    c.count("nih_projects_published", f"(SELECT a.id FROM {r}awards_candidate a JOIN {r}nih_choice n ON n.stable_id=a.id) x")
    if s["by_year"]:
        _nih_by_year(c, s["by_year"])
    if alternates:
        renamed = f"SELECT id FROM {r}awards_candidate_before_nih WHERE nih_unlisted_primary IS NOT NULL"
        # Listed survivors can already share a shown core with paper-side awards. Stop on two feed
        # records (even if neither is listed) or any collision involving an unlisted rename.
        shared = f"""SELECT a.funder_id,upper(regexp_replace(a.funder_award_id,'\\\\s','')) core,
            count_if(a.provenance='nih_exporter') feed,count_if(coalesce(a.provenance,'')<>'nih_exporter') other_sources,count(u.id) renamed
          FROM {r}awards_candidate a LEFT JOIN ({renamed}) u ON u.id=a.id
          WHERE a.funder_id IN {FAMILY_SQL} AND upper(regexp_replace(a.funder_award_id,'\\\\s','')) RLIKE '^[A-Z][A-Z0-9]{{2}}[A-Z]{{2}}[0-9]{{6}}$'
          GROUP BY 1,2 HAVING count(*)>1"""
        c.count("nih_core_shared_other_sources", f"(SELECT * FROM ({shared}) g WHERE feed=1 AND other_sources>0 AND renamed=0) x")
        c.zero("NIH_CORE_UNIQUE", f"SELECT * FROM ({shared}) g WHERE feed>=2 OR renamed>0")
        targets = f"(SELECT stable_id FROM {r}nih_choice UNION ALL {renamed})"
        _nih_alternate_ids(c, targets)
    # ExPORTER records of a folded project still served as their own award (not on the reviewed list, held tonight, or arrived after
    # it): their money is on their own record, not in the project's sum
    c.count("nih_amount_years_outside", f"""(SELECT DISTINCT a.id FROM {r}awards_candidate a
      JOIN (SELECT DISTINCT upper(get_json_object(evidence_json,'$.core')) core FROM migration_manifest_v WHERE evidence_class={literal(NIH_CLASS)}) m
        ON {STRICT_SQL.format(n='upper(a.funder_award_id)')}=m.core
      LEFT ANTI JOIN {r}nih_choice s ON s.stable_id=a.id
      WHERE a.provenance='nih_exporter' AND a.funder_id IN {FAMILY_SQL}) x""")


def _nih_by_year(c, source):
    """amounts_by_year for each NIH project record (oxjob #2326 decision 6): the year rows nih_year_cost sums, one entry each, with
    NIH's fiscal year and the year's own application number; supplements (S1) and amendments (A1) are their own entries. A year
    NIH publishes no cost for is listed with amount null. So whenever the project shows an amount, its list adds up to it exactly
    (same rows, same sum: NIH_BY_YEAR_ADDS_UP); a project held back (a year with no cost, or begun before FY1985) shows the
    years we hold. The fiscal year comes from the NIH feed by application number. An object path reads that object. A prefix
    reads every object the feed has written, and a number takes its year from the newest object that lists it with a year
    (modification time, then path). Where the newest object lists the number, that is its year, as when only the newest object
    was read; NIH re-dates a few numbers (contract modifications, interagency agreements, transfers: 44 of 2.35M between the
    2025 and 18 Nov 2026 files), and the newest year follows it. The Nightly reads the feed outside the Awards job's content
    gate, so a newer object the gate held, one cut short, or one landing after the 13:30 Awards run can't take a year away: a
    number it lacks keeps the year an older object gives it. A number no object lists is listed with year null;
    NIH_BY_YEAR_FISCAL_YEAR_FUSE stops the night when that is more than max(100, 1%) of the entries (a wrong feed), and
    NIH_FISCAL_YEAR_OBJECTS_FUSE when more than max(100, 1%) of the numbers change year between objects (a newer object with
    wrong years), so wrong years are never served quietly. nih_fiscal_year_objects_disagree counts those numbers."""
    r = c.r
    keep = "(subproject_id IS NULL OR trim(subproject_id)='') AND trim(coalesce(full_project_num,''))<>''"
    number = "upper(regexp_replace(full_project_num,'\\\\s',''))"
    if source.endswith("/"):
        # one row per (number, object): the object's year as before (max, with its count of distinct years); then the newest object's
        c.artifact("nih_fiscal_year", f"""SELECT number,max_by(fiscal_year,o) fiscal_year,max_by(fiscal_years,o) fiscal_years,
          count(DISTINCT fiscal_year) object_years
        FROM (SELECT {number} number,struct(_metadata.file_modification_time,_metadata.file_path) o,max(CAST(fy AS INT)) fiscal_year,
            count(DISTINCT CAST(fy AS INT)) fiscal_years
          FROM read_files({literal(source + "*.parquet")},format=>'parquet') WHERE {keep} AND fy IS NOT NULL GROUP BY 1,2)
        GROUP BY 1""")
        c.zero("NIH_FISCAL_YEAR_OBJECTS_FUSE", f"""SELECT n,t FROM (SELECT count_if(object_years>1) n,count(*) t FROM {r}nih_fiscal_year)
          WHERE n>greatest(100,0.01*t)""")
        c.count("nih_fiscal_year_objects_disagree", f"(SELECT number FROM {r}nih_fiscal_year WHERE object_years>1) x")
    else:
        c.artifact("nih_fiscal_year", f"""SELECT {number} number,max(CAST(fy AS INT)) fiscal_year,count(DISTINCT CAST(fy AS INT)) fiscal_years
          FROM read_files({literal(source)},format=>'parquet') WHERE {keep}
          GROUP BY 1""")
    c.artifact("nih_by_year", f"""SELECT o.stable_id id,transform(sort_array(collect_list(struct(coalesce(f.fiscal_year,9999) AS k,lower(o.number) AS n,
        f.fiscal_year,y.amount,y.currency))),x -> named_struct('year',x.fiscal_year,'amount',x.amount,'currency',x.currency,'funder_award_id',x.n)) amounts_by_year
      FROM {r}nih_obs o JOIN {r}nih_year_cost y USING(observation_key) LEFT JOIN {r}nih_fiscal_year f ON f.number=o.number
      GROUP BY o.stable_id""")
    # the list and the amount are built from the same rows, so this holds by construction today; it stops a later edit that lets
    # them drift apart (a project that shows an amount lists every year it sums, each with its cost). size(filter(...))=0, not
    # exists(...): walden's pinned sqlglot (30.27) turns exists into a subquery EXISTS that the DuckDB tests can't parse
    c.zero("NIH_BY_YEAR_ADDS_UP", f"""SELECT a.id,a.amount FROM {r}awards_candidate a JOIN {r}nih_choice n ON n.stable_id=a.id
      LEFT JOIN {r}nih_by_year b ON b.id=a.id
      WHERE a.amount IS NOT NULL AND NOT coalesce(size(filter(b.amounts_by_year,x -> x.amount IS NULL))=0
        AND abs(aggregate(b.amounts_by_year,0D,(t,x) -> t+x.amount)-a.amount)<0.005,false)""")
    c.zero("NIH_BY_YEAR_ONLY_PROJECTS", f"SELECT b.id FROM {r}nih_by_year b LEFT ANTI JOIN {r}nih_choice n ON n.stable_id=b.id")
    c.zero("NIH_BY_YEAR_FISCAL_YEAR_FUSE", f"""SELECT n,t FROM (SELECT count_if(e.year IS NULL) n,count(*) t
      FROM {r}nih_by_year LATERAL VIEW explode(amounts_by_year) x AS e) WHERE n>greatest(100,0.01*t)""")
    c.count("nih_by_year_projects", r + "nih_by_year")
    c.count("nih_by_year_entries", f"(SELECT explode(amounts_by_year) FROM {r}nih_by_year) x")
    c.count("nih_by_year_no_fiscal_year", f"(SELECT e FROM {r}nih_by_year LATERAL VIEW explode(amounts_by_year) t AS e WHERE e.year IS NULL) x")
    c.count("nih_by_year_no_cost", f"(SELECT e FROM {r}nih_by_year LATERAL VIEW explode(amounts_by_year) t AS e WHERE e.amount IS NULL) x")
    c.count("nih_fiscal_year_twice", f"(SELECT number FROM {r}nih_fiscal_year WHERE fiscal_years>1) x")


def _nih_alternate_ids(c, targets):
    """alternate_funder_award_ids for each NIH project record (oxjob #2326, IAMHRF ask 3). Every observation bound to the project
    tonight (its own year records, the retired years', and the paper-side spellings bound to it) gives its number as it was served,
    trimmed; the list keeps one spelling per number up to case (the smallest), leaves out the number the project shows, and is
    sorted. No judgement: the bindings already decide which project a number belongs to. A spelling that is a list or a sentence
    (ONE_NUMBER) stays in the bindings and off the list: it names other awards' numbers too. A number bound to two projects is on
    both lists, and an old number that is another award's shown number finds both (nih_alternate_ids_shared counts them)."""
    alternate_ids_list(c, "nih_alternate_ids", targets, "projects")


# A spelling holds one number: after trailing punctuation, at most 40 characters, no semicolon, and no comma once thousands groups
# ("CER-1511-32,910") are read out. 3 Dec: drops 8,338 of NIH's 3,017,344 (lists such as "R01HL114805, R01HL136431"), none of
# PCORI's 520 or HRB's 371 copies. RE2-safe (no lookahead), so the DuckDB tests run the same expression.
def one_number(x):
    s = f"regexp_replace({x},'[,;.\\\\s]+$','')"
    return f"(length({s})<=40 AND NOT {s} RLIKE ';' AND NOT regexp_replace({s},'[0-9],[0-9]{{3}}([^0-9]|$)','') RLIKE ',')"


def alternate_ids_list(c, name, targets, unit):
    """One alternate_funder_award_ids list, for the awards in `targets` (a relation with stable_id): every spelling bound to the
    award tonight, as _nih_alternate_ids says. Shared by the NIH projects and funder_twin's targets (funder_twin.alternate_ids).
    Gate <NAME>_SHAPE; counts <name>_<unit>, <name>_numbers, <name>_shared."""
    r = c.r; col = ALTERNATE_IDS
    c.artifact(name, f"""SELECT a.id,sort_array(collect_list(x.spelling)) {col}
      FROM {r}awards_candidate a JOIN (SELECT b.stable_id,lower(trim(b.payload.funder_award_id)) k,min(trim(b.payload.funder_award_id)) spelling
            FROM {r}bindings_final b JOIN {targets} n USING(stable_id)
            WHERE trim(coalesce(b.payload.funder_award_id,''))<>'' AND {one_number('trim(b.payload.funder_award_id)')}
            GROUP BY 1,2) x ON x.stable_id=a.id
      WHERE NOT (x.k <=> lower(trim(a.funder_award_id)))
      GROUP BY a.id""")
    # by construction today; stops a later edit that lists a non-target, the shown number, or one number twice
    c.zero(name.upper() + "_SHAPE", f"""SELECT l.id FROM {r}{name} l LEFT JOIN {r}awards_candidate a ON a.id=l.id
      LEFT JOIN {targets} n ON n.stable_id=l.id
      WHERE n.stable_id IS NULL OR size(l.{col})=0 OR size(l.{col})<>size(array_distinct(transform(l.{col},x -> lower(x))))
        OR array_contains(transform(l.{col},x -> lower(x)),lower(trim(a.funder_award_id)))""")
    c.count(f"{name}_{unit}", r + name)
    c.count(f"{name}_numbers", f"(SELECT explode({col}) FROM {r}{name}) x")
    c.count(f"{name}_shared", f"""(SELECT DISTINCT lower(e) k FROM {r}{name} LATERAL VIEW explode({col}) t AS e
      INTERSECT SELECT lower(trim(funder_award_id)) FROM {r}awards_candidate) x""")


# ---------- work_awards: link conservation on the night family pairs retire (same contract as uk_lineage.link_conservation) ----------
def link_conservation(c):
    """Tonight's family retirements, per listed class (NIH: artifacts nih_*, gates NIH_*; EU: eu_*, EU_*): no paper keeps a link to
    a retired record, and every paper that linked to one now links to its survivor (papers merged away tonight are counted as their
    surviving paper). Counts moved vs already-on-survivor. With parts on (award_relations.roll_up), a survivor that is a part of a
    grant has its links on the top-level award: the gates expect them there and read producers on the same award."""
    if getattr(c, "nih", False):
        _link_conservation(c, NIH_CLASS, "nih_", "NIH_")
    if _eu(c):
        _link_conservation(c, EU_CLASS, "eu_", "EU_")


def _link_conservation(c, cls, a, gate):
    r = c.r; live = c.outputs["work_awards"]; g = "concat('https://openalex.org/G',{})"
    c.artifact(a + "applied", award_relations.to_top(c, f"SELECT old_id loser_id,canonical_id target_id FROM {r}retirements_manifest WHERE evidence_class={literal(cls)}", "target_id"))
    wm = award_relations.top_relation(c, r + "work_matches")   # producers on the award their links land on
    # equality joins only: an IN(a,b) join against 60M links runs as a near cross product (dev 10-01: timed out at 9,000 s)
    ids = award_relations.with_parts(c, f"""SELECT {g.format('loser_id')} award_id FROM {r}{a}applied
      UNION ALL SELECT {g.format('target_id')} FROM {r}{a}applied""", r + a + "applied")   # and, with parts on, the targets' parts
    c.artifact(a + "award_ids", f"SELECT DISTINCT award_id FROM ({ids})")
    # parts: last night's link on a part (the first night with parts on) is read on its top-level award, where it is tonight
    c.artifact(a + "links_before", award_relations.to_top(c, f"""SELECT DISTINCT coalesce(sv.survivor_work_id,w.work_id) work_id,w.award.id award_id FROM {live} w
      JOIN {r}{a}award_ids i ON i.award_id=w.award.id
      LEFT JOIN {r}work_survivors sv ON sv.loser_work_id=w.work_id""", url="award_id"))
    c.artifact(a + "candidate_edges", f"""SELECT DISTINCT w.work_id,w.award.id award_id FROM {r}work_awards_candidate w
      JOIN {r}{a}award_ids i ON i.award_id=w.award.id""")
    c.zero(gate + "NO_LOSER_LINKS", f"SELECT e.* FROM {r}{a}candidate_edges e JOIN {r}{a}applied m ON e.award_id={g.format('m.loser_id')}")
    c.artifact(a + "missing_mapped", f"""SELECT DISTINCT b.work_id,{g.format('m.target_id')} award_id FROM {r}{a}links_before b
      JOIN {r}{a}applied m ON b.award_id={g.format('m.loser_id')}
      EXCEPT SELECT work_id,award_id FROM {r}{a}candidate_edges""")
    # a paper whose acknowledgement vanished upstream tonight is an explained removal; only links tonight's producers still
    # tie to the retired record or its project must survive (same contract as uk_lineage's supported checks)
    c.artifact(a + "supported", f"""SELECT DISTINCT wm.work_id,{g.format('x.target_id')} award_id FROM {wm} wm
      JOIN (SELECT loser_id id,target_id FROM {r}{a}applied UNION SELECT target_id,target_id FROM {r}{a}applied) x ON x.id=wm.stable_id
      EXCEPT SELECT * FROM ({list_legs.removed_pairs_sql(c)})""")   # a pinned SUPPRESS row is an explained removal
    c.zero(gate + "MAPPED_LINKS_PRESERVED", f"SELECT m.* FROM {r}{a}missing_mapped m LEFT SEMI JOIN {r}{a}supported s ON s.work_id=m.work_id AND s.award_id=m.award_id")
    if cls == EU_CLASS:
        # the survivor's own links stay too (registry_twin's REGISTRY_TWIN_TARGET_LINKS_PRESERVED contract): a target link missing
        # tonight is explained only when no producer makes it any more or a pinned SUPPRESS row removes it
        c.artifact(a + "missing_target", f"""SELECT b.* FROM {r}{a}links_before b JOIN (SELECT DISTINCT target_id FROM {r}{a}applied) m
          ON b.award_id={g.format('m.target_id')} EXCEPT SELECT work_id,award_id FROM {r}{a}candidate_edges""")
        c.artifact(a + "target_producers", f"""SELECT wm.work_id,{g.format('wm.stable_id')} award_id FROM {wm} wm
            JOIN (SELECT DISTINCT target_id FROM {r}{a}applied) t ON t.target_id=wm.stable_id
          UNION ALL SELECT x.work_id,x.award_id FROM ({list_legs.added_pairs_sql(c)}) x JOIN {r}{a}award_ids i ON i.award_id=x.award_id
          UNION ALL SELECT mv.work_id,{g.format('mv.stable_id')} FROM {r}work_links_moved mv
            JOIN (SELECT DISTINCT target_id FROM {r}{a}applied) t ON t.target_id=mv.stable_id WHERE mv.work_id<>mv.original_work_id""")
        c.zero(gate + "TARGET_LINKS_PRESERVED", f"""SELECT e.* FROM {r}{a}missing_target e LEFT SEMI JOIN {r}{a}target_producers p
          ON p.work_id=e.work_id AND p.award_id=e.award_id
          LEFT ANTI JOIN ({list_legs.removed_pairs_sql(c)}) s ON s.work_id=e.work_id AND s.award_id=e.award_id""")
    c.counts[a + "explained_removals"] = int(c.sql(f"""SELECT count(*) n FROM {r}{a}missing_mapped m
      LEFT ANTI JOIN {r}{a}supported s ON s.work_id=m.work_id AND s.award_id=m.award_id""").collect()[0].n)
    row = c.sql(f"""WITH marks AS (
        SELECT b.work_id,m.target_id,1 l,0 t FROM {r}{a}links_before b JOIN {r}{a}applied m ON b.award_id={g.format('m.loser_id')}
        UNION ALL SELECT b.work_id,m.target_id,0,1 FROM {r}{a}links_before b JOIN {r}{a}applied m ON b.award_id={g.format('m.target_id')}),
      e AS (SELECT work_id,target_id,max(l) l,max(t) t FROM marks GROUP BY 1,2)
      SELECT (SELECT count(*) FROM {r}{a}applied) pairs,count_if(l=1 AND t=0) moved,count_if(l=1 AND t=1) deduplicated FROM e""").collect()[0]
    for k in ("pairs", "moved", "deduplicated"):
        c.counts[a + k] = int(row[k])


# ---------- new year records and first listings: the daily list batch (oxjob #2326) ----------
# AppendNihYears (job Produce NIH PubMed Relinks, 22:30 UTC) appends one nih-years-<UTC date> batch before
# Nightly Grants binds the list. The night re-proves and holds it like any batch and never writes the list.
YEARS_BATCH_PREFIX = "nih-years-"
YEARS_MAX_ROWS = 50000                     # the append's fuse ceiling: a day with more stops, nothing written (5 Dec backlog 36,024)
YEARS_SOURCE = "nih_fold.years_batch: an NIH feed record of a project the list folds, into that project (oxjob #2326)"
FIRST_SOURCE = "nih_fold.years_batch: first listing of an NIH feed project, into its earliest served year (oxjob #2326)"
YEARS_RELATIONS = {"manifest": "openalex.awards.award_migration_manifest", "awards": "openalex.awards.openalex_awards",
                   "entities": "openalex.awards.award_entities", "transitions": "openalex.awards.award_state_transitions",
                   "feed": "read_files('s3://openalex-ingest/awards/nih_reporter/*.parquet',format=>'parquet')"}


def _years_candidates(manifest, awards, entities, transitions, feed):
    """Shared by the batch and its survivor check. Re-elect first targets from the inputs, never from batch evidence.

    The feed supplies dates and ranking fields, never additional members. Use the newest object that gives the
    number a fiscal year. Among direct dated years, min(id) keeps the earliest served ID. QUALIFY picks only
    the title source, in #1875's NEWEST_FY order.
    """
    # Check #1875's support-year restart across the core's feed history, including years no longer served: every (form, fy) of
    # every feed object that gives a support year. Rank on the latest object per number. Only served IDs can win.
    return f"""{_project_members(manifest, awards, transitions, entities)},
      projects AS (SELECT core FROM members GROUP BY core HAVING count(DISTINCT id)>=2 AND count(DISTINCT funder_id)=1),
      feed_years AS (SELECT coalesce(nullif(upper(trim(core_project_num)),''),{core('full_project_num')}) core,
          upper(regexp_replace(full_project_num,'\\\\s','')) form,CAST(fy AS INT) fy,
          CAST(application_id AS BIGINT) app,try_cast(support_year AS INT) support_year,
          _metadata.file_modification_time modified,_metadata.file_path path
        FROM {feed} WHERE nullif(trim(subproject_id),'') IS NULL AND fy IS NOT NULL),
      fiscal AS (SELECT f.* FROM feed_years f JOIN projects p ON p.core=f.core
        QUALIFY dense_rank() OVER (PARTITION BY f.form ORDER BY f.modified DESC,f.path DESC)=1),
      supported AS (SELECT DISTINCT f.core,f.form,f.fy,f.support_year FROM feed_years f JOIN projects p ON p.core=f.core
        WHERE f.support_year IS NOT NULL),
      restarts AS (SELECT core,count_if(coalesce(fy-prev_fy>=10 AND support_year<prev_support,false)) resets
        FROM (SELECT *,lag(fy) OVER (PARTITION BY core ORDER BY fy,form,support_year) prev_fy,
            lag(support_year) OVER (PARTITION BY core ORDER BY fy,form,support_year) prev_support FROM supported) s GROUP BY core),
      dated AS (SELECT *,regexp_extract({norm('form')},'-([0-9]{{2}})',1) budget_yr FROM fiscal),
      checked AS (SELECT d.*,coalesce(r.resets,0) resets FROM dated d LEFT JOIN restarts r ON r.core=d.core),
      first_targets AS (SELECT a.core,min(a.id) OVER (PARTITION BY a.core) target_id,a.form title_from,a.funder_id
        FROM checked f JOIN members a ON a.core=f.core AND a.form=f.form
        WHERE f.resets=0 AND a.entity_kind='DIRECT' AND {year_record('a.form')}
        QUALIFY row_number() OVER (PARTITION BY a.core ORDER BY f.fy DESC,f.budget_yr DESC,f.app DESC,a.id)=1)"""


def years_batch_sql(batch_id, manifest=YEARS_RELATIONS["manifest"], awards=YEARS_RELATIONS["awards"],
                    entities=YEARS_RELATIONS["entities"], transitions=YEARS_RELATIONS["transitions"], feed=YEARS_RELATIONS["feed"]):
    """Keep the listed project's choices (#2326), or list an unseen core under its earliest served direct year.
    Even an ambiguous live core is listed, so it can never enter first_targets."""
    return f"""{_years_candidates(manifest, awards, entities, transitions, feed)},
      t AS (SELECT core,min(target_id) target_id,count(DISTINCT target_id) n_targets,
          min(get_json_object(evidence_json,'$.primary_award_id')) primary_award_id,count(DISTINCT get_json_object(evidence_json,'$.primary_award_id')) n_primary,
          min(get_json_object(evidence_json,'$.title_from')) title_from,count(DISTINCT coalesce(get_json_object(evidence_json,'$.title_from'),'')) n_title,
          min(get_json_object(evidence_json,'$.project_funder_id')) project_funder_id,count(DISTINCT coalesce(get_json_object(evidence_json,'$.project_funder_id'),'')) n_pf,
          count(DISTINCT get_json_object(evidence_json,'$.project_funder_id')) n_pf_real,
          min(get_json_object(evidence_json,'$.target_funder_id')) target_funder_id,
          CASE WHEN count_if(get_json_object(evidence_json,'$.survivor_rule')='earliest_served')>0
               THEN 'earliest_served' ELSE 'newest' END survivor_rule
        FROM live GROUP BY 1),
      targets AS (SELECT core,target_id,primary_award_id,title_from,CAST(target_funder_id AS BIGINT) target_funder_id,
          CAST(project_funder_id AS BIGINT) project_funder_id,survivor_rule,false first_listing FROM t
        WHERE t.n_targets=1 AND t.n_primary=1 AND t.n_title=1 AND (t.n_pf=1 OR (t.n_pf=2 AND t.n_pf_real=1))
        UNION ALL SELECT core,target_id,core,title_from,funder_id,funder_id,'earliest_served',true FROM first_targets)
      SELECT a.id loser_id,t.target_id,{literal(NIH_CLASS)} evidence_class,{literal(batch_id)} batch_id,
        to_json(named_struct('core',t.core,'primary_award_id',t.primary_award_id,'title_from',t.title_from,
          'loser_award_id',a.funder_award_id,'loser_class',CASE WHEN NOT t.first_listing THEN 'year_record'
            WHEN a.form=a.core THEN 'bare_core' WHEN a.form RLIKE '^[1-9]' AND substr(a.form,2)=a.core THEN 'type_no_suffix'
            ELSE 'year_suffixed' END,
          'loser_funder_id',a.funder_id,'target_funder_id',t.target_funder_id,'survivor_rule',t.survivor_rule,'scope','all',
          'project_funder_id',t.project_funder_id,'admitted_by',CASE WHEN t.first_listing THEN 'exporter_record' END,
          'source',CASE WHEN t.first_listing THEN {literal(FIRST_SOURCE)} ELSE {literal(YEARS_SOURCE)} END)) evidence_json
      FROM eligible a JOIN targets t ON t.core=a.core AND t.target_id<>a.id"""


def years_batch_gates(batch, manifest=YEARS_RELATIONS["manifest"], awards=YEARS_RELATIONS["awards"],
                      entities=YEARS_RELATIONS["entities"], transitions=YEARS_RELATIONS["transitions"], feed=YEARS_RELATIONS["feed"]):
    """[(name, query)]: each query returns one row with n, and every n must be 0 before the batch is appended (the hand batches'
    gates G1-G9, nih-per-year-1130/attach/sql/gates.sql and nih-part-of-1207/years01). G5, the live list's own funder variants,
    was informational there and is not a gate; G9 compares only rows that carry a project funder (a blank one means the night pins
    the survivor's current funder, as for the listed rows)."""
    cls = literal(NIH_CLASS)
    loser_no = "get_json_object(b.evidence_json,'$.loser_award_id')"
    pf = "CAST(get_json_object(b.evidence_json,'$.project_funder_id') AS BIGINT)"
    # A first listing has no historical target. Extend the reference set only with independently re-elected
    # targets for that core, and check each new pair against its served member and exact choice.
    target_list = f"""{_years_candidates(manifest, awards, entities, transitions, feed)},
      target_list AS (SELECT b.target_id,{cls} evidence_class FROM {batch} b
        LEFT JOIN (SELECT DISTINCT target_id,core FROM live) m
          ON m.target_id=b.target_id AND m.core=get_json_object(b.evidence_json,'$.core')
        LEFT JOIN members a ON a.id=b.loser_id
        LEFT JOIN first_targets t ON t.core=a.core AND t.target_id=b.target_id AND {loser_no}=a.funder_award_id
          AND get_json_object(b.evidence_json,'$.core')=t.core AND get_json_object(b.evidence_json,'$.primary_award_id')=t.core
          AND get_json_object(b.evidence_json,'$.title_from')=t.title_from AND {pf}=t.funder_id
          AND get_json_object(b.evidence_json,'$.survivor_rule')='earliest_served'
        GROUP BY b.target_id HAVING count(*)=count_if(b.evidence_class={cls} AND (m.target_id IS NOT NULL OR t.target_id IS NOT NULL)))"""
    return [
        ("ONE_ROW_PER_LOSER", f"SELECT count(*)-count(DISTINCT loser_id)+count_if(loser_id=target_id) n FROM {batch}"),
        ("ALREADY_A_LOSER", f"""SELECT count(*) n FROM (SELECT b.loser_id FROM {batch} b JOIN {manifest} m ON m.loser_id=b.loser_id
          UNION ALL SELECT b.loser_id FROM {batch} b JOIN {manifest} m ON m.loser_id=b.target_id) x"""),
        ("LOSER_ALREADY_A_TARGET", f"SELECT count(*) n FROM {batch} b JOIN (SELECT DISTINCT target_id FROM {manifest}) m ON m.target_id=b.loser_id"),
        ("TARGET_NOT_A_LISTED_NIH_SURVIVOR", f"""{target_list}
          SELECT count(*) n FROM (SELECT DISTINCT target_id FROM {batch}) b
          LEFT ANTI JOIN (SELECT DISTINCT target_id FROM target_list WHERE evidence_class={cls}) m ON m.target_id=b.target_id"""),
        ("NOT_ACTIVE", f"""SELECT count(*) n FROM {batch} b LEFT JOIN {entities} t ON t.stable_id=b.target_id
          LEFT JOIN {entities} l ON l.stable_id=b.loser_id WHERE NOT (t.status<=>'ACTIVE' AND l.status<=>'ACTIVE')"""),
        ("NUMBER_NOT_THE_CORE", f"SELECT count(*) n FROM {batch} b WHERE NOT ({core(loser_no)}<=>get_json_object(b.evidence_json,'$.core'))"),
        ("LOSER_NOT_THE_NIH_FEED", f"""SELECT count(*) n FROM {batch} b LEFT JOIN {awards} o ON o.id=b.loser_id
          WHERE NOT coalesce(o.provenance='nih_exporter' AND o.funder_id IN {FAMILY_SQL},false)"""),
        ("FUNDER_NOT_THE_TARGETS", f"""SELECT count(*) n FROM {batch} b JOIN {entities} e ON e.stable_id=b.target_id
          WHERE {pf} IS NOT NULL AND NOT ({pf}<=>e.funder_id)"""),
    ]
