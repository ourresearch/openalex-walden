"""Each mention's final answer, for the readers (oxjob #2373, round 6): funder_mention_resolution from the resolver's rules
(funder_resolver_rules: first pass + second pass) and the matcher's stored answers (funder_name_answers).

Precedence, per mention:
1. The rules decide alone when the answer rests on the mention or on a reviewed list, not on its name alone:
   - a deposit ROR (DataCite, decision 6): its answer, or its hold when the ROR and a clean name disagree;
   - the funder's own grant-DOI prefix, answering or confirming;
   - the reviewed name table;
   - a MEDLINE agency code ("NCI NIH HHS"): NLM's own vocabulary, read by the second pass's agency-code rule;
   - a reviewed hold other than generic ambiguity.
   Edits to name_match_holds.csv and funder_name_table.csv therefore apply to names already answered.
1b. A name two or more funders own (by its name key), when a grant number written under it is in exactly one of those
   owners' own records (funder_registry_keys, keyed by award_norm_key), or in a lineage descendant's of exactly one of them
   (NIGMS's number under "NIH" is NIH's), and in no other funder's: that owner, for this mention
   alone ('number owner'; switch number_owner), unless the answer the mention gets without it is served and in the same
   catalogue family (funder_resolver_catalogue.family_id: lineage and same-ROR records, transitively) and the same country
   (a funder with no country counts as the same); a held answer (the rules' funder held as global_name_ambiguity when the
   matcher is unsure) is no answer. Weak numbers (award_id_is_weak, or under 5 letters and digits) decide nothing,
   nor does a number two owners hold. "NIH R01 CA123456" on a Norwegian paper is the US NIH whatever the name's stored answer.
   A paper-text name counts the owners of the keep-list string inside it too (funder_mention_context.list_string): "US NIH
   R01 EY019470" is NIH's.
1c. A paper-text mention with a sentence key (funder_mention_signature, switch sentence_picker; sentence.py): the stored answer
   for (its name key, its 's:' key) when the picker has given one; while it has not, the mention waits (no answer, hold
   'awaiting_matcher', matcher_status null, so the tagger keeps the claim queued) rather than take the name's answer for good.
   An 's:' answer the picker was unsure of, or whose asks failed, gives way to the name-level answer of step 2. A mention with
   no row in that table (every deposit, PubMed, Europe PMC and grant-record mention, and paper text whose sentence tells the
   owners nothing apart) never reads an 's:' answer: ctx_match cannot match one.
1d. A paper-text claim on a shared name, staged on or after the claim verdicts' start date (switch claim_verdicts; claims.py,
   its own job after Funder Names): the newest verdict for the mention at its current inputs (claim_scope_sql, the one
   definition of "in scope" for this step and the job). A match on a served funder, none or not_a_funder decide it ('claim
   verdict'); no verdict yet, or fewer than three failed asks, and it waits (no funder, hold 'awaiting_matcher', matcher_status
   null): the normal first night, since the job runs after this statement. An unsure verdict, three failed asks or a funder no
   longer served give way to step 2. Deposits, paper text whose name one funder owns, mentions the rules decide (step 1) and
   claims staged before the start date never read a verdict.
2. Otherwise the matcher's stored answer for the name in this context: a funder tonight's catalogue serves (merged or removed
   funders are not served from an old answer), or a decided no-answer (held, none, not a funder).
3. Otherwise the rules' answer, but only from the stronger rules (STRONG_PATHS): for a name the matcher has not answered yet, one
   it was unsure of (two identical catalogue records), one whose asks failed, or one with no candidates. The second pass's
   weaker rules (named inside, loose, typo...) wait for the matcher (hold 'awaiting_matcher'): the readers never remove a link,
   so a weak answer published tonight could not be taken back when the matcher disagrees tomorrow.
The rules' own answer stays beside it (rules_funder_id, rules_path, rules_hold) for audit and undo checks.
"""

import re

from . import decide as D
from . import sentence as SP
from .nightly import answers_home, companies, ctx_match

KEEP_PATHS = ("ROR", "grant DOI", "name table", "agency code")
REVIEWED_HOLDS = ("predecessor_programme_scope", "country_ambiguous_alias")
# first-pass name rules, the reviewed lookup, the funder's own identifiers, the tie-breaker's confirmations
STRONG_PATHS = ("exact", "variant", "hierarchy", "reviewed", "twin", "programme", "ROR", "grant DOI", "name table", "country",
                "one funder", "in the registry", "fits the format")
NO_ANSWER_DECIDERS = ("llm_failed", "no_candidates")


def number_owner_sql(mentions, numbers, names, registry, context=None, name_key_fn=None, lineage=None):
    """Per mention of a name two or more funders own: the one owner a number written under it belongs to (fid), when exactly
    one does. A number belongs to an owner when it is in that owner's own records, or (lineage, funder_resolver_lineage) in
    the records of one of its lineage descendants that is not itself an owner of the name: "NIH R35GM147004" is in NIGMS's
    records, so it is NIH's, and the answer is NIH, the funder the name prints. Never a parent's or a sibling's number; a
    number two owners' descendants hold decides nothing. A number that a funder outside the owners and their descendants also
    lists, by its own key or by the bare letters and digits, decides nothing. With context (funder_mention_context) and
    name_key_fn, a paper-text mention also counts the owners of the keep-list string found inside its printed name ("US NIH"
    carries "NIH"; "US NIH" itself has no owner): its numbers are looked up under both names' owners, and still decide only
    when exactly one owner holds them. Only mentions with an ambiguous name and a number of 5+ letters and digits reach the
    number functions (keyed by the funder whose records are searched), and funder_registry_keys is read once, cut to the keys
    those numbers could match. (The number functions sit in a plain SELECT: Databricks refuses a SQL function in a join.)"""
    g = "lower(regexp_replace({}, '[^A-Za-z0-9]', ''))"
    # the list string's name key, in a plain SELECT (the key function, like the number functions, stays out of joins)
    mk = (f"""lsk AS (SELECT x.mention_id, {name_key_fn}(trim(x.list_string)) name_key FROM {context} x
        WHERE trim(coalesce(x.list_string, '')) <> '' AND x.mention_id IN (SELECT mention_id FROM {numbers})),
mk AS (SELECT mention_id, name_key FROM {mentions}
       UNION ALL SELECT l.mention_id, l.name_key FROM lsk l JOIN {mentions} f ON f.mention_id = l.mention_id
       WHERE f.source = 'fulltext' AND l.name_key <> coalesce(f.name_key, '')),
""" if context and name_key_fn else "")
    desc = (f"""
        UNION SELECT o.name_key, o.funder_id, l.funder_id FROM own o JOIN amb ON amb.name_key = o.name_key
        JOIN {lineage} l ON l.ancestor_id = o.funder_id
        WHERE l.funder_id <> l.ancestor_id AND NOT EXISTS (SELECT 1 FROM own x WHERE x.name_key = o.name_key AND x.funder_id = l.funder_id)"""
            if lineage else "")
    return f"""own AS (SELECT DISTINCT name_key, funder_id FROM {names} WHERE name_key <> ''),
amb AS (SELECT name_key FROM own GROUP BY name_key HAVING count(*) >= 2),
hold AS (SELECT o.name_key, o.funder_id, o.funder_id holder FROM own o JOIN amb ON amb.name_key = o.name_key{desc}),
{mk}cand AS (SELECT n.mention_id, m.name_key, n.award_id, {g.format('n.award_id')} g FROM {numbers} n
         JOIN {'mk' if mk else mentions} m ON m.mention_id = n.mention_id JOIN amb ON amb.name_key = m.name_key
         WHERE length({g.format('n.award_id')}) >= 5),
nx AS (SELECT c.mention_id, c.name_key, c.g, h.funder_id, h.holder, openalex.awards.award_norm_key(h.holder, c.award_id, 'paper') award_key,
         coalesce(openalex.awards.award_id_is_weak(h.holder, c.award_id), false) weak
       FROM cand c JOIN hold h ON h.name_key = c.name_key),
reg AS (SELECT DISTINCT funder_id, award_key, {g.format('award_key')} g FROM {registry}
        WHERE {g.format('award_key')} IN (SELECT g FROM nx UNION SELECT {g.format('award_key')} FROM nx WHERE award_key IS NOT NULL)),
hit AS (SELECT nx.mention_id, nx.name_key, nx.g, nx.funder_id FROM nx
        JOIN reg k ON k.funder_id = nx.holder AND k.award_key = nx.award_key WHERE NOT nx.weak),
alien AS (SELECT DISTINCT h.mention_id, h.g FROM hit h JOIN reg k ON k.g = h.g
          WHERE NOT EXISTS (SELECT 1 FROM hold o WHERE o.name_key = h.name_key AND o.holder = k.funder_id)),
num AS (SELECT h.mention_id, max(h.funder_id) fid FROM hit h
        WHERE NOT EXISTS (SELECT 1 FROM alien x WHERE x.mention_id = h.mention_id AND x.g = h.g)
        GROUP BY h.mention_id HAVING count(DISTINCT h.funder_id) = 1),"""


# the claim verdicts (step 1d): what a verdict's inputs hash names; the picker's prompt, unchanged
CLAIM_VERSION = f"c1/{D.LLM_ENDPOINT}/{SP.PICK_VERSION}"


def rules_decide_sql():
    """Step 1: the rules (alias r) decide alone (a deposit ROR, a reviewed hold, the name table, a grant DOI, an agency code)."""
    return (f"(r.ror_funder_id IS NOT NULL OR r.hold_reason IN {REVIEWED_HOLDS} OR (r.funder_id IS NOT NULL AND r.hold_reason IS NULL"
            f" AND (r.resolution_path IN {KEEP_PATHS} OR coalesce(r.confirmed_by, '') = 'grant DOI')))")


def fallback_sql():
    """Step 3's test on the name-level answer row a (and c, the catalogue row of its funder): not asked, unsure, no answer, or a
    funder tonight's catalogue does not serve."""
    return (f"(a.decider IS NULL OR (a.decider = 'llm' AND a.status = 'unsure') OR a.decider IN {NO_ANSWER_DECIDERS}"
            f" OR (a.fid IS NOT NULL AND c.funder_id IS NULL))")


def strong_sql():
    return f"(r.resolution_path IN {STRONG_PATHS} OR coalesce(r.confirmed_by, '') = 'grant DOI')"


NO_KEEP = "(SELECT CAST(NULL AS STRING) name, CAST(NULL AS STRING) id FROM (SELECT 1 one) z WHERE false)"


def claim_scope_sql(rules, mentions, context, names, name_key_fn, author_countries, catalogue, claims, since, answers, keep=None):
    """CTEs ending in cs(mention_id, work_id, name_key, arm, owners, acc, cc, found_at, inputs_sha): the claims step 1d judges,
    the ONE definition final_sql and the verdicts job (claims.py) share. A paper-text mention ('fulltext') with a context row
    holding a sentence, first found (claims.found_at, the tagger's queue) on or after `since`, that the rules do not decide
    (step 1), and one of:
      a  'shared':  its printed name or keep-list string is owned by two or more funders (by name key, as step 1b takes them);
                    candidates: those owners;
      b  'moved':   its keep-list string has the keep list's id (keep: openalex.common.funder_names_keep, name = the string)
                    and the name-level answer is a served funder other than that id; candidates: the keep-list id, that
                    answer, the printed name's owners;
      c  'dropped': its keep-list string has a keep-list id and the name-level answer is none or not_a_funder; candidates: the
                    keep-list id and the printed name's owners.
    The name-level answer is computed here from the same answers join and step-3 test final_sql uses, so the job and final.py
    agree by construction. On paper text the keep list's pair moves or leaves only on the claim's own evidence (a number in
    one candidate's records: each reader applies the number owner itself; or a verdict on its sentence). inputs_sha hashes
    everything the verdict depends on except the paper's title: the prompt version, the name key, the raw sentence, the
    authors' countries among the candidates' countries, the candidates (sorted ids; the prompt's order follows works counts)."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", since or ""):
        raise ValueError(f"claim verdicts: since must be a date YYYY-MM-DD, got {since!r}")
    return f"""cs_own AS (SELECT DISTINCT name_key, funder_id FROM {names} WHERE name_key <> ''),
cs_x AS (SELECT mention_id, sentence, list_string, {name_key_fn}(trim(list_string)) ls_key FROM {context} WHERE trim(coalesce(sentence, '')) <> ''),
cs_f AS (SELECT mention_id, min(found_at) found_at FROM {claims} GROUP BY mention_id),
cs_m AS (SELECT f.mention_id, f.work_id, f.name_key, x.sentence, x.list_string, x.ls_key, cf.found_at FROM {mentions} f
         JOIN cs_x x ON x.mention_id = f.mention_id JOIN cs_f cf ON cf.mention_id = f.mention_id JOIN {rules} r ON r.mention_id = f.mention_id
         WHERE f.source = 'fulltext' AND trim(coalesce(f.funder_name, '')) <> '' AND cf.found_at >= DATE'{since}'
           AND NOT coalesce({rules_decide_sql()}, false)),
cs_po AS (SELECT DISTINCT m.mention_id, o.funder_id FROM cs_m m JOIN cs_own o ON o.name_key = m.name_key),
cs_o AS (SELECT mention_id, funder_id FROM cs_po
         UNION SELECT m.mention_id, o.funder_id FROM cs_m m JOIN cs_own o ON o.name_key = m.ls_key),
cs_g AS (SELECT mention_id FROM cs_o GROUP BY mention_id HAVING count(DISTINCT funder_id) >= 2),
cs_k AS (SELECT name, min(kid) kid FROM (SELECT name, try_cast(regexp_extract(id, 'F([0-9]+)', 1) AS BIGINT) kid FROM {keep or NO_KEEP} kl) kk
         WHERE kid IS NOT NULL GROUP BY name HAVING count(DISTINCT kid) = 1),
cs_wc AS (SELECT work_id, array_sort(collect_set(country_code)) cc FROM {author_countries}
          WHERE country_code IS NOT NULL AND work_id IN (SELECT work_id FROM cs_m) GROUP BY work_id),
cs_na AS (SELECT m.mention_id, a.funder_ids, try_element_at(a.funder_ids, 1) fid, a.status, a.decider FROM cs_m m
          LEFT JOIN cs_wc w ON w.work_id = m.work_id JOIN {answers} a ON a.name_key = m.name_key AND {ctx_match('a', 'coalesce(w.cc, array())')}
          QUALIFY row_number() OVER (PARTITION BY m.mention_id ORDER BY a.run_at DESC, a.context_key) = 1),
cs_base AS (SELECT m.mention_id, k.kid,
              CASE WHEN {fallback_sql()} THEN CASE WHEN {strong_sql()} AND r.hold_reason IS NULL THEN r.funder_id END
                   WHEN a.decider LIKE 'held%' THEN NULL ELSE a.fid END fid,
              coalesce(NOT {fallback_sql()} AND a.status IN ('none', 'not_a_funder'), false) gone
            FROM cs_m m JOIN cs_k k ON k.name = m.list_string JOIN {rules} r ON r.mention_id = m.mention_id
            LEFT JOIN cs_na a ON a.mention_id = m.mention_id LEFT JOIN {catalogue} c ON c.funder_id = a.fid
            WHERE NOT EXISTS (SELECT 1 FROM cs_g g WHERE g.mention_id = m.mention_id)),
cs_bc AS (SELECT mention_id, kid, fid, CASE WHEN gone THEN 'dropped' ELSE 'moved' END arm FROM cs_base
          WHERE gone OR (fid IS NOT NULL AND fid <> kid)),
cs_cand AS (SELECT o.mention_id, o.funder_id FROM cs_o o JOIN cs_g g ON g.mention_id = o.mention_id
            UNION SELECT mention_id, kid FROM cs_bc
            UNION SELECT mention_id, fid FROM cs_bc WHERE arm = 'moved'
            UNION SELECT p.mention_id, p.funder_id FROM cs_po p JOIN cs_bc b ON b.mention_id = p.mention_id),
cs_arm AS (SELECT mention_id, 'shared' arm FROM cs_g UNION ALL SELECT mention_id, arm FROM cs_bc),
cs_ow AS (SELECT mention_id, array_sort(collect_set(CAST(funder_id AS STRING))) owners FROM cs_cand GROUP BY mention_id),
cs_oc AS (SELECT o.mention_id, array_sort(collect_set(country_code)) occ FROM cs_cand o
          JOIN (SELECT funder_id, country_code FROM {catalogue} WHERE country_code IS NOT NULL) c ON c.funder_id = o.funder_id GROUP BY o.mention_id),
cs_a AS (SELECT m.mention_id, m.work_id, m.name_key, m.sentence, m.found_at, ar.arm, g.owners, coalesce(w.cc, array()) cc,
           array_sort(array_intersect(coalesce(w.cc, array()), coalesce(oc.occ, array()))) acc
         FROM cs_m m JOIN cs_arm ar ON ar.mention_id = m.mention_id JOIN cs_ow g ON g.mention_id = m.mention_id
         LEFT JOIN cs_oc oc ON oc.mention_id = m.mention_id LEFT JOIN cs_wc w ON w.work_id = m.work_id),
cs AS (SELECT mention_id, work_id, name_key, arm, owners, acc, cc, found_at,
         sha2(concat_ws(chr(31), '{CLAIM_VERSION}', name_key, sentence, array_join(acc, ','), array_join(owners, ',')), 256) inputs_sha
       FROM cs_a),"""


def final_sql(rules, mentions, author_countries, answers, target, catalogue, numbers=None, names=None, registry=None,
              number_owner=True, signature=None, sentence_picker=False, context=None, name_key_fn=None, lineage=None,
              claim_verdicts=False, verdicts=None, claims=None, since=None, keep_list=None, abroad_single_owner=False, ror=None,
              authorships=None):
    """number_owner (step 1b) needs numbers, names (funder_resolver_names) and registry (funder_registry_keys), and lineage
    (funder_resolver_lineage) for the owners' descendants' records (number_owner_sql). The number
    owner decides only when the mention has no served answer without it (no funder, or a funder that would carry a hold: a
    rules answer held as global_name_ambiguity when the matcher is unsure is not an answer), or when it is in another catalogue
    family than that answer (family_id: a funder with its lineage parents and children and its same-ROR records, joined
    through each other) or, in the same family, in another country (a funder with no country counts as the same country):
    families can join unrelated bodies across countries (NSFC with the US DOE, the Commission with France's ANR).
    The readers only add links, so moving "European Research Council" to its H2020 or Horizon Europe programme record would
    add a near-duplicate funder. sentence_picker (step 1c) needs signature (funder_mention_signature): off, or its table not
    given, its SQL is not written at all, so the statement is the one before the step existed. claim_verdicts (step 1d) needs
    verdicts (funder_claim_verdicts), claims (the tagger's queue, for found_at), since, context, names, name_key_fn and keep_list
    (openalex.common.funder_names_keep; without it only the shared-name arm is in scope); off,
    its SQL is not written at all either."""
    num = number_owner and numbers and names and registry
    sent = bool(sentence_picker and signature)
    cv = bool(claim_verdicts)
    if cv and sent:
        raise ValueError("final answers: sentence_picker and claim_verdicts are two answers to one question; switch one off")
    if cv and not (verdicts and claims and context and names and name_key_fn):
        raise ValueError("final answers: claim_verdicts needs verdicts, claims, context, names and name_key_fn")
    rules_decide = rules_decide_sql()
    fallback = fallback_sql()
    why = (f"CASE WHEN a.decider IS NULL THEN 'not asked yet' WHEN a.status = 'unsure' THEN 'matcher unsure'"
           f" WHEN a.decider IN {NO_ANSWER_DECIDERS} THEN concat('matcher ', a.decider) ELSE 'matcher funder not served' END")
    strong = strong_sql()
    # abroad_single_owner: a '*' single-owner answer stops at the owner's border (ctx_match), and a rules fallback whose funder is
    # abroad (no author from its country, the authors' countries known) waits for the matcher instead of serving: the rules' exact
    # name match would give the same owner. Off, these pieces are empty: the statement is the one before the switch existed.
    # Not for a company (ROR type), nor on a paper with more than BIG_AUTHORS authors: its few known countries (cca empty) are
    # no evidence of 'abroad' (a CMS paper's national agencies).
    ab = bool(abroad_single_owner)
    if ab and not (ror and authorships):
        raise ValueError("final answers: abroad_single_owner needs ror and authorships")
    ans = answers_home(answers, catalogue, ror) if ab else answers
    if ab:
        strong = (f"({strong} AND NOT (nullif(rc.country_code, '') IS NOT NULL AND try_element_at(mm.cca, 1) IS NOT NULL"
                  f" AND NOT array_contains(mm.cca, rc.country_code) AND rco.funder_id IS NULL))")
    abj = (f" LEFT JOIN m mm ON mm.mention_id = r.mention_id LEFT JOIN {catalogue} rc ON rc.funder_id = r.funder_id"
           f" LEFT JOIN {companies(catalogue, ror)} rco ON rco.funder_id = r.funder_id") if ab else ""
    nw = (f"\nnw AS (SELECT a.work_id FROM {authorships} a JOIN (SELECT DISTINCT work_id FROM {mentions}) w ON w.work_id = a.work_id"
          f" WHERE size(a.authorships) > {D.BIG_AUTHORS}),") if ab else ""
    cca_col, nw_join = ((", CASE WHEN nw.work_id IS NOT NULL THEN array() ELSE coalesce(wc.cc, array()) END cca",
                         " LEFT JOIN nw ON nw.work_id = m.work_id") if ab else ("", ""))
    # step 1c's pieces; empty strings when it is off, so the statement is the base's byte for byte
    sig_col, sig_join = ((", sg.context_key sig", f" LEFT JOIN (SELECT mention_id, max(context_key) context_key FROM {signature} "
                          f"WHERE source = 'fulltext' GROUP BY mention_id) sg ON sg.mention_id = m.mention_id") if sent else ("", ""))
    usable = f"NOT (coalesce(sa.status, '') = 'unsure' OR coalesce(sa.decider, '') IN {NO_ANSWER_DECIDERS})"
    sent_ctes = f"""
sa AS (SELECT r.mention_id, a.funder_ids, try_element_at(a.funder_ids, 1) fid, a.status, a.decider
       FROM {rules} r JOIN m ON m.mention_id = r.mention_id
       JOIN {answers} a ON a.name_key = m.name_key AND a.context_key = m.sig
       QUALIFY row_number() OVER (PARTITION BY r.mention_id ORDER BY a.run_at DESC) = 1),
pick AS (SELECT m.mention_id, sa.mention_id IS NULL s_wait, sa.mention_id IS NOT NULL AND {usable} s_use
         FROM m LEFT JOIN sa ON sa.mention_id = m.mention_id WHERE m.sig IS NOT NULL),
a AS (SELECT na.* FROM na LEFT JOIN pick p ON p.mention_id = na.mention_id WHERE NOT coalesce(p.s_wait OR p.s_use, false)
      UNION ALL SELECT sa.* FROM sa JOIN pick p ON p.mention_id = sa.mention_id WHERE p.s_use),""" if sent else ""
    sw, swj, swx = ((", coalesce(p.s_wait, false) s_wait", " LEFT JOIN pick p ON p.mention_id = r.mention_id", ", s_wait") if sent
                    else ("", "", ""))
    # a mention waiting for its sentence answer has no answer without the number (base_fid null): a number owner may still
    # decide it (step 1b first); else it waits
    kw, p_w, h_w = (("WHEN s_wait THEN CAST(NULL AS BIGINT) ", " WHEN s_wait THEN 'rules (awaiting the sentence answer)'",
                     "WHEN s_wait THEN 'awaiting_matcher' ") if sent else ("", "", ""))
    if cv:
        # step 1d: the newest verdict at the mention's current inputs; a verdict row for any other inputs is not read
        sent_ctes = f"""
cvr AS (SELECT v.mention_id, v.verdict, v.funder_ids, v.decided_at FROM {verdicts} v
        JOIN cs ON cs.mention_id = v.mention_id AND cs.inputs_sha = v.inputs_sha),
cvn AS (SELECT mention_id, count_if(verdict = 'failed') fails FROM cvr GROUP BY mention_id),
cvl AS (SELECT * FROM cvr WHERE verdict <> 'failed' QUALIFY row_number() OVER (PARTITION BY mention_id ORDER BY decided_at DESC) = 1),
pick AS (SELECT cs.mention_id, l.mention_id IS NULL AND coalesce(n.fails, 0) < 3 s_wait,
           coalesce(l.verdict IN ('none', 'not_a_funder') OR (l.verdict = 'match' AND sv.funder_id IS NOT NULL), false) c_use
         FROM cs LEFT JOIN cvl l ON l.mention_id = cs.mention_id LEFT JOIN cvn n ON n.mention_id = cs.mention_id
         LEFT JOIN {catalogue} sv ON sv.funder_id = try_element_at(l.funder_ids, 1)),
a AS (SELECT na.* FROM na LEFT JOIN pick p ON p.mention_id = na.mention_id WHERE NOT coalesce(p.s_wait OR p.c_use, false)
      UNION ALL SELECT l.mention_id, l.funder_ids, try_element_at(l.funder_ids, 1) fid, l.verdict status, 'claim verdict' decider
      FROM cvl l JOIN pick p ON p.mention_id = l.mention_id WHERE p.c_use),"""
        sw, swj, swx = (", coalesce(p.s_wait, false) s_wait, coalesce(p.c_use, false) c_use", " LEFT JOIN pick p ON p.mention_id = r.mention_id",
                        ", s_wait, c_use")
        kw, h_w = "WHEN s_wait THEN CAST(NULL AS BIGINT) ", "WHEN s_wait THEN 'awaiting_matcher' "
        p_w = " WHEN s_wait THEN 'rules (awaiting the claim verdict)' WHEN c_use THEN 'claim verdict'"
    scope = (claim_scope_sql(rules, mentions, context, names, name_key_fn, author_countries, catalogue, claims, since, answers, keep_list)
             + "\n" if cv else "")
    # built here, not nested in the f-string below: a triple-quoted f-string inside another needs Python 3.12 (the kit's py_compile gate is 3.9)
    g_cte = (f"""g AS (SELECT k.*, (k.num_fid IS NOT NULL AND NOT coalesce(k.rules_decide, false) AND (k.base_fid IS NULL OR k.base_hold IS NOT NULL
        OR (k.num_fid <> k.base_fid
        AND NOT (coalesce(c1.family_id = c2.family_id, false)
                 AND coalesce(nullif(c1.country_code, '') = nullif(c2.country_code, ''), true))))) num_ok
      FROM k LEFT JOIN {catalogue} c1 ON c1.funder_id = k.num_fid LEFT JOIN {catalogue} c2 ON c2.funder_id = k.base_fid)""" if num
             else "g AS (SELECT k.*, false num_ok FROM k)")
    return f"""CREATE OR REPLACE TABLE {target} AS
WITH {number_owner_sql(mentions, numbers, names, registry, context, name_key_fn, lineage) if num else ''}
{scope}wc AS (SELECT work_id, array_sort(collect_set(country_code)) cc FROM {author_countries} GROUP BY work_id),{nw}
m AS (SELECT m.mention_id, m.name_key, coalesce(wc.cc, array()) cc{sig_col}{cca_col} FROM {mentions} m LEFT JOIN wc ON wc.work_id = m.work_id{sig_join}{nw_join}),
{'na' if sent or cv else 'a'} AS (SELECT r.mention_id, a.funder_ids, try_element_at(a.funder_ids, 1) fid, a.status, a.decider
      FROM {rules} r JOIN m ON m.mention_id = r.mention_id
      JOIN {ans} a ON a.name_key = m.name_key AND {ctx_match('a', 'm.cc', ab, 'm.cca' if ab else None)}
      QUALIFY row_number() OVER (PARTITION BY r.mention_id ORDER BY a.run_at DESC, a.context_key) = 1),{sent_ctes}
j AS (SELECT r.*, a.funder_ids a_ids, a.fid a_fid, a.status a_status, a.decider a_decider, {rules_decide} rules_decide,
        {fallback} fallback, {why} fallback_why, {strong} strong, {'nc.funder_id' if num else 'CAST(NULL AS BIGINT)'} num_fid{sw}
      FROM {rules} r LEFT JOIN a ON a.mention_id = r.mention_id LEFT JOIN {catalogue} c ON c.funder_id = a.fid{swj}{abj}
      {f'LEFT JOIN num ON num.mention_id = r.mention_id LEFT JOIN {catalogue} nc ON nc.funder_id = num.fid' if num else ''}),
k AS (SELECT j.*, CASE {kw}WHEN fallback THEN CASE WHEN strong THEN funder_id END ELSE a_fid END base_fid,
        CASE {h_w}WHEN fallback THEN CASE WHEN strong OR funder_id IS NULL THEN hold_reason ELSE 'awaiting_matcher' END
             WHEN a_decider LIKE 'held%' THEN a_decider END base_hold FROM j),
{g_cte}
SELECT g.* EXCEPT (funder_id, resolution_path, hold_reason, a_ids, a_fid, a_status, a_decider, rules_decide, fallback, fallback_why, strong,
                   num_fid, base_fid, base_hold, num_ok{swx}),
  CASE WHEN rules_decide THEN funder_id WHEN num_ok THEN num_fid ELSE base_fid END funder_id,
  CASE WHEN rules_decide THEN resolution_path WHEN num_ok THEN 'number owner'{p_w}
       WHEN fallback AND a_decider IS NULL AND strong THEN resolution_path
       WHEN fallback THEN concat('rules (', fallback_why, ')', coalesce(concat(': ', resolution_path), ''))
       ELSE concat('matcher ', a_decider) END resolution_path,
  CASE WHEN rules_decide THEN hold_reason WHEN num_ok THEN NULL ELSE base_hold END hold_reason,
  funder_id rules_funder_id, resolution_path rules_path, hold_reason rules_hold, a_ids matcher_funder_ids, a_status matcher_status
FROM g"""
