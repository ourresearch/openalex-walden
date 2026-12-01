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
2. Otherwise the matcher's stored answer for the name in this context: a funder tonight's catalogue serves (merged or removed
   funders are not served from an old answer), or a decided no-answer (held, none, not a funder).
3. Otherwise the rules' answer, but only from the stronger rules (STRONG_PATHS): for a name the matcher has not answered yet, one
   it was unsure of (two identical catalogue records), one whose asks failed, or one with no candidates. The second pass's
   weaker rules (named inside, loose, typo...) wait for the matcher (hold 'awaiting_matcher'): the readers never remove a link,
   so a weak answer published tonight could not be taken back when the matcher disagrees tomorrow.
The rules' own answer stays beside it (rules_funder_id, rules_path, rules_hold) for audit and undo checks.
"""

from .nightly import ctx_match

KEEP_PATHS = ("ROR", "grant DOI", "name table", "agency code")
REVIEWED_HOLDS = ("predecessor_programme_scope", "country_ambiguous_alias")
# first-pass name rules, the reviewed lookup, the funder's own identifiers, the tie-breaker's confirmations
STRONG_PATHS = ("exact", "variant", "hierarchy", "reviewed", "twin", "programme", "ROR", "grant DOI", "name table", "country",
                "one funder", "in the registry", "fits the format")
NO_ANSWER_DECIDERS = ("llm_failed", "no_candidates")


def final_sql(rules, mentions, author_countries, answers, target, catalogue):
    rules_decide = (f"(r.ror_funder_id IS NOT NULL OR r.hold_reason IN {REVIEWED_HOLDS} OR (r.funder_id IS NOT NULL AND r.hold_reason IS NULL"
                    f" AND (r.resolution_path IN {KEEP_PATHS} OR coalesce(r.confirmed_by, '') = 'grant DOI')))")
    fallback = (f"(a.decider IS NULL OR (a.decider = 'llm' AND a.status = 'unsure') OR a.decider IN {NO_ANSWER_DECIDERS}"
                f" OR (a.fid IS NOT NULL AND c.funder_id IS NULL))")
    why = (f"CASE WHEN a.decider IS NULL THEN 'not asked yet' WHEN a.status = 'unsure' THEN 'matcher unsure'"
           f" WHEN a.decider IN {NO_ANSWER_DECIDERS} THEN concat('matcher ', a.decider) ELSE 'matcher funder not served' END")
    strong = f"(r.resolution_path IN {STRONG_PATHS} OR coalesce(r.confirmed_by, '') = 'grant DOI')"
    return f"""CREATE OR REPLACE TABLE {target} AS
WITH wc AS (SELECT work_id, array_sort(collect_set(country_code)) cc FROM {author_countries} GROUP BY work_id),
m AS (SELECT m.mention_id, m.name_key, coalesce(wc.cc, array()) cc FROM {mentions} m LEFT JOIN wc ON wc.work_id = m.work_id),
a AS (SELECT r.mention_id, a.funder_ids, try_element_at(a.funder_ids, 1) fid, a.status, a.decider
      FROM {rules} r JOIN m ON m.mention_id = r.mention_id
      JOIN {answers} a ON a.name_key = m.name_key AND {ctx_match('a', 'm.cc')}
      QUALIFY row_number() OVER (PARTITION BY r.mention_id ORDER BY a.run_at DESC, a.context_key) = 1),
j AS (SELECT r.*, a.funder_ids a_ids, a.fid a_fid, a.status a_status, a.decider a_decider, {rules_decide} rules_decide,
        {fallback} fallback, {why} fallback_why, {strong} strong
      FROM {rules} r LEFT JOIN a ON a.mention_id = r.mention_id LEFT JOIN {catalogue} c ON c.funder_id = a.fid)
SELECT j.* EXCEPT (funder_id, resolution_path, hold_reason, a_ids, a_fid, a_status, a_decider, rules_decide, fallback, fallback_why, strong),
  CASE WHEN rules_decide THEN funder_id WHEN fallback THEN CASE WHEN strong THEN funder_id END ELSE a_fid END funder_id,
  CASE WHEN rules_decide THEN resolution_path
       WHEN fallback AND a_decider IS NULL AND strong THEN resolution_path
       WHEN fallback THEN concat('rules (', fallback_why, ')', coalesce(concat(': ', resolution_path), ''))
       ELSE concat('matcher ', a_decider) END resolution_path,
  CASE WHEN rules_decide THEN hold_reason
       WHEN fallback THEN CASE WHEN strong OR funder_id IS NULL THEN hold_reason ELSE 'awaiting_matcher' END
       WHEN a_decider LIKE 'held%' THEN a_decider ELSE NULL END hold_reason,
  funder_id rules_funder_id, resolution_path rules_path, hold_reason rules_hold, a_ids matcher_funder_ids, a_status matcher_status
FROM j"""
