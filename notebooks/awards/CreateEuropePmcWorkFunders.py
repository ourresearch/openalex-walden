# Databricks notebook source
# MAGIC %md
# MAGIC ### Europe PMC grantsList -> europepmc_work_funders, re-matched on the shared funder name matcher (oxjob #477; #2373, epmc-leg)
# MAGIC
# MAGIC **Re-match only (cos-1130 for Rohan, 30 Nov 2026): the leg serves the same Europe PMC claims as before, and only their
# MAGIC funders and grant numbers are re-resolved by the one matcher. No claim is added.** Kyle paused Europe PMC ingest until
# MAGIC Europe PMC's per-link provenance ships (24 Nov 2026); re-matching what is already served doesn't widen it. An add-only
# MAGIC variant, which also served the matcher's answers for strings the June notebook left unresolved, is parked (git tag
# MAGIC `epmc-addonly-4631060c`).
# MAGIC
# MAGIC - **A served claim** is a pair the leg serves today, (work, funder F), together with the Europe PMC agency strings on that
# MAGIC   work that name F the way the June notebook read them: one of F's names (display name or alternate title, lower case,
# MAGIC   single spaces), without a leading "the", without a trailing "(...)", a "|" segment, the bracketed part, or the June NIH
# MAGIC   code map (`nih_funder_map.json`, e.g. "NCI NIH HHS"). This reading only finds the claim behind a pair; it never picks a
# MAGIC   funder.
# MAGIC - **Re-match:** each backing string takes the matcher's final answer (`funder_mention_resolution`) and the numbers the
# MAGIC   resolver keeps for it (`funder_mention_number_resolution`: a number one record lists under several agencies stays with the
# MAGIC   funder whose registry or format it fits, oxjob #1356). A pair keeps its funder or moves to the funder the matcher names
# MAGIC   for its strings (a bare acronym alone never moves it). Nothing is dropped: a string the matcher holds, hasn't answered or
# MAGIC   answers "no funder" leaves its claim as served, and so does a pair no backing string is found for (its work no longer
# MAGIC   joins by DOI, or the catalogue renamed its funder since June). Blind check, 30 Nov: moves 99.2% right.
# MAGIC - **No new claim:** every pair the leg gains is the matcher's answer for a string that backs a pair served today; a gate
# MAGIC   checks it.
# MAGIC
# MAGIC **Outputs:**
# MAGIC 1. `openalex.awards.europepmc_work_funders (work_id, funder_id, award_ids)`: read by Nightly Grants (leg
# MAGIC    `europepmc_work_funders`, priority 4, deposited), the links table after its switch (until then the insert-only
# MAGIC    `funder_reported_work_funders` union), the Crossref reader's trap check, `AwardNormKey`, and the Funders job's merge rewrite.
# MAGIC 2. Award shells in `openalex.awards.openalex_awards_raw`, provenance `europepmc_work_funders`, priority 0, minted from the
# MAGIC    leg as before (same id hash, #690 guard, ERC call-code guard). Written by MERGE: only this provenance's rows are touched.
# MAGIC
# MAGIC Gates run before either write; a stopped run writes nothing and the leg stays as it was. Last, Europe PMC's staged mentions
# MAGIC leave the shared mention tables (the job `EuropePMC Work Funders` runs this once, by hand; see the last cells).
# MAGIC
# MAGIC **Undo** (RUN.md, rehearsed on dev clones): `RESTORE TABLE openalex.awards.europepmc_work_funders TO VERSION AS OF <pin>`;
# MAGIC for the shells `DELETE FROM openalex.awards.openalex_awards_raw WHERE provenance = 'europepmc_work_funders'` then
# MAGIC `INSERT INTO openalex.awards.openalex_awards_raw SELECT * FROM openalex.awards.openalex_awards_raw VERSION AS OF <raw pin>
# MAGIC WHERE provenance = 'europepmc_work_funders'`.
# MAGIC
# MAGIC Parameters: `max_moved` and `max_dropped` (pairs this run may move to another funder, or drop; set from the dev before/after);
# MAGIC `numbers`: `resolved` (default: grant numbers from the resolver's numbers step) or `as_served` (funders re-matched, grant
# MAGIC numbers left as served: a kept pair keeps its array, a moved pair takes the served numbers the matcher names for its strings,
# MAGIC so no paper gains a number). `old_shells`: `drop` (default: a shell no pair carries any more is deleted) or `keep` (none is
# MAGIC deleted: the night new shells are minted as the targets of a retirement list, before the old ids retire into them).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT assert_true(try_cast(:max_moved AS BIGINT) BETWEEN 0 AND 20000000, 'max_moved must be in 0..20,000,000'),
# MAGIC   assert_true(try_cast(:max_dropped AS BIGINT) BETWEEN 0 AND 20000000, 'max_dropped must be in 0..20,000,000'),
# MAGIC   assert_true(:numbers IN ('resolved', 'as_served'), 'numbers must be resolved or as_served'),
# MAGIC   assert_true(:old_shells IN ('drop', 'keep'), 'old_shells must be drop or keep')

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS openalex.awards.europepmc_work_funders (work_id BIGINT, funder_id BIGINT, award_ids ARRAY<STRING>) USING delta

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The matcher's answers are this stage's: every staged Europe PMC mention has a final answer (FunderMatcherNightly wrote
# MAGIC -- them after StageEuropePmcFunderMentions). Stop otherwise: a mention staged after the answers were written would drop its pair.
# MAGIC SELECT assert_true((SELECT count(*) FROM openalex.funders.funder_mentions m
# MAGIC                     LEFT ANTI JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = m.mention_id
# MAGIC                     WHERE m.source = 'europepmc') = 0,
# MAGIC   'EPMC_ANSWERS_STALE: a staged Europe PMC mention has no final answer, run the matcher after the stage before this leg')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The June NIH code map (43 codes: "NCI" -> National Cancer Institute; NIH, CDC and VA are the parents), merged ids followed.
# MAGIC CREATE OR REPLACE TEMPORARY VIEW epmc_june_codes AS
# MAGIC SELECT c.code, coalesce(f.merge_into_id, f.funder_id) funder_id, c.display_name
# MAGIC FROM (SELECT t.code, t.v.funder_id fid, t.v.display_name display_name
# MAGIC       FROM (SELECT from_json(value, 'map<string, struct<funder_id: string, display_name: string>>') m
# MAGIC             FROM read_files('s3://openalex-ingest/awards/europepmc/nih_funder_map.json', format => 'text', wholeText => true))
# MAGIC       LATERAL VIEW explode(m) t AS code, v) c
# MAGIC JOIN openalex.funders.funders f ON f.funder_id = CAST(regexp_extract(c.fid, '([0-9]+)$', 1) AS BIGINT)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Each funder's names as the June notebook read them (display name and alternate titles of the funder and its merged
# MAGIC -- records, plus the NIH map's names), lower case, single spaces.
# MAGIC CREATE OR REPLACE TEMPORARY VIEW epmc_june_names AS
# MAGIC SELECT DISTINCT coalesce(f.merge_into_id, f.funder_id) funder_id, lower(trim(regexp_replace(t.nm, '\\s+', ' '))) nl
# MAGIC FROM openalex.funders.funders f
# MAGIC LATERAL VIEW explode(array_union(array(f.display_name), coalesce(from_json(f.alternate_titles, 'array<string>'), array()))) t AS nm
# MAGIC WHERE t.nm IS NOT NULL
# MAGIC UNION
# MAGIC SELECT funder_id, lower(trim(regexp_replace(display_name, '\\s+', ' '))) FROM epmc_june_codes WHERE display_name IS NOT NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The served claims: each pair the leg serves, with the staged Europe PMC strings on its work that name its funder the way
# MAGIC -- the June notebook read them (its candidates: the string, without a leading "the", without a trailing "(...)", each "|"
# MAGIC -- segment, the trailing bracket's content; and its code rule for strings ending "NIH HHS", "CDC HHS", "HHS" or " VA").
# MAGIC -- Strings are unescaped as the June notebook did (twice), for the entities they carry.
# MAGIC CREATE OR REPLACE TEMPORARY VIEW epmc_backing AS
# MAGIC WITH m AS (
# MAGIC   SELECT mention_id, work_id,
# MAGIC     trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(funder_name,
# MAGIC       '&amp;', '&'), '&amp;', '&'), '&(apos|#0?39);', '\''), '&quot;', '"'), '&lt;', '<'), '&gt;', '>')) s
# MAGIC   FROM openalex.funders.funder_mentions WHERE source = 'europepmc'),
# MAGIC variants AS (
# MAGIC   SELECT mention_id, work_id, x FROM m LATERAL VIEW explode(concat(
# MAGIC     array(s, regexp_replace(s, '(?i)^the\\s+', ''),
# MAGIC           regexp_replace(regexp_replace(s, '(?i)^the\\s+', ''), '\\s*\\([^()]*\\)\\s*$', ''),
# MAGIC           regexp_extract(s, '\\(([^()]*)\\)\\s*$', 1)),
# MAGIC     transform(split(s, '\\|'), g -> regexp_replace(regexp_replace(trim(g), '(?i)^the\\s+', ''), '\\s*\\([^()]*\\)\\s*$', '')))) t AS x),
# MAGIC by_name AS (
# MAGIC   SELECT DISTINCT v.mention_id, v.work_id, n.funder_id
# MAGIC   FROM variants v JOIN epmc_june_names n ON n.nl = lower(trim(regexp_replace(v.x, '\\s+', ' ')))
# MAGIC   WHERE trim(v.x) <> ''),
# MAGIC by_code AS (
# MAGIC   SELECT m.mention_id, m.work_id,
# MAGIC     CASE WHEN m.s LIKE '%NIH HHS' THEN coalesce(c.funder_id, p.nih)
# MAGIC          WHEN m.s LIKE '%CDC HHS' THEN coalesce(c.funder_id, p.cdc)
# MAGIC          WHEN m.s LIKE '% VA' THEN coalesce(c.funder_id, p.va)
# MAGIC          WHEN m.s LIKE '%HHS' THEN c.funder_id END funder_id
# MAGIC   FROM m
# MAGIC   LEFT JOIN epmc_june_codes c ON c.code = split(m.s, '\\s+')[0]
# MAGIC   CROSS JOIN (SELECT max(CASE WHEN code = 'NIH' THEN funder_id END) nih, max(CASE WHEN code = 'CDC' THEN funder_id END) cdc,
# MAGIC                      max(CASE WHEN code = 'VA' THEN funder_id END) va FROM epmc_june_codes) p
# MAGIC   WHERE m.s LIKE '%HHS' OR m.s LIKE '% VA')
# MAGIC SELECT DISTINCT j.work_id, j.funder_id served_funder_id, b.mention_id
# MAGIC FROM openalex.awards.europepmc_work_funders j
# MAGIC JOIN (SELECT * FROM by_name UNION SELECT * FROM by_code WHERE funder_id IS NOT NULL) b
# MAGIC   ON b.work_id = j.work_id AND b.funder_id = j.funder_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The re-matched leg. Each string behind a served pair (work, F) either keeps it (the matcher names F), moves it (the
# MAGIC -- matcher names another funder G, and the string is more than a bare acronym), or leaves the claim with F as served (any
# MAGIC -- other answer: a hold, no answer yet, no funder, or a bare acronym naming another funder). The blind check of 30 Nov
# MAGIC -- found moves right 99% of the time but bare-acronym moves 91.5%, and the served funder right on 71% of the pairs a
# MAGIC -- decision-only rule would drop; so only a named move takes a pair away, and nothing is dropped. Kept and moved pairs
# MAGIC -- take the numbers the resolver keeps; pairs that stay as served keep their arrays; so do pairs no staged string backs.
# MAGIC -- With numbers = 'as_served' a kept pair keeps its served array and a moved pair takes the numbers of its served array that
# MAGIC -- the matcher lists for the strings that moved it (same letters and digits, served spelling): funders change, grant numbers
# MAGIC -- don't, and no paper gains a number (Kyle: no new Europe PMC claims; EPMC_NEW_NUMBER below).
# MAGIC CREATE OR REPLACE TEMPORARY VIEW epmc_candidate AS
# MAGIC WITH res AS (
# MAGIC   SELECT DISTINCT b.work_id, b.served_funder_id, b.mention_id, r.funder_id,
# MAGIC     r.funder_id IS NOT NULL AND r.hold_reason IS NULL AND r.funder_id = b.served_funder_id keeps,
# MAGIC     r.funder_id IS NOT NULL AND r.hold_reason IS NULL AND r.funder_id <> b.served_funder_id
# MAGIC       AND NOT m.funder_name RLIKE '^[A-Z][A-Za-z&-]{1,7}$' moves
# MAGIC   FROM epmc_backing b JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = b.mention_id
# MAGIC   JOIN openalex.funders.funder_mentions m ON m.mention_id = b.mention_id),
# MAGIC numbers AS (SELECT mention_id, collect_list(award_id) ids FROM openalex.funders.funder_mention_number_resolution
# MAGIC   WHERE kept OR :numbers = 'as_served' GROUP BY mention_id),
# MAGIC rematched AS (
# MAGIC   SELECT a.work_id, a.funder_id,
# MAGIC     flatten(collect_list(CASE WHEN :numbers = 'resolved' THEN coalesce(n.ids, array()) WHEN a.keeps THEN j.award_ids
# MAGIC       ELSE filter(coalesce(j.award_ids, array()), x -> array_contains(
# MAGIC         transform(coalesce(n.ids, array()), y -> regexp_replace(upper(y), '[^A-Z0-9]', '')), regexp_replace(upper(x), '[^A-Z0-9]', '')))
# MAGIC       END)) ids
# MAGIC   FROM (SELECT * FROM res WHERE keeps OR moves) a
# MAGIC   LEFT JOIN numbers n ON n.mention_id = a.mention_id
# MAGIC   LEFT JOIN openalex.awards.europepmc_work_funders j ON j.work_id = a.work_id AND j.funder_id = a.served_funder_id
# MAGIC   GROUP BY a.work_id, a.funder_id),
# MAGIC held_over AS (
# MAGIC   SELECT j.work_id, j.funder_id, j.award_ids ids FROM openalex.awards.europepmc_work_funders j
# MAGIC   WHERE (j.work_id, j.funder_id) IN (SELECT work_id, served_funder_id FROM res WHERE NOT keeps AND NOT moves)
# MAGIC     AND (j.work_id, j.funder_id) NOT IN (SELECT work_id, funder_id FROM rematched)),
# MAGIC unbacked AS (
# MAGIC   SELECT j.work_id, j.funder_id, j.award_ids ids FROM openalex.awards.europepmc_work_funders j
# MAGIC   LEFT ANTI JOIN epmc_backing b ON b.work_id = j.work_id AND b.served_funder_id = j.funder_id)
# MAGIC SELECT work_id, funder_id, array_sort(array_distinct(flatten(collect_list(ids)))) award_ids
# MAGIC FROM (SELECT * FROM rematched UNION ALL SELECT * FROM held_over UNION ALL SELECT * FROM unbacked)
# MAGIC GROUP BY work_id, funder_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This run's change, per pair (grant numbers compared as sets: June's arrays are unsorted): same, renumbered (same funder,
# MAGIC -- other grant numbers), moved_in (the funder the matcher names
# MAGIC -- for a served claim), moved_out (a served pair all of whose strings moved), dropped (a served pair left with no claim:
# MAGIC -- the candidate never does this, so the gate's ceiling catches a bug).
# MAGIC CREATE OR REPLACE TEMPORARY VIEW epmc_change AS
# MAGIC WITH answered_pairs AS (
# MAGIC   SELECT DISTINCT b.work_id, b.served_funder_id funder_id
# MAGIC   FROM epmc_backing b JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = b.mention_id
# MAGIC   WHERE r.funder_id IS NOT NULL AND r.hold_reason IS NULL)
# MAGIC SELECT CASE WHEN t.work_id IS NULL THEN 'moved_in' WHEN s.work_id IS NULL AND a.work_id IS NULL THEN 'dropped'
# MAGIC             WHEN s.work_id IS NULL THEN 'moved_out'
# MAGIC             WHEN NOT (array_sort(array_distinct(t.award_ids)) <=> s.award_ids) THEN 'renumbered' ELSE 'same' END change,
# MAGIC   coalesce(s.work_id, t.work_id) work_id, coalesce(s.funder_id, t.funder_id) funder_id, t.award_ids leg_award_ids, s.award_ids new_award_ids
# MAGIC FROM epmc_candidate s FULL OUTER JOIN openalex.awards.europepmc_work_funders t ON t.work_id = s.work_id AND t.funder_id = s.funder_id
# MAGIC LEFT JOIN answered_pairs a ON a.work_id = t.work_id AND a.funder_id = t.funder_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gates, before any write. A stopped run writes nothing; the next run tries again.
# MAGIC SELECT
# MAGIC   assert_true((SELECT count(*) FROM epmc_candidate WHERE work_id IS NULL OR funder_id IS NULL OR award_ids IS NULL) = 0,
# MAGIC     'EPMC_NULL_KEY: a candidate row has a NULL key'),
# MAGIC   -- Nightly Grants and the links table need live, unmerged funders
# MAGIC   assert_true((SELECT count(*) FROM (SELECT DISTINCT funder_id FROM epmc_candidate) c
# MAGIC                LEFT JOIN openalex.funders.funders f ON f.funder_id = c.funder_id
# MAGIC                WHERE f.funder_id IS NULL OR f.merge_into_id IS NOT NULL) = 0,
# MAGIC     'EPMC_FUNDER_NOT_LIVE: a resolved funder is missing from openalex.funders.funders or is a merge loser'),
# MAGIC   -- no claim is added: a pair the leg gains is the matcher's answer for a string that backs a pair served today
# MAGIC   assert_true((SELECT count(*) FROM epmc_change c LEFT ANTI JOIN
# MAGIC                  (SELECT b.work_id, r.funder_id FROM epmc_backing b JOIN openalex.funders.funder_mention_resolution r
# MAGIC                   ON r.mention_id = b.mention_id WHERE r.hold_reason IS NULL) x
# MAGIC                  ON x.work_id = c.work_id AND x.funder_id = c.funder_id WHERE c.change = 'moved_in') = 0,
# MAGIC     'EPMC_NEW_CLAIM: a pair would appear that no served claim backs'),
# MAGIC   -- with numbers = 'as_served' no paper gains a grant number (the same number under another funder is not a new claim)
# MAGIC   assert_true(:numbers = 'resolved' OR (SELECT count(*) FROM
# MAGIC                  (SELECT DISTINCT work_id, aid FROM epmc_candidate LATERAL VIEW explode(award_ids) t AS aid) c
# MAGIC                  LEFT ANTI JOIN (SELECT DISTINCT work_id, aid FROM openalex.awards.europepmc_work_funders LATERAL VIEW explode(award_ids) t AS aid) j
# MAGIC                  ON j.work_id = c.work_id AND j.aid = c.aid) = 0,
# MAGIC     'EPMC_NEW_NUMBER: a paper would gain a grant number Europe PMC does not serve on it'),
# MAGIC   -- a stage that read nothing (unreadable files, a broken join) backs no pair: most served pairs must have a backing string
# MAGIC   assert_true((SELECT count(DISTINCT work_id, served_funder_id) FROM epmc_backing)
# MAGIC               >= 0.5 * (SELECT count(*) FROM openalex.awards.europepmc_work_funders),
# MAGIC     'EPMC_STAGE_SHORT: under half the served pairs have a staged string behind them, check the stage before replacing'),
# MAGIC   assert_true((SELECT count(*) FROM epmc_change WHERE change = 'moved_in') <= CAST(:max_moved AS BIGINT),
# MAGIC     'EPMC_MOVED_CEILING: more pairs would move to another funder than max_moved'),
# MAGIC   assert_true((SELECT count(*) FROM epmc_change WHERE change = 'dropped') <= CAST(:max_dropped AS BIGINT),
# MAGIC     'EPMC_DROPPED_CEILING: more pairs would be dropped than max_dropped')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The change counts, fixed before the write (epmc_change reads the leg, which the MERGE below changes).
# MAGIC DECLARE OR REPLACE VARIABLE epmc_counts STRUCT<same BIGINT, renumbered BIGINT, moved_in BIGINT, moved_out BIGINT, dropped BIGINT>

# COMMAND ----------

# MAGIC %sql
# MAGIC SET VAR epmc_counts = (SELECT named_struct('same', count_if(change = 'same'), 'renumbered', count_if(change = 'renumbered'),
# MAGIC   'moved_in', count_if(change = 'moved_in'), 'moved_out', count_if(change = 'moved_out'), 'dropped', count_if(change = 'dropped'))
# MAGIC   FROM epmc_change)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO openalex.awards.europepmc_work_funders t
# MAGIC USING epmc_candidate s
# MAGIC ON t.work_id = s.work_id AND t.funder_id = s.funder_id
# MAGIC WHEN MATCHED AND NOT (array_sort(array_distinct(t.award_ids)) <=> s.award_ids) THEN UPDATE SET award_ids = s.award_ids
# MAGIC WHEN NOT MATCHED THEN INSERT (work_id, funder_id, award_ids) VALUES (s.work_id, s.funder_id, s.award_ids)
# MAGIC WHEN NOT MATCHED BY SOURCE THEN DELETE

# COMMAND ----------

# MAGIC %md #### Award shells (unchanged rule; minted from the leg)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW europepmc_work_funder_awards AS
# MAGIC WITH exploded AS (
# MAGIC   SELECT DISTINCT ewf.funder_id, LOWER(award_id) AS normalized_award_id, award_id AS funder_award_id
# MAGIC   FROM openalex.awards.europepmc_work_funders ewf
# MAGIC   LATERAL VIEW EXPLODE(award_ids) AS award_id
# MAGIC   WHERE SIZE(award_ids) > 0
# MAGIC ),
# MAGIC -- #690 verdict-consuming guard: ids scored 'garbage' for a configured funder
# MAGIC -- with NO salvage rescue (decorated own-id / multi-id split / wrong-funder
# MAGIC -- detection) do not mint award entities. Fail-open by design: ids with no
# MAGIC -- guard row (new since the last AwardNormKey scoring run, or at unconfigured
# MAGIC -- funders -> verdict 'unscored' -> decision 'mint') mint exactly as before.
# MAGIC -- Ordering: openalex.awards.award_id_guard (AwardNormKey.sql) must exist
# MAGIC -- before this leg first runs with the guard in place.
# MAGIC guarded AS (
# MAGIC   SELECT e.funder_id, e.normalized_award_id, e.funder_award_id
# MAGIC   FROM exploded e
# MAGIC   LEFT JOIN openalex.awards.award_id_guard g
# MAGIC     ON g.funder_id = e.funder_id AND g.funder_award_id = e.funder_award_id
# MAGIC   WHERE COALESCE(g.decision, 'mint') <> 'suppress'
# MAGIC ),
# MAGIC funders AS (SELECT funder_id, display_name, ror_id, doi FROM openalex.funders.funders)
# MAGIC SELECT
# MAGIC   ABS(XXHASH64(CONCAT(f.funder_id, ':', e.normalized_award_id))) % 9000000000 AS id,
# MAGIC   CAST(NULL AS STRING) AS display_name, CAST(NULL AS STRING) AS description,
# MAGIC   f.funder_id, e.funder_award_id,
# MAGIC   CAST(NULL AS DOUBLE) AS amount, CAST(NULL AS STRING) AS currency,
# MAGIC   STRUCT(CONCAT('https://openalex.org/F', f.funder_id) AS id, f.display_name, f.ror_id, f.doi) AS funder,
# MAGIC   CAST(NULL AS STRING) AS funding_type, CAST(NULL AS STRING) AS funder_scheme,
# MAGIC   'europepmc_work_funders' AS provenance,
# MAGIC   CAST(NULL AS DATE) AS start_date, CAST(NULL AS DATE) AS end_date,
# MAGIC   CAST(NULL AS INT) AS start_year, CAST(NULL AS INT) AS end_year,
# MAGIC   CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
# MAGIC     affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) AS lead_investigator,
# MAGIC   CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
# MAGIC     affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) AS co_lead_investigator,
# MAGIC   CAST(NULL AS ARRAY<STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
# MAGIC     affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>>) AS investigators,
# MAGIC   CAST(NULL AS STRING) AS landing_page_url,
# MAGIC   openalex.common.extract_grant_doi(e.funder_award_id) AS doi,
# MAGIC   CONCAT('https://api.openalex.org/works?filter=awards.id:G', ABS(XXHASH64(CONCAT(f.funder_id, ':', e.normalized_award_id))) % 9000000000) AS works_api_url,
# MAGIC   CURRENT_TIMESTAMP() AS created_date, CURRENT_TIMESTAMP() AS updated_date
# MAGIC FROM guarded e JOIN funders f ON f.funder_id = e.funder_id
# MAGIC -- #690 ticket 7682: an ERC call identifier (ERC-2021-ADG, ERC‐2015‐AdG with Unicode hyphens, ERC 2019 StG ...) names
# MAGIC -- an ERC call, never a grant. Under an EU programme funder (European Commission, European Research Council, FP7, H2020,
# MAGIC -- Horizon Europe and their programme children: 86 funders, whose grants are the 6- or 9-digit agreement numbers of the
# MAGIC -- erc and cordis registries, none of which has this shape) it mints no award; works keep the funder and their real
# MAGIC -- grant numbers. Other funders are untouched (Kyle 2026-07-28 rule 4: the guard runs only where a registry tests it).
# MAGIC WHERE NOT (coalesce(f.display_name, '') RLIKE '^(European Commission|European Research Council|Seventh Framework Programme|Horizon 2020( Framework Programme)?|(FP7|H2020|HORIZON EUROPE) .+)$'
# MAGIC   AND regexp_replace(upper(trim(regexp_replace(e.funder_award_id, '[\\u2010-\\u2015\\u2212\\uFE58\\uFE63\\uFF0D]', '-'))), '\\s+', ' ')
# MAGIC       RLIKE '^ERC[-_ ]?(19|20)[0-9]{2}[-_ ]?(STG|COG|ADG|SYG|POC[0-9]?|POC[-_ ]?(LS|SM)[0-9]?)$');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Shells: only this provenance's rows are touched. Unchanged shells keep their row (and created_date); a funder's renamed
# MAGIC -- record or a new grant DOI refreshes the copy. Priority 0: a paper-side shell, never a registry record.
# MAGIC MERGE INTO openalex.awards.openalex_awards_raw t
# MAGIC USING europepmc_work_funder_awards s
# MAGIC ON t.provenance = 'europepmc_work_funders' AND t.id = s.id AND t.funder_id = s.funder_id AND t.funder_award_id = s.funder_award_id
# MAGIC WHEN MATCHED AND NOT (t.funder <=> s.funder AND t.doi <=> s.doi AND t.priority = 0)
# MAGIC   THEN UPDATE SET funder = s.funder, doi = s.doi, works_api_url = s.works_api_url, priority = 0, updated_date = s.updated_date
# MAGIC WHEN NOT MATCHED THEN INSERT (id, display_name, description, funder_id, funder_award_id, amount, currency, funder, funding_type,
# MAGIC     funder_scheme, provenance, start_date, end_date, start_year, end_year, lead_investigator, co_lead_investigator, investigators,
# MAGIC     landing_page_url, doi, works_api_url, created_date, updated_date, priority)
# MAGIC   VALUES (s.id, s.display_name, s.description, s.funder_id, s.funder_award_id, s.amount, s.currency, s.funder, s.funding_type,
# MAGIC     s.funder_scheme, s.provenance, s.start_date, s.end_date, s.start_year, s.end_year, s.lead_investigator, s.co_lead_investigator,
# MAGIC     s.investigators, s.landing_page_url, s.doi, s.works_api_url, s.created_date, s.updated_date, 0)
# MAGIC WHEN NOT MATCHED BY SOURCE AND t.provenance = 'europepmc_work_funders' AND :old_shells = 'drop' THEN DELETE

# COMMAND ----------

# MAGIC %sql
# MAGIC -- #690 guard telemetry: how many junction award ids the checkpoint suppressed
# MAGIC -- this run (verdict 'garbage', no salvage rescue). Expect a stable-ish number;
# MAGIC -- a jump means a scoring or registry regression upstream.
# MAGIC SELECT COUNT(*) AS suppressed_ids, COUNT(DISTINCT j.funder_id) AS funders_hit
# MAGIC FROM (SELECT DISTINCT funder_id, aid AS funder_award_id
# MAGIC       FROM openalex.awards.europepmc_work_funders LATERAL VIEW EXPLODE(award_ids) AS aid) j
# MAGIC JOIN openalex.awards.award_id_guard g
# MAGIC   ON g.funder_id = j.funder_id AND g.funder_award_id = j.funder_award_id
# MAGIC WHERE g.decision = 'suppress';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- What changed and what landed (read in the run output).
# MAGIC SELECT
# MAGIC   epmc_counts.same pairs_same, epmc_counts.renumbered pairs_renumbered, epmc_counts.moved_in pairs_moved_in,
# MAGIC   epmc_counts.moved_out pairs_moved_out, epmc_counts.dropped pairs_dropped,
# MAGIC   (SELECT count(*) FROM openalex.awards.europepmc_work_funders) leg_rows,
# MAGIC   (SELECT count(DISTINCT work_id) FROM openalex.awards.europepmc_work_funders) works,
# MAGIC   (SELECT count(*) FROM openalex.awards.europepmc_work_funders WHERE size(award_ids) > 0) rows_with_grants,
# MAGIC   (SELECT count(*) FROM openalex.awards.openalex_awards_raw WHERE provenance = 'europepmc_work_funders') shells,
# MAGIC   (SELECT count(*) FROM openalex.funders.funder_mentions m JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = m.mention_id
# MAGIC    WHERE m.source = 'europepmc' AND (r.funder_id IS NULL OR r.hold_reason IS NOT NULL)) mentions_unanswered

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Europe PMC's staged mentions are consumed here. Once the leg is written they leave the shared mention tables: the nightly
# MAGIC -- resolver re-reads every staged mention, and June's 20M would triple its work for no change in answers. The matcher's
# MAGIC -- answers for their names stay (funder_name_answers), as does the leg. A run stopped above keeps them; RUN.md says to clear them.
# MAGIC DELETE FROM openalex.funders.funder_mentions WHERE source = 'europepmc'

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM openalex.funders.funder_mention_numbers WHERE source = 'europepmc'
