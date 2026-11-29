# Databricks notebook source
# MAGIC %md
# MAGIC # BuildMagBylineScriptNames (oxjob #2714)
# MAGIC
# MAGIC Builds `openalex.mag.mag_byline_script_names`: for each frozen MAG record, the byline names CreateWorksBase prints
# MAGIC instead of the seat's MAG-era profile name.
# MAGIC
# MAGIC Why: `mag_works_raw.authors[].name`, the name walden reads for a MAG byline, is not the name printed on the paper:
# MAGIC it is `authorships[].author.display_name`, the display name of the profile the seat sat on when MAG was frozen
# MAGIC (Feb 2025). The byline string MAG stored is in `authorships[].raw_author_name`. On Chinese and Korean papers the
# MAGIC byline is printed in Han or Hangul and the profile name is a romanization at best ('赵伟' -> 'Wei Zhao') and often
# MAGIC another person ('陈杰' -> 'Chang He', '刘波' -> 'Lei Zhu', '이정주' -> 'Nam Keun Kim'), so the API's
# MAGIC raw_author_name named someone the paper does not.
# MAGIC
# MAGIC A seat is listed when MAG's byline string, with a trailing bracketed note dropped ('肖毅（编译）' -> '肖毅',
# MAGIC '최종명 ( Jong Myoung Choi )' -> '최종명'), is one name: 2-5 Han characters, or 2-5 precomposed Hangul syllables (no
# MAGIC spaces, punctuation, Latin, kana, jamo, or a mix of the two), and its letters differ from the profile name's. Left out:
# MAGIC - Unicode compatibility ideographs on either side (Korean hanja '李' U+F9E1 vs '李' U+674E: the same name);
# MAGIC - seats whose profile name is missing (adding a seat would move later seats' author ids) or is a two-part Han name
# MAGIC   (Japanese order, the CiNii swap of oxjob #2546 handles those), and every record on ci.nii.ac.jp;
# MAGIC - seats whose current author profile's name is not in Latin script: the nightly rebind (oxjob #1893) compares a
# MAGIC   seat's printed name with its profile only when both are in the same script, and could move such an id
# MAGIC   (phase 1 moves no author id);
# MAGIC - seats that a claim or an affiliation-string curation names, by the profile name or by the byline string (both key
# MAGIC   on the printed name: one would stop binding, the other start).
# MAGIC The last two read live tables (work_authors, openalex_authors, curations): build right before the change ships.
# MAGIC
# MAGIC MAG is frozen, so this runs once, right before the change ships (re-run only if the rule changes; a later re-run would
# MAGIC also re-read the live exclusions). The output is one row per record with at least one listed seat: `names[i]` is the
# MAGIC name to print at seat i, NULL = keep the profile name; `n_seats` is the record's byline length.
# MAGIC Size and bar: oxjob #2714 README (29 Nov 2026). Author ids stay: the nightly rebind (#1893) keeps a seat whose name
# MAGIC and profile are in different scripts (dry run of its plan on every changed work: one id moves, a slid id put back),
# MAGIC and #649 / #608 abstain on CJK names. Profiles do see the printed names: display_name_alternatives and the
# MAGIC canonical-parse vote (CreateAuthorCanonicalNames) read each seat's printed name (11,183 profiles hold changed seats;
# MAGIC in 4,652 the changed seats are most of their works).
# MAGIC Revert: drop the table's join and CASE line in CreateWorksBase (deduplicated_authors_source, exploded_authors_src).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE openalex.mag.mag_byline_script_names
# MAGIC COMMENT 'oxjob #2714: per frozen MAG record, the Han / Hangul byline names CreateWorksBase prints instead of the seat profile name (names[i] for seat i, NULL = keep). Built by notebooks/maintenance/BuildMagBylineScriptNames.py.'
# MAGIC AS
# MAGIC WITH seats AS (
# MAGIC   SELECT r.native_id, p.pos,
# MAGIC     TRIM(REGEXP_REPLACE(p.a.raw_author_name, '\\s*(（[^（）]*）|\\([^()]*\\)|\\[[^\\[\\]]*\\]|【[^【】]*】)\\s*$', '')) AS byline_name,
# MAGIC     TRIM(get(r.authors, p.pos).name) AS profile_name,
# MAGIC     SIZE(r.authorships) AS n_seats
# MAGIC   FROM openalex.mag.mag_works_raw r
# MAGIC   LATERAL VIEW POSEXPLODE(r.authorships) p AS pos, a
# MAGIC   WHERE SIZE(r.authorships) = SIZE(r.authors)
# MAGIC     -- authors[] and authorships[] list the same seats in the same order (0 of the listed seats differ, 29 Nov 2026)
# MAGIC     AND TRIM(p.a.author.display_name) <=> TRIM(get(r.authors, p.pos).name)
# MAGIC     AND NOT COALESCE(EXISTS(r.urls, u -> u.url RLIKE 'ci[.]nii[.]ac[.]jp'), FALSE)
# MAGIC ),
# MAGIC listed AS (
# MAGIC   SELECT * FROM seats
# MAGIC   WHERE byline_name RLIKE '^(\\p{IsHan}{2,5}|[\\x{AC00}-\\x{D7A3}]{2,5})$'
# MAGIC     AND NOT byline_name RLIKE '[\\x{F900}-\\x{FAFF}\\x{2F800}-\\x{2FA1F}]'
# MAGIC     AND profile_name IS NOT NULL AND profile_name <> ''
# MAGIC     AND NOT profile_name RLIKE '[\\x{F900}-\\x{FAFF}\\x{2F800}-\\x{2FA1F}]'
# MAGIC     AND NOT profile_name RLIKE '^\\p{IsHan}+\\s+\\p{IsHan}+$'
# MAGIC     AND LOWER(REGEXP_REPLACE(byline_name, '[^\\p{L}]', '')) <> LOWER(REGEXP_REPLACE(profile_name, '[^\\p{L}]', ''))
# MAGIC ),
# MAGIC -- the work each record sits on today
# MAGIC on_work AS (
# MAGIC   SELECT l.*, m.work_id
# MAGIC   FROM listed l
# MAGIC   LEFT JOIN (SELECT DISTINCT native_id, work_id FROM openalex.works.locations_mapped_curated WHERE provenance = 'mag') m
# MAGIC     ON m.native_id = l.native_id
# MAGIC ),
# MAGIC -- a seat whose current profile name has a non-Latin letter: the rebind would compare it (same script)
# MAGIC same_script AS (
# MAGIC   SELECT DISTINCT o.native_id, o.pos
# MAGIC   FROM on_work o
# MAGIC   JOIN openalex.works.work_authors wa ON wa.work_id = o.work_id AND wa.author_sequence = o.pos
# MAGIC   JOIN openalex.authors.openalex_authors oa ON oa.id = wa.author_id
# MAGIC   WHERE COALESCE(NULLIF(TRIM(oa.display_name), ''), TRIM(oa.full_name)) RLIKE '[\\p{L}&&[^\\p{IsLatin}]]'
# MAGIC ),
# MAGIC -- a claim or an affiliation-string curation that names the seat by either name keeps the seat as it is
# MAGIC curated AS (
# MAGIC   SELECT DISTINCT o.native_id, o.pos
# MAGIC   FROM on_work o
# MAGIC   JOIN (SELECT work_id, TRIM(raw_author_name) AS nm FROM openalex.works.work_author_claim_curations) c
# MAGIC     ON c.work_id = o.work_id AND c.nm IN (o.profile_name, o.byline_name)
# MAGIC   UNION
# MAGIC   SELECT DISTINCT o.native_id, o.pos
# MAGIC   FROM on_work o
# MAGIC   JOIN openalex.works.work_curated_affiliation_strings a
# MAGIC     ON a.work_id = o.work_id AND TRIM(a.raw_author_name) IN (o.profile_name, o.byline_name)
# MAGIC ),
# MAGIC kept AS (
# MAGIC   SELECT DISTINCT o.native_id, o.pos, o.byline_name, o.n_seats FROM on_work o
# MAGIC   LEFT ANTI JOIN same_script s ON s.native_id = o.native_id AND s.pos = o.pos
# MAGIC   LEFT ANTI JOIN curated c ON c.native_id = o.native_id AND c.pos = o.pos
# MAGIC )
# MAGIC SELECT native_id,
# MAGIC   TRANSFORM(SEQUENCE(0, MAX(n_seats) - 1), i -> TRY_ELEMENT_AT(MAP_FROM_ENTRIES(COLLECT_LIST(STRUCT(pos, byline_name))), i)) AS names,
# MAGIC   COUNT(*) AS n_listed,
# MAGIC   MAX(n_seats) AS n_seats  -- CreateWorksBase applies the row only to a byline of this many seats
# MAGIC FROM kept
# MAGIC GROUP BY native_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS records, SUM(n_listed) AS seats FROM openalex.mag.mag_byline_script_names
