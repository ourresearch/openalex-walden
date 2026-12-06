-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Grant numbers on the final answers (oxjob #2373, prototype)
-- MAGIC
-- MAGIC Written by `scripts/build_funder_resolver_notebook.py`. Runs after `FunderMatcherNightly`, which writes each mention's
-- MAGIC final answer: the first pass's number steps read it, so a name the matcher answers keeps its numbers behind the same
-- MAGIC guards (#1303's links-only rule is gone).

-- COMMAND ----------

SELECT assert_true((SELECT count(*) FROM openalex.funders.funder_mention_resolution)=(SELECT count(DISTINCT mention_id) FROM openalex.funders.funder_mention_resolution) AND (SELECT count(*) FROM openalex.funders.funder_mention_resolution)=(SELECT count(*) FROM openalex.funders.funder_resolver_rules) AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_rules r LEFT ANTI JOIN openalex.funders.funder_mention_resolution f ON f.mention_id = r.mention_id),'Funder resolver numbers: the final answers are not this run (FunderMatcherNightly did not write them)')

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fc_excluded_mentions AS
SELECT DISTINCT r.mention_id
FROM openalex.funders.funder_mention_resolution r
JOIN openalex.funders.funder_mentions m ON m.mention_id = r.mention_id
JOIN (SELECT DISTINCT name_key, funder_id FROM openalex.funders.funder_curated_names WHERE rule = 'excluded') x
  ON x.funder_id = r.funder_id AND (x.name_key = m.name_key OR x.name_key = m.leaf_key)
WHERE r.funder_id IS NOT NULL

-- COMMAND ----------

-- oxjob #3033: a name the funder excluded never links it, whatever rule, table or model pick answered it
MERGE INTO openalex.funders.funder_mention_resolution t USING openalex.funders.funder_resolver_step_fc_excluded_mentions s ON t.mention_id = s.mention_id
WHEN MATCHED THEN UPDATE SET t.funder_id = NULL, t.hold_reason = 'excluded_by_funder', t.resolution_path = 'excluded by the funder'

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_record_funders AS
SELECT r.mention_id, r.source, r.record_id, r.funder_id, r.hold_reason, coalesce(c.family_id, concat('name:', m.name_key)) lister
FROM openalex.funders.funder_mention_resolution r
JOIN openalex.funders.funder_mentions m ON m.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = r.funder_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_number_evidence AS
SELECT x.source, x.record_id, x.num, x.funder_id, x.lister, bool_or(k.funder_id IS NOT NULL) in_registry, bool_or(x.exact_format) exact_format
FROM (SELECT f.source, f.record_id, f.funder_id, f.lister, n.num,
       openalex.awards.award_norm_key(f.funder_id, n.award_id, 'paper') award_key,
       coalesce(openalex.awards.award_fits_format(f.funder_id, n.award_id), false)
         AND translate(lower(openalex.awards.award_norm_key(f.funder_id, n.award_id, 'paper')), ' -_/.:', '') = translate(n.num, ' -_/.:', '') exact_format
      FROM (SELECT DISTINCT source, record_id, funder_id, lister FROM openalex.funders.funder_resolver_step_fr_record_funders WHERE funder_id IS NOT NULL) f
      JOIN (SELECT DISTINCT r.source, r.record_id, n.award_id, lower(trim(n.award_id)) num
            FROM openalex.funders.funder_resolver_step_fr_record_funders r JOIN openalex.funders.funder_mention_numbers n ON n.mention_id = r.mention_id) n
        ON n.source = f.source AND n.record_id = f.record_id) x
LEFT JOIN (SELECT DISTINCT funder_id, award_key FROM openalex.funders.funder_registry_keys) k ON k.funder_id = x.funder_id AND k.award_key = x.award_key
GROUP BY x.source, x.record_id, x.num, x.funder_id, x.lister

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_number_shape_owner AS
WITH l AS (
 SELECT DISTINCT r.source, r.record_id, r.lister, r.funder_id, lower(trim(n.award_id)) num,
  translate(upper(trim(n.award_id)), '0123456789', '9999999999') lshape
 FROM openalex.funders.funder_resolver_step_fr_record_funders r JOIN openalex.funders.funder_mention_numbers n ON n.mention_id = r.mention_id),
g AS (SELECT l.*, translate(l.lshape, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA') gshape FROM l),
s AS (
 SELECT g.source, g.record_id, g.lister, g.funder_id, g.num, g.lshape, coalesce(sl.n, 0) nl, coalesce(sg.n, 0) ng, t.n total,
  sl.rk rkl, sg.rk rkg
 FROM g
 LEFT JOIN openalex.funders.funder_number_shapes sl ON sl.funder_id = g.funder_id AND sl.kind = 'L' AND sl.shape = g.lshape
 LEFT JOIN openalex.funders.funder_number_shapes sg ON sg.funder_id = g.funder_id AND sg.kind = 'G' AND sg.shape = g.gshape
 LEFT JOIN openalex.funders.funder_number_shapes t ON t.funder_id = g.funder_id AND t.kind = 'T'),
rec AS (
 SELECT source, record_id, num, max(lshape) lshape, max(nl) >= 3 use_l, bool_or(funder_id IS NULL OR coalesce(total, 0) = 0) untested
 FROM s GROUP BY source, record_id, num),
lst AS (
 SELECT DISTINCT s.source, s.record_id, s.num, s.lister, s.funder_id,
  CAST(CASE WHEN r.use_l THEN s.nl ELSE s.ng END AS DOUBLE) / s.total sh, CASE WHEN r.use_l THEN s.nl ELSE s.ng END n,
  CASE WHEN r.use_l THEN s.rkl ELSE s.rkg END shape_rank
 FROM s JOIN rec r ON r.source = s.source AND r.record_id = s.record_id AND r.num = s.num
 WHERE s.funder_id IS NOT NULL AND s.total > 0),
rk AS (SELECT lst.*, row_number() OVER (PARTITION BY source, record_id, num ORDER BY sh DESC, funder_id) k FROM lst)
SELECT a.source, a.record_id, a.num, a.funder_id
FROM rk a
JOIN rec r ON r.source = a.source AND r.record_id = a.record_id AND r.num = a.num
LEFT JOIN (SELECT x.source, x.record_id, x.num, x.lister, max(y.sh) sh FROM rk x JOIN rk y ON y.source = x.source AND y.record_id = x.record_id
           AND y.num = x.num AND y.lister <> x.lister WHERE x.k = 1 GROUP BY x.source, x.record_id, x.num, x.lister) b
 ON b.source = a.source AND b.record_id = a.record_id AND b.num = a.num
WHERE a.k = 1
 AND a.shape_rank <= 3
 AND a.n >= CASE WHEN r.use_l THEN 5 ELSE 30 END
 AND a.sh >= CASE WHEN r.use_l THEN 0.001 ELSE 0.05 END
 AND coalesce(b.sh, 0) * 20 <= a.sh
 AND (NOT r.untested OR (r.use_l AND regexp_like(r.lshape, '[A-Z]')))

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_mention_number_resolution AS
WITH listed AS (
 SELECT r.source, r.record_id, lower(trim(n.award_id)) num, count(DISTINCT r.lister) listers
 FROM openalex.funders.funder_resolver_step_fr_record_funders r JOIN openalex.funders.funder_mention_numbers n ON n.mention_id = r.mention_id
 GROUP BY r.source, r.record_id, lower(trim(n.award_id))),
owned AS (
 SELECT source, record_id, num, count(DISTINCT lister) owners
 FROM openalex.funders.funder_resolver_step_fr_number_evidence WHERE in_registry OR exact_format GROUP BY source, record_id, num)
SELECT w.mention_id, n.award_id, w.funder_id, l.listers,
 CASE WHEN coalesce(e.in_registry, false) OR coalesce(e.exact_format, false) THEN true
      WHEN o.owners >= 1 THEN false WHEN l.listers = 1 THEN true ELSE coalesce(so.funder_id = w.funder_id, false) END kept,
 CASE WHEN coalesce(e.in_registry, false) THEN 'in the registry' WHEN coalesce(e.exact_format, false) THEN 'fits the format'
      WHEN o.owners >= 1 THEN 'held: another funder on the record owns it'
      WHEN l.listers = 1 THEN 'one funder' WHEN so.funder_id = w.funder_id THEN 'cross-listed, shaped like its numbers'
      ELSE 'held: cross-listed' END reason
FROM openalex.funders.funder_resolver_step_fr_record_funders w
JOIN openalex.funders.funder_mention_numbers n ON n.mention_id = w.mention_id
JOIN listed l ON l.source = w.source AND l.record_id = w.record_id AND l.num = lower(trim(n.award_id))
LEFT JOIN openalex.funders.funder_resolver_step_fr_number_evidence e ON e.source = w.source AND e.record_id = w.record_id AND e.num = lower(trim(n.award_id)) AND e.funder_id = w.funder_id
LEFT JOIN owned o ON o.source = w.source AND o.record_id = w.record_id AND o.num = lower(trim(n.award_id))
LEFT JOIN openalex.funders.funder_resolver_step_fr_number_shape_owner so ON so.source = w.source AND so.record_id = w.record_id AND so.num = lower(trim(n.award_id))
WHERE w.funder_id IS NOT NULL AND w.hold_reason IS NULL

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fc_pattern_numbers AS
WITH held AS (
 SELECT n.mention_id, n.award_id, n.funder_id, m.source, m.record_id, lower(trim(n.award_id)) num
 FROM openalex.funders.funder_mention_number_resolution n JOIN openalex.funders.funder_mentions m ON m.mention_id = n.mention_id
 WHERE NOT n.kept AND n.reason = 'held: cross-listed'),
rec AS (SELECT DISTINCT source, record_id, funder_id FROM openalex.funders.funder_mention_resolution WHERE funder_id IS NOT NULL),
fits AS (
 SELECT DISTINCT h.source, h.record_id, h.num, p.funder_id
 FROM held h
 JOIN rec ON rec.source = h.source AND rec.record_id = h.record_id
 JOIN openalex.funders.funder_curated_number_patterns p ON p.funder_id = rec.funder_id
 WHERE regexp_like(upper(trim(h.award_id)), p.regex)),
one AS (SELECT source, record_id, num, max(funder_id) funder_id FROM fits GROUP BY source, record_id, num HAVING count(DISTINCT funder_id) = 1)
SELECT DISTINCT h.mention_id, h.award_id
FROM held h JOIN one o ON o.source = h.source AND o.record_id = h.record_id AND o.num = h.num AND o.funder_id = h.funder_id

-- COMMAND ----------

-- oxjob #3033: a cross-listed number that fits one funder's own format on the record is that funder's
MERGE INTO openalex.funders.funder_mention_number_resolution t USING openalex.funders.funder_resolver_step_fc_pattern_numbers s
ON t.mention_id = s.mention_id AND t.award_id = s.award_id
WHEN MATCHED THEN UPDATE SET t.kept = true, t.reason = 'fits the funder''s own format'

-- COMMAND ----------

SELECT source, coalesce(resolution_path,'unresolved') resolution_path, coalesce(hold_reason,'-') hold_reason, count(*) mentions
FROM openalex.funders.funder_mention_resolution GROUP BY 1,2,3 ORDER BY 1, mentions DESC
