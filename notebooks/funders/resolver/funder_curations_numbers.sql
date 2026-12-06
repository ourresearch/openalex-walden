-- A funder's own grant-number formats (oxjob #3033, Funder Curations: funder_curated_number_patterns, each a checked regex),
-- applied after the number steps: a number the record lists under two or more funders and no funder's registry or tested
-- format owns ('held: cross-listed') is kept for the one funder on the record whose curated format it fits, when exactly one
-- does. A number another funder on the record owns by its registry or format stays held: that evidence is the funder's own.
-- Inputs: funder_mention_number_resolution, funder_mention_resolution, funder_mentions, funder_curated_number_patterns.
CREATE OR REPLACE TEMP VIEW fc_pattern_numbers AS
WITH held AS (
 SELECT n.mention_id, n.award_id, n.funder_id, m.source, m.record_id, lower(trim(n.award_id)) num
 FROM funder_mention_number_resolution n JOIN funder_mentions m ON m.mention_id = n.mention_id
 WHERE NOT n.kept AND n.reason = 'held: cross-listed'),
rec AS (SELECT DISTINCT source, record_id, funder_id FROM funder_mention_resolution WHERE funder_id IS NOT NULL),
fits AS (
 SELECT DISTINCT h.source, h.record_id, h.num, p.funder_id
 FROM held h
 JOIN rec ON rec.source = h.source AND rec.record_id = h.record_id
 JOIN funder_curated_number_patterns p ON p.funder_id = rec.funder_id
 WHERE regexp_like(upper(trim(h.award_id)), p.regex)),
one AS (SELECT source, record_id, num, max(funder_id) funder_id FROM fits GROUP BY source, record_id, num HAVING count(DISTINCT funder_id) = 1)
SELECT DISTINCT h.mention_id, h.award_id
FROM held h JOIN one o ON o.source = h.source AND o.record_id = h.record_id AND o.num = h.num AND o.funder_id = h.funder_id;
