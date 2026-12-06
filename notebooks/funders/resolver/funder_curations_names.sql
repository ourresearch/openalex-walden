-- Names a funder said never mean it (oxjob #3033, Funder Curations: funder_curated_names rule 'excluded'), applied to the final
-- answers after the funder name matcher has written them, so no rule, table or model pick can link the funder on that name.
-- FunderResolverNumbers sets these mentions' funder to none (hold 'excluded_by_funder') before the number steps read them.
-- Inputs: funder_mention_resolution (the final answers), funder_mentions, funder_curated_names(name_key, funder_id, rule).
-- The name is compared in key form (funder_name_key), as written and as its piped leaf.
CREATE OR REPLACE TEMP VIEW fc_excluded_mentions AS
SELECT DISTINCT r.mention_id
FROM funder_mention_resolution r
JOIN funder_mentions m ON m.mention_id = r.mention_id
JOIN (SELECT DISTINCT name_key, funder_id FROM funder_curated_names WHERE rule = 'excluded') x
  ON x.funder_id = r.funder_id AND (x.name_key = m.name_key OR x.name_key = m.leaf_key)
WHERE r.funder_id IS NOT NULL;
