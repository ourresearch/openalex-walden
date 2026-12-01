-- Funder lineage for the shared funder name matcher (oxjob #2373; name-matcher-1123, 23 Nov 2026). Kyle, 19 Nov, decision 2:
-- sub-funders follow ROR parent/child links. A funder's ancestors here are:
--   'ror parent'  its ROR reaches the ancestor's ROR through ROR parent links, up to 4 steps (ror_parent holds ROR's "parent"
--                 rows and its mirrored "child" rows: ROR lists some links on one side only);
--   'same ror'    both carry one ROR and the ancestor's own name is one of that ROR's names while the funder's is not (a
--                 programme filed under its body's ROR, "NSFC Young Scientists Fund" on NSFC's);
--   'programme'   a programme or unit under the record of its body's ROR (funder_programme_parents.csv: the no-ror-funders
--                 review of 19 Nov, rows decided high, medium or by rule; funder-catalogue's reviewed rows, 30 Nov). A row counts
--                 for a record with no ROR, or with a ROR whose ROR parents are none of our funders (CMAT under Minho); a ROR
--                 parent that is one of our funders always wins.
-- It replaces openalex.transient.oxjob624_funder_anc for the matcher's child and parent choices: that table files NSFC under
-- 37 ancestors (US DOE among them). funding-designs' LINEAGE.md (23 Nov) designs the lineage table every reader will share;
-- this view is the matcher's until that exists.
-- Inputs: ror_parent(child_rk, parent_rk), funder_resolver_catalogue, funder_resolver_ror_names, funder_programme_parents.
CREATE OR REPLACE TEMP VIEW funder_resolver_lineage AS
WITH p1 AS (SELECT child_rk rk, parent_rk ark, 1 d FROM ror_parent),
p2 AS (SELECT a.rk, b.parent_rk ark, 2 d FROM p1 a JOIN ror_parent b ON b.child_rk = a.ark),
p3 AS (SELECT a.rk, b.parent_rk ark, 3 d FROM p2 a JOIN ror_parent b ON b.child_rk = a.ark),
p4 AS (SELECT a.rk, b.parent_rk ark, 4 d FROM p3 a JOIN ror_parent b ON b.child_rk = a.ark),
rp AS (SELECT rk, ark, min(d) d FROM (SELECT * FROM p1 UNION ALL SELECT * FROM p2 UNION ALL SELECT * FROM p3 UNION ALL SELECT * FROM p4) x
       WHERE rk <> ark GROUP BY rk, ark),
c AS (SELECT funder_id, ror_key, display_key FROM funder_resolver_catalogue WHERE ror_key IS NOT NULL),
own AS (SELECT DISTINCT c.funder_id, c.ror_key FROM c JOIN funder_resolver_ror_names n ON n.ror_key = c.ror_key AND n.name_key = c.display_key),
pr AS (SELECT DISTINCT p.funder_id, o.funder_id ancestor_id FROM funder_programme_parents p   -- a listed row counts unless a ROR parent is one of our funders
       JOIN funder_resolver_catalogue k ON k.funder_id = p.funder_id AND (k.ror_key IS NULL OR NOT EXISTS (
         SELECT 1 FROM rp JOIN funder_resolver_catalogue a ON a.ror_key = rp.ark WHERE rp.rk = k.ror_key))
       JOIN own o ON o.ror_key = lower(trim(p.parent_ror)))
SELECT f.funder_id, g.funder_id ancestor_id, min(rp.d) depth, 'ror parent' via
FROM c f JOIN rp ON rp.rk = f.ror_key JOIN c g ON g.ror_key = rp.ark GROUP BY f.funder_id, g.funder_id
UNION ALL
SELECT f.funder_id, g.funder_id, 0, 'same ror' FROM c f JOIN own g ON g.ror_key = f.ror_key AND g.funder_id <> f.funder_id
WHERE f.funder_id NOT IN (SELECT funder_id FROM own)
UNION ALL
SELECT funder_id, ancestor_id, 1, 'programme' FROM pr
UNION ALL
-- a programme's body's ancestors are the programme's too ("Young Scientists Fund" -> NSFC -> its parents)
SELECT pr.funder_id, a.funder_id, min(rp.d) + 1, 'programme' FROM pr JOIN c b ON b.funder_id = pr.ancestor_id JOIN rp ON rp.rk = b.ror_key
JOIN c a ON a.ror_key = rp.ark GROUP BY pr.funder_id, a.funder_id;
