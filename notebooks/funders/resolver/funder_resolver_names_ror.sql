-- The names every matching rule reads (oxjob #2373; name-matcher round 5, 23 Nov 2026): our own records' names, plus every
-- name ROR gives the funder's own ROR record (labels, aliases, acronyms in every language), plus the names of a ROR record
-- that ROR links to it as predecessor or successor when no funder record of ours carries that record (a rename: India's SERB
-- and ANRF; ROR already lists Germany's BMFTR on the BMBF record). Names our record already has are not repeated.
-- A funder's own ROR: the only funder record on that ROR, or, when several records share it, the one whose own display name is
-- one of that ROR record's names. Round 4 (OPEN-CLASSES.md): ROR labels we did not load left 1.0% of the Crossref-ID gold list
-- open, renames 0.7%.
-- Inputs: funder_resolver_own_names (our records' names), funder_resolver_ror_names, funder_resolver_catalogue,
--   ror_renames(old_rk, new_rk) (ROR's successor and predecessor links).
CREATE OR REPLACE TEMP VIEW funder_resolver_names AS
WITH rc AS (SELECT ror_key, count(*) n FROM funder_resolver_catalogue WHERE ror_key IS NOT NULL GROUP BY ror_key),
dn AS (SELECT DISTINCT c.funder_id, c.ror_key FROM funder_resolver_catalogue c
       JOIN funder_resolver_ror_names r ON r.ror_key = c.ror_key AND r.name_key = c.display_key),
dnc AS (SELECT ror_key, count(*) n FROM dn GROUP BY ror_key),
own AS (SELECT c.funder_id, c.ror_key FROM funder_resolver_catalogue c JOIN rc ON rc.ror_key = c.ror_key WHERE rc.n = 1
        UNION
        SELECT dn.funder_id, dn.ror_key FROM dn JOIN dnc ON dnc.ror_key = dn.ror_key JOIN rc ON rc.ror_key = dn.ror_key
        WHERE dnc.n = 1 AND rc.n > 1),
rn AS (SELECT o.funder_id, x.new_rk rk FROM own o JOIN ror_renames x ON x.old_rk = o.ror_key
       UNION
       SELECT o.funder_id, x.old_rk FROM own o JOIN ror_renames x ON x.new_rk = o.ror_key),
rn_free AS (SELECT rn.funder_id, rn.rk FROM rn LEFT JOIN rc ON rc.ror_key = rn.rk WHERE rc.ror_key IS NULL),
extra AS (SELECT r.name_key, r.raw_key, o.funder_id FROM own o JOIN funder_resolver_ror_names r ON r.ror_key = o.ror_key
          UNION
          SELECT r.name_key, r.raw_key, f.funder_id FROM rn_free f JOIN funder_resolver_ror_names r ON r.ror_key = f.rk),
-- ROR's names only add: a name another funder already owns, among our own names or among these additions, is left out, so it
-- never turns one of our names into a shared one (first try: NCATS's ROR lists "NCRR" and 1,918 "NCRR NIH HHS" answers on a 1%
-- sample went unanswered)
own_cnt AS (SELECT name_key, count(DISTINCT funder_id) n, max(funder_id) funder_id FROM funder_resolver_own_names GROUP BY name_key),
ext_cnt AS (SELECT name_key, count(DISTINCT funder_id) n FROM extra GROUP BY name_key)
SELECT name_key, raw_key, funder_id, is_display FROM funder_resolver_own_names
UNION ALL
SELECT e.name_key, e.raw_key, e.funder_id, false is_display FROM extra e
JOIN ext_cnt x ON x.name_key = e.name_key AND x.n = 1
LEFT JOIN own_cnt o ON o.name_key = e.name_key
WHERE e.name_key <> '' AND o.name_key IS NULL;
