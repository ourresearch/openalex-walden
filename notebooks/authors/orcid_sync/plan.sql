-- oxjob #3346 ORCID sync, part 2 of 3 (plan): decide, for every seat, whether it should follow the ORCID iD its evidence names.
-- The daily job "ORCID Sync" (jobs/orcid_sync.yaml) runs reconcile -> plan -> (gate) -> write -> reconcile, outside the End 2 End;
-- its writes to work_authors publish with the next night, like any daytime seat move. This part writes only the sync's own tables.
-- Evidence per seat: its own printed iD (on one seat of the work; data deposits left out), else an ORCID claim (an active record lists
-- the work's DOI and exactly one seat of the work fits the record's surname + first initial; only on a seat printing no iD). No
-- other test on the claim (#3346, 19 Dec 2026). The receiving profile must be the iD's only holder (#2225's vetoes removed) and pass
-- the receiving-profile check (orcid_sync_holders.ok; rule v2 until #2225 fixes holders). A printed iD moves a seat only once the
-- move guard has read that move and found the seat to be the receiving profile's person (orcid_sync_guard, filled by the job's guard
-- task: a seat first planned today, held 'unguarded', is read after the plan and moves tomorrow). Each decision is one row of
-- orcid_sync_candidates (replaced each run); the operations of buckets that are 'on' go to orcid_sync_ops before any write.
-- Withdrawals: a seat the sync placed on a claim goes back where it came from when a newer version of that ORCID record no longer
-- lists the DOI, on two days running, with every forward guard re-run.
-- Modes per bucket in author_orcid_sync_control (off | shadow | on; no row = shadow; duplicate or unknown rows = off).
-- An iD whose every holder #2225 vetoed has no profile to go to. Its printed seats (bucket mint_printed) are ordinary operations with
-- to_author_id still NULL: write.sql creates the iD's profile and fills it in just before the move. The bucket is on only by its own
-- control row, and only then does the guard read its seats. Claims alone never mint (mint_claim stays shadow): they follow once the
-- profile exists.
-- Revert: work/orcid_sync/v2/revert.py in oxjob #3346 (ops pre-images, newest run first).
-- CELL setup
SET TIME ZONE 'UTC';
-- (the tables are created by reconcile.sql, which runs first)
DECLARE OR REPLACE VARIABLE sync_run_id STRING DEFAULT concat(date_format(current_timestamp(), 'yyyyMMdd-HHmmss'), '-', left(uuid(), 8));
DECLARE OR REPLACE VARIABLE sync_started TIMESTAMP DEFAULT current_timestamp();
INSERT INTO openalex.authors.orcid_sync_runs (run_id, started_at, status) VALUES (sync_run_id, sync_started, 'planning');

-- the run's modes, read once: duplicate rows for a bucket or an unknown mode turn that bucket off; mint_claim stays shadow, and
-- mint_printed takes its mode from its own control row only (never from '*'), 10,000 seats a run unless the row says otherwise
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_modes AS
WITH c AS (SELECT bucket, count(*) AS n, first(mode) AS mode, first(max_seats) AS max_seats FROM openalex.authors.author_orcid_sync_control GROUP BY bucket),
v AS (SELECT bucket, CASE WHEN n = 1 AND mode IN ('off', 'shadow', 'on') THEN mode ELSE 'off' END AS mode, CASE WHEN n = 1 THEN max_seats END AS max_seats FROM c),
b AS (SELECT explode(array('printed_blank', 'printed_idless', 'printed_otherid', 'claim_blank', 'claim_idless', 'claim_otherid', 'mint_printed', 'mint_claim', 'withdrawn')) AS bucket)
SELECT b.bucket,
       CASE WHEN b.bucket = 'mint_claim' THEN 'shadow' WHEN b.bucket = 'mint_printed' THEN coalesce(v.mode, 'shadow')
            ELSE coalesce(v.mode, d.mode, 'shadow') END AS mode,
       coalesce(v.max_seats, CASE WHEN b.bucket IN ('withdrawn', 'mint_printed') THEN 10000 END) AS max_seats,
       coalesce(d.max_seats, 300000) AS anomaly_cap, sync_run_id AS run_id
FROM b LEFT JOIN v ON v.bucket = b.bucket LEFT JOIN v d ON d.bucket = '*';

-- CELL snapshot
-- ORCID records, read once: one row per (iD, DOI) with the record's name keys and version (last_modified_date), plus one row per
-- active record with doi NULL (so a record whose last DOI went is still known to be present)
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_snapshot CLUSTER BY (orcid) AS
WITH r AS (
  SELECT upper(right(trim(orcid), 19)) AS orcid, works, fetched_at, last_modified_date AS record_modified,
    REGEXP_REPLACE(TRANSLATE(REPLACE(REPLACE(REPLACE(REPLACE(LOWER(TRIM(family_name)), 'ß', 'ss'), 'æ', 'ae'), 'œ', 'oe'), '-', ' '),
      'áàâäãåāăąǎçćčĉċďđéèêëēėęěĕğĝġģíìîïīįıĭǐĩķłľĺļñńňņóòôöõøōőǒŏřŕŗśšşșŝťţțúùûüūůűųǔũŭýÿŷžźżþðĥħĵ',
      'aaaaaaaaaacccccddeeeeeeeeeggggiiiiiiiiiikllllnnnnoooooooooorrrssssstttuuuuuuuuuuuyyyzzztdhhj'), '[^a-z ]', '') AS fam_f,
    REGEXP_REPLACE(TRANSLATE(REPLACE(REPLACE(REPLACE(REPLACE(LOWER(TRIM(given_names)), 'ß', 'ss'), 'æ', 'ae'), 'œ', 'oe'), '-', ' '),
      'áàâäãåāăąǎçćčĉċďđéèêëēėęěĕğĝġģíìîïīįıĭǐĩķłľĺļñńňņóòôöõøōőǒŏřŕŗśšşșŝťţțúùûüūůűųǔũŭýÿŷžźżþðĥħĵ',
      'aaaaaaaaaacccccddeeeeeeeeeggggiiiiiiiiiikllllnnnnoooooooooorrrssssstttuuuuuuuuuuuyyyzzztdhhj'), '[^a-z ]', '') AS giv_f
  FROM openalex.orcid.records WHERE status = 'active' AND error_message IS NULL AND works IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY upper(right(trim(orcid), 19)) ORDER BY fetched_at DESC) = 1),
n AS (
  -- name keys: the whole surname joined (any length: Li, Wu), and each surname token of 3+ letters that is not a particle (van, de)
  SELECT orcid, works, fetched_at, record_modified, NULLIF(REGEXP_REPLACE(fam_f, ' ', ''), '') AS reg_last,
         NULLIF(LEFT(REGEXP_REPLACE(giv_f, ' ', ''), 1), '') AS reg_initial,
         array_distinct(filter(concat(array(NULLIF(REGEXP_REPLACE(fam_f, ' ', ''), '')),
                                      filter(SPLIT(fam_f, ' '), t -> length(t) >= 3 AND NOT array_contains(array('van', 'von', 'der', 'den', 'del',
                                        'della', 'dos', 'das', 'los', 'las', 'san', 'bin', 'ibn', 'abu', 'ben', 'mac', 'les', 'dei', 'degli', 'ter', 'ten'), t))),
                               t -> t IS NOT NULL AND t <> '')) AS last_keys
  FROM r),
d AS (
  SELECT n.orcid, regexp_replace(lower(trim(d0)), '^(https?://(dx\\.)?doi\\.org/|doi:\\s*)', '') AS doi,
         CASE WHEN x.source.orcid = n.orcid THEN 'hand' WHEN lower(x.source.name) LIKE '%scopus%' THEN 'scopus'
              WHEN lower(x.source.name) RLIKE 'web of science|researcherid|publons' THEN 'wos'
              WHEN lower(x.source.name) LIKE '%crossref%' THEN 'crossref' ELSE 'other' END AS src
  FROM n LATERAL VIEW explode(n.works) t AS x
  LATERAL VIEW explode(array_distinct(filter(
      concat(array(x.doi), transform(filter(coalesce(x.external_ids, array()), e -> lower(e.type) = 'doi' AND coalesce(e.relationship, 'self') = 'self'),
                                     e -> coalesce(e.normalized, e.value))), z -> nullif(trim(z), '') IS NOT NULL))) u AS d0)
SELECT n.orcid, d.doi, d.srcs, n.reg_last, n.reg_initial, n.last_keys, n.fetched_at, n.record_modified
FROM n JOIN (SELECT orcid, doi, array_sort(collect_set(src)) AS srcs FROM d WHERE doi <> '' GROUP BY 1, 2) d ON d.orcid = n.orcid
UNION ALL
SELECT orcid, CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>), reg_last, reg_initial, last_keys, fetched_at, record_modified FROM n;

-- completeness: claims need over 1M active records and a refresh in the last 3 days (10,000+ records fetched); withdrawals also
-- need at least 98% of the most records and DOIs any run of the last 30 days read (a circuit breaker: each withdrawal itself needs
-- a newer version of its record)
DECLARE OR REPLACE VARIABLE sync_active BIGINT DEFAULT 0;
DECLARE OR REPLACE VARIABLE sync_dois BIGINT DEFAULT 0;
DECLARE OR REPLACE VARIABLE sync_recent BIGINT DEFAULT 0;
SET VAR (sync_active, sync_dois, sync_recent) = (
  SELECT count_if(doi IS NULL), count_if(doi IS NOT NULL), count_if(doi IS NULL AND fetched_at >= current_timestamp() - INTERVAL 3 DAYS)
  FROM openalex.authors.orcid_sync_snapshot);
DECLARE OR REPLACE VARIABLE sync_claims_ok BOOLEAN DEFAULT FALSE;
SET VAR sync_claims_ok = coalesce(sync_active > 1000000 AND sync_recent >= 10000, false);
DECLARE OR REPLACE VARIABLE sync_withdrawals_ok BOOLEAN DEFAULT FALSE;
SET VAR sync_withdrawals_ok = coalesce(sync_claims_ok AND (
  SELECT count(*) >= 1 AND sync_active >= 0.98 * max(active_records) AND sync_dois >= 0.98 * max(record_dois)
  FROM openalex.authors.orcid_sync_runs WHERE status IN ('planned', 'writing', 'complete', 'abandoned') AND claims_ok
    AND started_at >= current_timestamp() - INTERVAL 30 DAYS), false);

-- CELL claims
-- (iD, core work) for every DOI an active record lists; a DOI on two core works is ambiguous and left out
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_claims CLUSTER BY (work_id) AS
WITH ow AS (
  SELECT regexp_replace(lower(trim(doi)), '^(https?://(dx\\.)?doi\\.org/|doi:\\s*)', '') AS doi, min(id) AS work_id, count(*) AS n
  FROM openalex.works.openalex_works_base WHERE doi IS NOT NULL AND NOT coalesce(is_xpac, false) GROUP BY 1)
SELECT s.orcid, ow.work_id, s.doi, s.srcs, s.reg_last, s.reg_initial, s.last_keys, s.record_modified
FROM openalex.authors.orcid_sync_snapshot s JOIN ow ON ow.doi = s.doi
WHERE sync_claims_ok AND s.doi IS NOT NULL AND ow.n = 1 AND ow.doi <> '';

-- CELL evidence
-- every byline position of the works that print an iD or carry a claim, read once from works_base
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_positions CLUSTER BY (work_id) AS
SELECT b.id AS work_id, CAST(t.pos AS BIGINT) AS author_sequence, trim(t.a.raw_author_name) AS nm,
       upper(regexp_extract(coalesce(t.a.raw_orcid, ''), '([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9Xx])', 1)) AS o,
       nullif(trim(t.a.raw_orcid), '') IS NOT NULL AS prints,
       (b.primary_location.provenance <=> 'datacite' OR b.type <=> 'dataset') AS deposit
FROM openalex.works.openalex_works_base b LATERAL VIEW posexplode(b.authorships) t AS pos, a
WHERE NOT coalesce(b.is_xpac, false)
  AND (exists(b.authorships, z -> nullif(trim(z.raw_orcid), '') IS NOT NULL) OR b.id IN (SELECT work_id FROM openalex.authors.orcid_sync_claims));

-- one piece of evidence per seat: a usable printed iD, else the one claim that fits it
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_evidence CLUSTER BY (work_id) AS
WITH pu AS (SELECT work_id, author_sequence, o, nm FROM openalex.authors.orcid_sync_positions
            WHERE o <> '' AND NOT deposit QUALIFY count(*) OVER (PARTITION BY work_id, o) = 1),
pn AS (SELECT p.work_id, p.author_sequence, p.nm, p.prints, an.match_last, LEFT(an.match_first, 1) AS initial, an.raw_author_name IS NOT NULL AS parsed
       FROM openalex.authors.orcid_sync_positions p LEFT JOIN openalex.authors.author_names an ON an.raw_author_name = p.nm
       WHERE p.work_id IN (SELECT work_id FROM openalex.authors.orcid_sync_claims)),
ck AS (SELECT c.orcid, c.work_id, c.doi, c.srcs, c.reg_last, c.reg_initial, c.record_modified, k AS last_key
       FROM openalex.authors.orcid_sync_claims c LATERAL VIEW explode(c.last_keys) t AS k WHERE c.reg_initial IS NOT NULL),
fit AS (SELECT ck.orcid, ck.work_id, ck.doi, ck.srcs, ck.record_modified, length(ck.reg_last) <= 2 AS short_name,
               count(DISTINCT pn.author_sequence) AS n_fit, min(pn.author_sequence) AS author_sequence
        FROM ck JOIN pn ON pn.work_id = ck.work_id AND pn.initial = ck.reg_initial AND pn.match_last = ck.last_key
        GROUP BY 1, 2, 3, 4, 5, 6),
-- a seat whose name did not parse but holds the record's surname could be the person too: the claim is ambiguous
unparsed AS (SELECT DISTINCT c.orcid, c.work_id FROM openalex.authors.orcid_sync_claims c
             JOIN pn ON pn.work_id = c.work_id AND NOT pn.parsed AND instr(lower(pn.nm), c.reg_last) > 0),
cl AS (SELECT f.work_id, f.author_sequence, f.orcid, f.doi, f.srcs, f.record_modified, f.short_name, pn.nm
       FROM fit f JOIN pn ON pn.work_id = f.work_id AND pn.author_sequence = f.author_sequence
       LEFT ANTI JOIN unparsed u ON u.orcid = f.orcid AND u.work_id = f.work_id
       WHERE f.n_fit = 1 AND NOT pn.prints
       QUALIFY count(*) OVER (PARTITION BY f.work_id, f.author_sequence) = 1)
SELECT work_id, author_sequence, o AS orcid, 'printed' AS ev, CAST(NULL AS STRING) AS doi, CAST(NULL AS ARRAY<STRING>) AS srcs,
       CAST(NULL AS TIMESTAMP) AS record_modified, false AS short_name, nm FROM pu
UNION ALL
SELECT work_id, author_sequence, orcid, 'claim', doi, srcs, record_modified, short_name, nm FROM cl;

-- CELL plan
-- #2225's vetoes as CreateAuthors applies them: a well-formed iD only, and never against a profile a person curated to that iD
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_vetoes AS
SELECT DISTINCT v.author_id, upper(right(trim(v.orcid), 19)) AS orcid
FROM openalex.authors.author_orcid_holder_vetoes v
LEFT ANTI JOIN openalex.authors.author_orcid_curations oc
  ON oc.author_id = v.author_id AND upper(right(trim(oc.curated_orcid), 19)) = upper(right(trim(v.orcid), 19))
WHERE upper(right(trim(v.orcid), 19)) RLIKE '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$';

-- holders: profiles carrying the iD, less #2225's vetoes; a vetoed profile never counts and never receives seats. An iD with
-- one holder left is a target; an iD whose every holder is vetoed is an orphan (holder NULL: it needs a new profile), also after the
-- profile build has taken the iD off the vetoed profile (hence the vetoes in hh)
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_holder_now AS
WITH hh AS (
  SELECT DISTINCT upper(right(trim(x), 19)) AS orcid, id AS author_id FROM (
    SELECT id, explode(array_union(coalesce(observed_orcids, array()), CASE WHEN orcid IS NULL THEN array() ELSE array(orcid) END)) AS x
    FROM openalex.authors.openalex_authors WHERE works_count > 0)
  UNION SELECT orcid, author_id FROM openalex.authors.orcid_sync_vetoes),
h AS (SELECT hh.orcid, count_if(v.author_id IS NULL) AS n_holders, min(CASE WHEN v.author_id IS NULL THEN hh.author_id END) AS holder
      FROM hh LEFT JOIN openalex.authors.orcid_sync_vetoes v ON v.author_id = hh.author_id AND v.orcid = hh.orcid GROUP BY hh.orcid)
SELECT orcid, n_holders, holder, n_holders = 0 AS orphan FROM h WHERE n_holders <= 1;

-- iDs without a holder that a live profile carries all the same (created on the iD since the last Authors run, or one whose iD the
-- profile build left out), vetoed profiles aside: never minted a second time
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_carried AS
SELECT DISTINCT h.orcid FROM openalex.authors.orcid_sync_holder_now h
JOIN openalex.authors.authors a ON upper(right(trim(a.orcid), 19)) = h.orcid
LEFT ANTI JOIN openalex.authors.orcid_sync_vetoes v ON v.author_id = a.id AND v.orcid = h.orcid
WHERE h.orphan;

-- seats the sync placed that another writer moved away (or may have: unknown): never moved again by the sync
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_lost_seats AS
SELECT DISTINCT work_id, author_sequence FROM openalex.authors.orcid_sync_results WHERE result IN ('lost', 'unknown');

-- forward candidates: evidence naming one holder other than where the seat sits now, with the first reason to hold it (NULL = act)
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_plan CLUSTER BY (work_id) AS
WITH x AS (
  SELECT e.*, h.holder AS to_author_id, h.orphan, wa.author_id AS from_author_id, trim(wa.raw_author_name) AS seat_name,
         wa.updated_at AS pre_updated_at,
         -- where the seat sat before the sync first moved it (an undo goes back there)
         CASE WHEN ow.work_id IS NOT NULL AND ow.to_author_id <=> wa.author_id THEN ow.from_author_id ELSE wa.author_id END AS origin_author_id
  FROM openalex.authors.orcid_sync_evidence e
  JOIN openalex.authors.orcid_sync_holder_now h ON h.orcid = e.orcid
  JOIN openalex.works.work_authors wa ON wa.work_id = e.work_id AND wa.author_sequence = e.author_sequence
  LEFT JOIN openalex.authors.orcid_sync_owned ow ON ow.work_id = e.work_id AND ow.author_sequence = e.author_sequence
  WHERE h.orphan OR NOT (wa.author_id <=> h.holder)),
y AS (
  SELECT x.*, wc.author_id AS wc_id,
         CASE WHEN x.orphan THEN concat('mint_', ev)
              ELSE concat(ev, '_', CASE WHEN x.from_author_id IS NULL THEN 'blank'
                                        -- a profile vetoed for this very iD is not its owner: the seat leaves a namesake, whether
                                        -- or not the nightly has dropped the iD from the profile yet
                                        WHEN fv.author_id IS NOT NULL OR fa.orcid IS NOT NULL OR size(coalesce(fa.observed_orcids, array())) > 0
                                        THEN 'otherid' ELSE 'idless' END)
         END AS bucket
  FROM x
  LEFT JOIN openalex.works.work_authors_curated wc ON wc.work_id = x.work_id AND wc.author_sequence = x.author_sequence
  LEFT JOIN openalex.authors.openalex_authors fa ON fa.id = x.from_author_id
  LEFT JOIN openalex.authors.orcid_sync_vetoes fv ON fv.author_id = x.from_author_id AND fv.orcid = x.orcid),
held AS (
  SELECT y.*, CASE
      WHEN NOT y.orphan AND g.ok IS NOT TRUE THEN 'holder_unchecked_or_fails'
      WHEN y.bucket = 'mint_printed' AND wv.orcid IS NULL THEN 'not_in_wave'  -- vetoed by a run that was not checked for new profiles
      WHEN y.bucket = 'mint_printed' AND cy.orcid IS NOT NULL THEN 'profile_exists'
      WHEN y.bucket = 'mint_printed' AND rec.orcid IS NULL THEN 'no_record'  -- the guard reads the seat against the owner's record
      WHEN y.bucket = 'mint_printed' AND openalex.authors.placeholder_author_name(y.seat_name) IS NOT NULL THEN 'placeholder'
      WHEN ls.work_id IS NOT NULL THEN 'lost_before'
      WHEN y.short_name THEN 'short_surname'
      WHEN ex.work_id IS NOT NULL THEN 'excluded'
      WHEN NOT (y.nm <=> y.seat_name) THEN 'name_drift'
      WHEN NOT (y.from_author_id <=> y.wc_id) THEN 'curated'
      WHEN rc.work_id IS NOT NULL THEN 'removed_by_person'
      WHEN cc.work_id IS NOT NULL THEN 'claimed_for_another'
      WHEN pin.work_id IS NOT NULL THEN 'pinned'
      WHEN ca.author_id IS NOT NULL THEN 'from_claimed_profile'
      WHEN os.work_id IS NOT NULL THEN 'holder_on_work'
      WHEN y.bucket IN ('printed_blank', 'printed_otherid', 'mint_printed') AND gd.whose IS NULL THEN 'unguarded'
      WHEN y.bucket IN ('printed_blank', 'printed_otherid', 'mint_printed') AND gd.whose <> 'went_to' THEN 'guard_held'
      ELSE NULL END AS hold_reason
  FROM y
  -- every check of the pair must pass; an unknown (NULL) judgment fails. A profile the sync created on this very iD passes while one of
  -- the guard-read seats it was created for is still there (claims that followed don't count), unless an orcid_sync_holders row says no
  LEFT JOIN (SELECT upper(right(trim(orcid), 19)) AS orcid, author_id, bool_and(coalesce(ok, false)) AS ok
             FROM (SELECT orcid, author_id, ok FROM openalex.authors.orcid_sync_holders
                   UNION ALL SELECT mi.orcid, mi.author_id, true FROM openalex.authors.orcid_sync_minted mi
                             JOIN openalex.authors.orcid_sync_owned o ON o.run_id = mi.run_id AND o.to_author_id = mi.author_id AND o.orcid = mi.orcid)
             GROUP BY 1, 2) g
    ON g.author_id = y.to_author_id AND g.orcid = y.orcid
  LEFT JOIN openalex.authors.orcid_sync_carried cy ON cy.orcid = y.orcid
  -- new profiles only for the iDs picked for one: their vetoes carry a run id of their own (oxjob #3346 mint_batch.sql)
  LEFT JOIN (SELECT DISTINCT upper(right(trim(orcid), 19)) AS orcid FROM openalex.authors.author_orcid_holder_vetoes
             WHERE run_id LIKE 'oxjob3346-mint-%') wv ON wv.orcid = y.orcid
  LEFT JOIN (SELECT orcid FROM openalex.authors.orcid_sync_snapshot WHERE doi IS NULL) rec ON rec.orcid = y.orcid
  LEFT JOIN openalex.authors.orcid_sync_lost_seats ls ON ls.work_id = y.work_id AND ls.author_sequence = y.author_sequence
  LEFT JOIN (SELECT DISTINCT work_id, author_sequence, author_id FROM openalex.authors.orcid_sync_exclusions) ex
    ON ex.work_id = y.work_id AND ex.author_sequence = y.author_sequence AND ex.author_id = y.to_author_id
  LEFT JOIN (SELECT DISTINCT work_id, author_id FROM openalex.works.work_author_remove_curations) rc
    ON rc.work_id = y.work_id AND rc.author_id = y.to_author_id
  LEFT JOIN (SELECT DISTINCT work_id, lower(trim(raw_author_name)) AS nm FROM openalex.works.work_author_claim_curations cc0
             WHERE author_id IS NOT NULL) cc
    ON cc.work_id = y.work_id AND cc.nm = lower(y.seat_name)
       AND NOT EXISTS (SELECT 1 FROM openalex.works.work_author_claim_curations c1
                       WHERE c1.work_id = y.work_id AND lower(trim(c1.raw_author_name)) = lower(y.seat_name) AND c1.author_id = y.to_author_id)
  -- another run's pin holds the seat, except the sync's own and the registry passes' (#3372 Norway, #3442 zbMATH + DBLP, #3378):
  -- the person's own ORCID record outranks a registry, so OpenAlex never falls behind ORCID on those seats (RULINGS section 3)
  LEFT JOIN (SELECT DISTINCT work_id, author_sequence, author_id FROM openalex.authors.author_rematch_pins
             WHERE coalesce(reason, '') <> 'orcid-sync' AND coalesce(reason, '') NOT LIKE 'oxjob3346%'
               AND NOT coalesce(reason, '') RLIKE '^oxjob(3372|3442|3378)-') pin
    ON pin.work_id = y.work_id AND pin.author_sequence = y.author_sequence AND pin.author_id <=> y.from_author_id
  LEFT JOIN (SELECT DISTINCT author_id FROM openalex.authors.author_claims_approved) ca ON ca.author_id = y.from_author_id
  LEFT JOIN (SELECT DISTINCT y2.work_id, y2.author_sequence FROM y y2
             JOIN openalex.works.work_authors_curated o ON o.work_id = y2.work_id AND o.author_id = y2.to_author_id AND o.author_sequence <> y2.author_sequence) os
    ON os.work_id = y.work_id AND os.author_sequence = y.author_sequence
  -- the move guard's latest answer for exactly this move and printed name: journals print an iD beside the wrong coauthor often enough that a
  -- printed iD alone moves no seat (ACCEPTANCE "ORCID Sync printed buckets", 20 Dec 2026)
  LEFT JOIN (SELECT work_id, author_sequence, orcid, from_author_id, to_author_id, seat_name, whose FROM openalex.authors.orcid_sync_guard
             QUALIFY row_number() OVER (PARTITION BY work_id, author_sequence, orcid, from_author_id, to_author_id, seat_name
                                        ORDER BY read_at DESC, whose) = 1) gd
    ON gd.work_id = y.work_id AND gd.author_sequence = y.author_sequence AND gd.orcid = y.orcid AND gd.to_author_id <=> y.to_author_id
       AND gd.from_author_id <=> y.from_author_id AND gd.seat_name <=> y.seat_name)
-- one row per seat; a seat whose evidence names two different iDs is held
SELECT 'move' AS kind, bucket, ev, work_id, author_sequence, orcid, doi, srcs, record_modified, seat_name, from_author_id, to_author_id,
       pre_updated_at, origin_author_id,
       CASE WHEN size(collect_set(orcid) OVER (PARTITION BY work_id, author_sequence)) > 1 THEN 'conflicting_evidence' ELSE hold_reason END AS hold_reason
FROM held
QUALIFY row_number() OVER (PARTITION BY work_id, author_sequence ORDER BY hold_reason IS NULL, hold_reason) = 1;

-- CELL withdrawals
-- undo candidates: an owned claim seat whose DOI a newer version of that iD's active record no longer lists (a record missing
-- altogether is unknown, not a deletion), seen on an earlier day too, unless the seat prints the iD or tonight's evidence still puts
-- it where it is or elsewhere. The forward guards are re-run on the way back. The seat goes back to where it sat before the sync
-- first moved it (blank if that profile is gone).
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_gone AS
WITH present AS (SELECT orcid, max(record_modified) AS record_modified FROM openalex.authors.orcid_sync_snapshot WHERE doi IS NULL GROUP BY orcid),
listed AS (SELECT DISTINCT orcid, doi FROM openalex.authors.orcid_sync_snapshot WHERE doi IS NOT NULL)
SELECT o.* FROM openalex.authors.orcid_sync_owned o
JOIN present p ON p.orcid = o.orcid AND p.record_modified > o.record_modified
LEFT ANTI JOIN listed l ON l.orcid = o.orcid AND l.doi = o.doi
WHERE o.ev = 'claim' AND sync_withdrawals_ok;

CREATE OR REPLACE TABLE openalex.authors.orcid_sync_undo CLUSTER BY (work_id) AS
WITH z AS (
  SELECT g.*, wa.author_id AS cur_id, trim(wa.raw_author_name) AS cur_name, wa.updated_at AS pre_updated_at,
         wc.author_id AS wc_id, a.id AS back_id, ab.first_seen_at,
         pr.work_id IS NOT NULL AS prints_it, fw.work_id IS NOT NULL AS forward, st.work_id IS NOT NULL AS still_supported,
         ls.work_id IS NOT NULL AS lost_before
  FROM openalex.authors.orcid_sync_gone g
  JOIN openalex.works.work_authors wa ON wa.work_id = g.work_id AND wa.author_sequence = g.author_sequence
  LEFT JOIN openalex.works.work_authors_curated wc ON wc.work_id = g.work_id AND wc.author_sequence = g.author_sequence
  LEFT JOIN (SELECT id FROM openalex.authors.authors LEFT ANTI JOIN (SELECT DISTINCT author_id FROM openalex.authors.deleted_authors) d
             ON d.author_id = id) a ON a.id = g.from_author_id
  LEFT JOIN openalex.authors.orcid_sync_absent ab ON ab.work_id = g.work_id AND ab.author_sequence = g.author_sequence AND ab.orcid = g.orcid
    AND ab.doi <=> g.doi
  LEFT JOIN (SELECT DISTINCT work_id, author_sequence, o FROM openalex.authors.orcid_sync_positions) pr
    ON pr.work_id = g.work_id AND pr.author_sequence = g.author_sequence AND pr.o = g.orcid
  -- forward evidence counts only where it would act (a held move, or one in a bucket that is off, leaves the undo free)
  LEFT JOIN (SELECT p.work_id, p.author_sequence FROM openalex.authors.orcid_sync_plan p
             JOIN openalex.authors.orcid_sync_modes md ON md.bucket = p.bucket WHERE p.hold_reason IS NULL AND md.mode <> 'off') fw
    ON fw.work_id = g.work_id AND fw.author_sequence = g.author_sequence
  LEFT JOIN (SELECT DISTINCT e.work_id, e.author_sequence, h.holder FROM openalex.authors.orcid_sync_evidence e
             JOIN openalex.authors.orcid_sync_holder_now h ON h.orcid = e.orcid AND NOT h.orphan) st
    ON st.work_id = g.work_id AND st.author_sequence = g.author_sequence AND st.holder <=> wa.author_id
  LEFT JOIN openalex.authors.orcid_sync_lost_seats ls ON ls.work_id = g.work_id AND ls.author_sequence = g.author_sequence)
SELECT 'undo' AS kind, 'withdrawn' AS bucket, 'claim' AS ev, z.work_id, z.author_sequence, z.orcid, z.doi, CAST(NULL AS ARRAY<STRING>) AS srcs,
       z.record_modified, z.cur_name AS seat_name, z.cur_id AS from_author_id, z.back_id AS to_author_id, z.pre_updated_at,
       z.back_id AS origin_author_id,
       CASE WHEN z.forward THEN 'forward_evidence'
            WHEN z.still_supported THEN 'still_supported'
            WHEN z.prints_it THEN 'prints_id'
            WHEN z.lost_before OR NOT (z.cur_id <=> z.to_author_id) THEN 'not_ours_now'
            WHEN z.first_seen_at IS NULL OR z.first_seen_at > sync_started - INTERVAL 20 HOURS THEN 'first_absence'
            WHEN NOT (z.cur_name <=> z.seat_name) THEN 'name_drift'
            WHEN NOT (z.cur_id <=> z.wc_id) THEN 'curated'
            WHEN z.back_id IS NOT NULL AND EXISTS (SELECT 1 FROM openalex.works.work_author_remove_curations rc WHERE rc.work_id = z.work_id AND rc.author_id = z.back_id) THEN 'removed_by_person'
            WHEN z.back_id IS NOT NULL AND EXISTS (SELECT 1 FROM openalex.authors.orcid_sync_exclusions ex WHERE ex.work_id = z.work_id AND ex.author_sequence = z.author_sequence AND ex.author_id = z.back_id) THEN 'excluded'
            WHEN EXISTS (SELECT 1 FROM openalex.works.work_author_claim_curations c WHERE c.work_id = z.work_id AND c.author_id IS NOT NULL
                           AND lower(trim(c.raw_author_name)) = lower(z.cur_name) AND NOT (c.author_id <=> z.back_id)) THEN 'claimed_for_another'
            WHEN EXISTS (SELECT 1 FROM openalex.authors.author_rematch_pins pin WHERE pin.work_id = z.work_id AND pin.author_sequence = z.author_sequence
                           AND coalesce(pin.reason, '') <> 'orcid-sync' AND coalesce(pin.reason, '') NOT LIKE 'oxjob3346%' AND pin.author_id <=> z.cur_id) THEN 'pinned'
            WHEN z.back_id IS NOT NULL AND EXISTS (SELECT 1 FROM openalex.works.work_authors_curated x WHERE x.work_id = z.work_id AND x.author_id = z.back_id AND x.author_sequence <> z.author_sequence) THEN 'holder_on_work'
            ELSE NULL END AS hold_reason
FROM z;
-- (no from_claimed_profile hold on the way back: the seat is the sync's own placement, and the claim behind it is gone)

-- absences: first seen now, kept while the DOI stays gone; only on a complete snapshot (else left as they are)
MERGE INTO openalex.authors.orcid_sync_absent t
USING (SELECT work_id, author_sequence, orcid, doi FROM openalex.authors.orcid_sync_gone) s
ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence AND t.orcid = s.orcid AND t.doi <=> s.doi
WHEN NOT MATCHED AND sync_withdrawals_ok THEN INSERT (work_id, author_sequence, orcid, doi, first_seen_at) VALUES (s.work_id, s.author_sequence, s.orcid, s.doi, sync_started)
WHEN NOT MATCHED BY SOURCE AND sync_withdrawals_ok THEN DELETE;
-- a record that lists the DOI again ends the absence on any day, complete snapshot or not (the wait starts over if it goes again)
MERGE INTO openalex.authors.orcid_sync_absent t
USING (SELECT DISTINCT orcid, doi FROM openalex.authors.orcid_sync_snapshot WHERE doi IS NOT NULL) s
ON t.orcid = s.orcid AND t.doi = s.doi
WHEN MATCHED THEN DELETE;

-- CELL ops
-- one operation per seat (moves first: forward evidence beats an undo); then, among those that would act, no two seats of a work to
-- one profile, no profile emptied (unless it is an iD-less splinter of 3 papers or fewer, or every seat it has is one the sync
-- placed; a move to a new profile never empties one: a profile whose every seat is the owner's is the owner's), per-bucket limits,
-- and the anomaly cap. Seats of buckets that are on are checked against each other only; shadow
-- seats are checked against everything not off, as if all were on.
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_candidates CLUSTER BY (work_id) AS
WITH fwd AS (SELECT p.work_id, p.author_sequence FROM openalex.authors.orcid_sync_plan p
             JOIN openalex.authors.orcid_sync_modes md ON md.bucket = p.bucket WHERE p.hold_reason IS NULL AND md.mode <> 'off'),
a AS (
  -- a seat with a move that would act takes the move; otherwise its undo (if any) and its held moves are all listed
  SELECT * FROM openalex.authors.orcid_sync_plan
  UNION ALL
  SELECT u.* FROM openalex.authors.orcid_sync_undo u
  LEFT ANTI JOIN fwd p ON p.work_id = u.work_id AND p.author_sequence = u.author_sequence),
m AS (SELECT a.*, md.mode, md.max_seats, md.anomaly_cap, coalesce(CAST(a.to_author_id AS STRING), concat('mint:', a.orcid)) AS to_key
      FROM a JOIN openalex.authors.orcid_sync_modes md ON md.bucket = a.bucket WHERE md.mode <> 'off'),
two AS (SELECT work_id, to_key, count_if(mode = 'on') AS n_on, count(*) AS n_all FROM m
        WHERE hold_reason IS NULL AND (to_author_id IS NOT NULL OR bucket LIKE 'mint%') GROUP BY 1, 2),
leaving AS (SELECT from_author_id, count_if(mode = 'on') AS n_on, count(*) AS n_all, bool_and(kind = 'undo') AS all_undo,
                   bool_or(bucket = 'mint_printed' AND mode = 'on') AS any_mint FROM m
            WHERE hold_reason IS NULL AND from_author_id IS NOT NULL GROUP BY 1),
seats AS (SELECT author_id, count(*) AS n FROM openalex.works.work_authors WHERE author_id IN (SELECT from_author_id FROM leaving) GROUP BY 1),
owned_n AS (SELECT to_author_id AS author_id, count(*) AS n FROM openalex.authors.orcid_sync_owned
            WHERE to_author_id IN (SELECT from_author_id FROM leaving) GROUP BY 1),
emptied AS (
  SELECT l.from_author_id, w.n <= l.n_on AS on_empties, w.n <= l.n_all AS all_empties
  FROM leaving l
  JOIN seats w ON w.author_id = l.from_author_id
  LEFT JOIN openalex.authors.openalex_authors fa ON fa.id = l.from_author_id
  LEFT JOIN owned_n ow ON ow.author_id = l.from_author_id
  WHERE NOT (NOT l.any_mint AND fa.id IS NOT NULL AND fa.orcid IS NULL AND size(coalesce(fa.observed_orcids, array())) = 0 AND w.n <= 3)
    AND NOT (l.all_undo AND coalesce(ow.n, 0) >= w.n))
SELECT m.*, CASE WHEN m.hold_reason IS NOT NULL THEN m.hold_reason
                 WHEN (m.mode = 'on' AND t.n_on > 1) OR (m.mode = 'shadow' AND t.n_all > 1) THEN 'two_seats_one_profile'
                 WHEN (m.mode = 'on' AND e.on_empties) OR (m.mode = 'shadow' AND e.all_empties) THEN 'never_empty'
                 ELSE NULL END AS hold
FROM m LEFT JOIN two t ON t.work_id = m.work_id AND t.to_key = m.to_key
LEFT JOIN emptied e ON e.from_author_id = m.from_author_id;

DECLARE OR REPLACE VARIABLE sync_n_act BIGINT DEFAULT 0;
DECLARE OR REPLACE VARIABLE sync_cap BIGINT DEFAULT 300000;
SET VAR sync_cap = (SELECT max(anomaly_cap) FROM openalex.authors.orcid_sync_modes);
-- each bucket's seats in a fixed random order, k = the seat's place in it; for mints, the place of its iD's first seat, so the cap
-- never splits an iD (the last one may run past it) and a big iD never blocks the ones behind it
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_ranked AS
SELECT c.*, CASE WHEN bucket = 'mint_printed' THEN count(*) OVER (PARTITION BY bucket ORDER BY xxhash64(orcid), orcid)
                                                   - count(*) OVER (PARTITION BY bucket, orcid) + 1
                 ELSE row_number() OVER (PARTITION BY bucket ORDER BY xxhash64(work_id, author_sequence)) END AS k
FROM openalex.authors.orcid_sync_candidates c
WHERE hold IS NULL AND mode = 'on' AND (kind = 'undo' OR to_author_id IS NOT NULL OR bucket = 'mint_printed');
SET VAR sync_n_act = (SELECT count(*) FROM openalex.authors.orcid_sync_ranked WHERE max_seats IS NULL OR k <= max_seats);

-- the operations of buckets that are on (a mint's to_author_id is filled in by write.sql)
INSERT INTO openalex.authors.orcid_sync_ops
SELECT sync_run_id, kind, bucket, ev, work_id, author_sequence, orcid, doi, record_modified, seat_name, from_author_id, to_author_id,
       pre_updated_at, origin_author_id,
       CASE WHEN max_seats IS NOT NULL AND k > max_seats THEN 'held_batch'
            WHEN sync_n_act > sync_cap THEN 'held_cap'
            ELSE 'act' END, current_timestamp()
FROM openalex.authors.orcid_sync_ranked;

-- CELL finish
DELETE FROM openalex.monitoring.metrics WHERE snapshot_date = current_date() AND component = 'orcid_sync' AND source = 'OrcidSync';
INSERT INTO openalex.monitoring.metrics (snapshot_date, component, metric, dimension, value, source, computed_at)
SELECT current_date(), 'orcid_sync', metric, dimension, CAST(value AS DOUBLE), 'OrcidSync', current_timestamp()
FROM (
  SELECT 'candidates' AS metric, concat(bucket, '|', coalesce(hold, 'act'), '|', mode) AS dimension, count(*) AS value
  FROM openalex.authors.orcid_sync_candidates GROUP BY 2
  UNION ALL
  SELECT 'ops', concat(bucket, '|', status), count(*) FROM openalex.authors.orcid_sync_ops WHERE run_id = sync_run_id GROUP BY 2
  UNION ALL
  SELECT 'records_active', CAST(sync_withdrawals_ok AS STRING), sync_active)
WHERE value IS NOT NULL;

UPDATE openalex.authors.orcid_sync_runs
SET records_fetched_recent = sync_recent, active_records = sync_active, record_dois = sync_dois,
    claims = (SELECT count(*) FROM openalex.authors.orcid_sync_claims), claims_ok = sync_claims_ok, withdrawals_ok = sync_withdrawals_ok,
    ops_act = (SELECT count(*) FROM openalex.authors.orcid_sync_ops WHERE run_id = sync_run_id AND status = 'act'),
    note = CASE WHEN sync_n_act > sync_cap THEN concat('held: ', sync_n_act, ' operations over the cap ', sync_cap) END,
    status = 'planned'
WHERE run_id = sync_run_id;
