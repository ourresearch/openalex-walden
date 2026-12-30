-- AEI (Agencia Estatal de Investigación, Spain) grants from AEI's own awarded-grants finder (aei_finder, p99, oxjob #3301;
-- IAMHRF item 3). One row per AEI reference (PID2021-124572OB-C31, DER2014-53816-P, RYC-2014-14956), written monthly by
-- openalex-ingest aei_awards.py from the finder's per-call-year CSV exports
-- (https://www.aei.gob.es/ayudas-concedidas/buscador-ayudas-concedidas): AEI's title and summary (Resumen) as published,
-- the beneficiary entity, the granted amount (EUR; a collaborative project's partners summed, one listed twice counted
-- once), the call (funder_scheme) and the call year. The finder publishes no PI name, ORCID or dates. start_date is the one
-- AEI's signed award resolution prints for the project, or for every project of the call (openalex.awards.award_official_dates,
-- each with its document and page); without one it stays null and start_year is the call year (the year the reference itself
-- carries). AEI's legal notice allows reuse that cites the origin: the landing page is the finder's own link for the reference.
-- The id is the one a paper-side AEI grant with the same number already has (funder id and lower-case number), so such a
-- grant keeps its id and shows AEI's record; spellings that differ only in case, dashes or spaces retire into it by
-- Nightly's generic rule. It ranks as AEI's own data (rank 1).
-- Three holds. The second and third let a reference through only when Nightly Grants folds its copies into it the same night
-- (12 Dec 2026, oxjob #3301), so no grant is served twice; what is left waits for January:
--   - call years before 2014 are not served yet (the brief's scope; those calls were MICINN's and MINECO's, so the funder
--     to credit is Rohan's decision);
--   - a reference a BDNS grant may already serve (bdns_aei, the frozen object below; its concession numbers are SB/PR
--     codes, not AEI references) waits for the BDNS merge, so no grant is served twice under AEI: one whose entity tax id
--     (CIF) and amount match a BDNS row (on the BDNS call year where its title names one; a collaborative reference by its
--     total or any partner's), or match two BDNS rows that add up to it (BDNS splits some 2023 grants in two); and, for a
--     BDNS row still unmatched, the entity's references of that call year in the programmes its call's matched rows carry
--     (CPP for the 2021 public-private call), since which one it duplicates can't be told. Let through: the references listed
--     in openalex.awards.award_feed_twins (rule aei_bdns), each paired with its one BDNS row, which redirects to it
--     (lib/feed_twin.py);
--   - a reference AEI does not yet serve under its own number (no AEI award with the same generic key) waits for the same
--     merge when OpenAlex already serves it another way: under another funder with the same generic key (the ministries
--     that ran AEI's calls, MINECO, MICINN, MCIU, credited by papers), or under any funder with the number truncated or
--     prefixed (CPP2021-009045, CPP2021-9045 or "MINECO AGL2014-52396-P" for CPP2021-009045-P01 or AGL2014-52396-P: the same
--     prefix, year and number, and one tail starting the other; a sibling sub-project, -C3-1 beside -C3-2, holds
--     nothing). Let through: a reference from a call of 2016 or later whose every copy has its own number and sits under one
--     of the ministries of aei_finder_ministries, which redirect to it (lib/cross_funder_shell.py; config.prod.json lists the
--     same funders and year, and a test compares them). Read from yesterday's served awards; this source's own records never
--     hold a reference, so a sub-project served last month never holds its sibling.
-- The generic key is Nightly's (lower case, a-z and 0-9 only; lib/stable_award_ids.py generic_sql).
WITH
aei_finder_scope AS (
    SELECT 2014 AS first_call_year
),

aei_finder_ministries AS (
    -- The ministries and state offices that ran AEI's calls: their paper-side copies fold into AEI's record.
    SELECT funder_id, 2016 AS first_call_year
    FROM VALUES (4320322930), (4320315062), (4320321837), (4320326262), (4320335204), (4320321838), (4320323737),
        (4320324278), (4320335160), (4320336576) AS m(funder_id)
),

aei_finder_listed AS (
    SELECT DISTINCT lower(trim(target_number)) AS reference_lower
    FROM openalex.awards.award_feed_twins
    WHERE rule = 'aei_bdns'
),

aei_finder_dates AS (
    -- One date per reference; two would double the grant, which Nightly's unique-id gate stops.
    SELECT DISTINCT lower(trim(award_number)) AS reference_lower, start_date
    FROM openalex.awards.award_official_dates
    WHERE funder_id = 4320335598 AND start_date IS NOT NULL
),

aei_finder_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320335598  -- Agencia Estatal de Investigación
),

aei_finder_bdns_keys AS (
    SELECT
        bdns_id,
        call_title,
        regexp_extract(upper(trim(beneficiary)), '^([A-Z0-9]{8,9})[\\s\\u00a0]', 1) AS cif,
        round(CAST(amount AS DOUBLE), 2) AS amount,
        CAST(nullif(regexp_extract(call_title, '(?i)convocatoria (?:del año )?([0-9]{4})', 1), '') AS INT) AS call_year
    FROM read_files('s3://openalex-ingest/awards/aei/aei_grants.parquet', format => 'parquet')
    WHERE regexp_extract(upper(trim(beneficiary)), '^([A-Z0-9]{8,9})[\\s\\u00a0]', 1) != ''
),

aei_finder_rows AS (
    SELECT
        trim(g.reference) AS reference,
        CAST(g.call_year AS INT) AS call_year,
        nullif(trim(g.call), '') AS call,
        nullif(trim(g.title), '') AS title,
        nullif(trim(g.summary), '') AS summary,
        upper(trim(g.entity_cif)) AS entity_cif,
        nullif(trim(g.entity_name), '') AS entity_name,
        nullif(upper(trim(g.region)), '') AS region,
        -- AEI lists a few partners twice at the same amount (7 references of the 2014 call): counted once.
        CASE WHEN g.amount > 0 THEN round(aggregate(
            array_distinct(transform(g.entities, e -> struct(e.cif AS cif, e.name AS name, CAST(e.amount AS DOUBLE) AS amount))),
            CAST(0 AS DOUBLE), (total, e) -> total + e.amount), 2) END AS amount,
        g.entities,
        g.landing_page_url
    FROM aei_finder_input g
    CROSS JOIN aei_finder_scope sc
    WHERE g.reference IS NOT NULL AND trim(g.reference) != ''
      AND CAST(g.call_year AS INT) >= sc.first_call_year
),

aei_finder_ent AS (
    -- Each reference's tax id and amount: its own (a collaborative reference's total) and each partner's.
    SELECT reference, call_year, entity_cif AS cif, amount FROM aei_finder_rows
    UNION ALL
    SELECT r.reference, r.call_year, upper(trim(ent.cif)), round(ent.amount, 2)
    FROM aei_finder_rows r LATERAL VIEW explode(r.entities) e AS ent
),

aei_finder_bdns_matched AS (
    SELECT b.bdns_id, b.call_title, k.reference
    FROM aei_finder_ent k
    JOIN aei_finder_bdns_keys b
      ON b.cif = k.cif AND b.amount = k.amount
     AND (b.call_year IS NULL OR b.call_year = k.call_year)
),

aei_finder_bdns_rest AS (
    SELECT b.* FROM aei_finder_bdns_keys b LEFT ANTI JOIN aei_finder_bdns_matched m ON m.bdns_id = b.bdns_id
),

aei_finder_bdns_pairs AS (
    -- BDNS splits some grants into two concessions (2023 calls: 15/85 and 40/60): two rows of one entity and call year
    -- that add up to the reference's amount.
    SELECT k.reference, a.bdns_id AS id_a, b.bdns_id AS id_b
    FROM aei_finder_bdns_rest a
    JOIN aei_finder_bdns_rest b ON b.cif = a.cif AND b.call_year = a.call_year AND a.bdns_id < b.bdns_id
    JOIN aei_finder_ent k ON k.cif = a.cif AND k.call_year = a.call_year AND k.amount = round(a.amount + b.amount, 2)
),

aei_finder_bdns_left AS (
    SELECT r.* FROM aei_finder_bdns_rest r
    LEFT ANTI JOIN (SELECT id_a AS bdns_id FROM aei_finder_bdns_pairs UNION SELECT id_b FROM aei_finder_bdns_pairs) p
      ON p.bdns_id = r.bdns_id
),

aei_finder_bdns_programmes AS (
    -- The reference prefixes (CPP, PLEC, PID) that each BDNS call's matched rows carry.
    SELECT DISTINCT m.call_title, regexp_extract(m.reference, '^([A-Z]+)', 1) AS prefix FROM aei_finder_bdns_matched m
),

aei_finder_held AS (
    -- References a BDNS grant may already serve (see the header).
    SELECT reference FROM aei_finder_bdns_matched
    UNION
    SELECT reference FROM aei_finder_bdns_pairs
    UNION
    SELECT k.reference
    FROM aei_finder_bdns_left l
    JOIN aei_finder_bdns_programmes p ON p.call_title = l.call_title
    JOIN aei_finder_ent k
      ON k.cif = l.cif AND k.call_year = l.call_year AND regexp_extract(k.reference, '^([A-Z]+)', 1) = p.prefix
),

aei_finder_rows_keyed AS (
    -- (prefix, year, number without leading zeros) blocks the copy comparison; the tail is what follows the number
    -- (GB-C31, -P01). References without a 4-digit year have none.
    SELECT reference, call_year, gkey,
        CASE WHEN n != '' THEN concat(p, y, '-', CAST(CAST(n AS INT) AS STRING)) ELSE '' END AS triple,
        regexp_replace(lower(t), '[^a-z0-9]', '') AS tail
    FROM (
        SELECT r.reference, r.call_year,
            CASE WHEN length(regexp_replace(lower(r.reference), '[^a-z0-9]', '')) >= 4
                 THEN regexp_replace(lower(r.reference), '[^a-z0-9]', '') ELSE lower(trim(r.reference)) END AS gkey,
            regexp_extract(upper(r.reference), '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 1) AS p,
            regexp_extract(upper(r.reference), '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 2) AS y,
            regexp_extract(upper(r.reference), '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 3) AS n,
            regexp_extract(upper(r.reference), '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 4) AS t
        FROM aei_finder_rows r
    ) x
),

aei_finder_served AS (
    SELECT a.funder_id, a.provenance,
        CASE WHEN length(regexp_replace(lower(a.funder_award_id), '[^a-z0-9]', '')) >= 4
             THEN regexp_replace(lower(a.funder_award_id), '[^a-z0-9]', '') ELSE lower(trim(a.funder_award_id)) END AS gkey,
        translate(upper(a.funder_award_id), '\u2010\u2011\u2012\u2013\u2014\u2015', '------') AS id_upper
    FROM openalex.awards.awards_api a
    WHERE a.funder_award_id IS NOT NULL AND NOT (a.provenance <=> 'aei_finder')
),

aei_finder_served_triples AS (
    SELECT s.funder_id, s.gkey,
        concat(s.ps[x.i], s.ys[x.i], '-', CAST(CAST(s.ns[x.i] AS INT) AS STRING)) AS triple,
        regexp_replace(lower(s.ts[x.i]), '[^a-z0-9]', '') AS tail
    FROM (
        SELECT funder_id, gkey,
            regexp_extract_all(id_upper, '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 1) AS ps,
            regexp_extract_all(id_upper, '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 2) AS ys,
            regexp_extract_all(id_upper, '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 3) AS ns,
            regexp_extract_all(id_upper, '([A-Z]{2,5})[- ]?((?:19|20)[0-9]{2})[- ]?([0-9]{4,6})([A-Z0-9-]*)', 4) AS ts
        FROM aei_finder_served
        WHERE id_upper RLIKE '[A-Z]{2,5}[- ]?(19|20)[0-9]{2}[- ]?[0-9]{4,6}'
    ) s
    LATERAL VIEW posexplode(s.ps) x AS i, p
),

aei_finder_unserved AS (
    -- References AEI does not serve under their own number today (any provenance, this source's included).
    SELECT k.* FROM aei_finder_rows_keyed k
    LEFT ANTI JOIN (SELECT DISTINCT
                        CASE WHEN length(regexp_replace(lower(a.funder_award_id), '[^a-z0-9]', '')) >= 4
                             THEN regexp_replace(lower(a.funder_award_id), '[^a-z0-9]', '')
                             ELSE lower(trim(a.funder_award_id)) END AS gkey
                    FROM openalex.awards.awards_api a
                    CROSS JOIN aei_finder_funder f
                    WHERE a.funder_id = f.funder_id AND a.funder_award_id IS NOT NULL) own
      ON own.gkey = k.gkey
),

aei_finder_held_elsewhere AS (
    SELECT DISTINCT u.reference
    FROM aei_finder_unserved u
    JOIN aei_finder_served s ON s.gkey = u.gkey
    CROSS JOIN aei_finder_funder f
    LEFT JOIN aei_finder_ministries m ON m.funder_id = s.funder_id AND u.call_year >= m.first_call_year
    WHERE s.funder_id != f.funder_id AND m.funder_id IS NULL
    UNION
    SELECT DISTINCT u.reference
    FROM aei_finder_unserved u
    JOIN aei_finder_served_triples t ON t.triple = u.triple
    WHERE u.triple != '' AND t.gkey != u.gkey
      AND (instr(t.gkey, u.gkey) > 0 OR startswith(u.gkey, t.gkey)
           OR startswith(t.tail, u.tail) OR startswith(u.tail, t.tail))
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.reference)))) % 9000000000 AS id,

        -- Personnel calls publish "-" as the title: the call's name and year stand in.
        COALESCE(r.title, concat(r.call, ' ', CAST(r.call_year AS STRING))) AS display_name,

        r.summary AS description,

        f.funder_id,
        r.reference AS funder_award_id,

        r.amount,
        CASE WHEN r.amount IS NOT NULL THEN 'EUR' END AS currency,

        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,

        -- By AEI's call (the finder's Convocatoria), as fwf_open_api does by programme.
        CASE
            WHEN lower(r.call) LIKE 'contratos predoctorales%' THEN 'training'
            WHEN lower(r.call) LIKE 'doctorados industriales%' THEN 'training'
            WHEN lower(r.call) LIKE 'estancias breves%' THEN 'training'
            WHEN lower(r.call) LIKE 'ramón y cajal%' THEN 'fellowship'
            WHEN lower(r.call) LIKE 'juan de la cierva%' THEN 'fellowship'
            WHEN lower(r.call) LIKE 'torres quevedo%' THEN 'fellowship'
            WHEN lower(r.call) LIKE 'ayudas atrae%' THEN 'fellowship'
            WHEN lower(r.call) LIKE 'incorporación estable de doctores%' THEN 'fellowship'
            WHEN lower(r.call) LIKE 'centros de excelencia%' THEN 'center'
            WHEN lower(r.call) LIKE 'equipamiento%' OR lower(r.call) = 'equipa' THEN 'infrastructure'
            ELSE 'grant'
        END AS funding_type,

        r.call AS funder_scheme,

        'aei_finder' AS provenance,

        d.start_date,
        CAST(NULL AS DATE) AS end_date,
        COALESCE(year(d.start_date), r.call_year) AS start_year,
        CAST(NULL AS INT) AS end_year,

        CASE WHEN r.entity_name IS NOT NULL THEN
            struct(
                CAST(NULL AS STRING) AS given_name,
                CAST(NULL AS STRING) AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    r.entity_name AS name,
                    -- AEI's region of the entity: a Spanish region gives ES; EXTRANJERO (abroad) gives none.
                    CASE WHEN r.region IS NOT NULL AND r.region != 'EXTRANJERO' THEN 'ES' END AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,

        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,

        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,

        r.landing_page_url,

        CAST(NULL AS STRING) AS doi,

        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.reference)))) % 9000000000) AS works_api_url,

        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date

    FROM aei_finder_rows r
    CROSS JOIN aei_finder_funder f
    LEFT JOIN aei_finder_listed l ON l.reference_lower = lower(r.reference)
    LEFT JOIN aei_finder_dates d ON d.reference_lower = lower(r.reference)
    LEFT ANTI JOIN aei_finder_held h ON h.reference = r.reference AND l.reference_lower IS NULL
    LEFT ANTI JOIN aei_finder_held_elsewhere e ON e.reference = r.reference
)
