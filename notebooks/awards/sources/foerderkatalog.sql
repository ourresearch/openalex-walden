-- Foerderkatalog BMBF/BMFTR (foerderkatalog, p36): moved from the hand-run CreateBMBFAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (foekat/bmftr_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
src_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321114  -- Bundesministerium für Bildung und Forschung
),
legacy AS (
    SELECT l.*, LOWER(l.fkz) AS legacy_key
    FROM read_files('s3://openalex-ingest/awards/foekat/bmbf_legacy_published_20260127.parquet', format => 'parquet') l
    WHERE l.fkz IS NOT NULL AND TRIM(CAST(l.fkz AS STRING)) != ''
),
cur AS (
    SELECT c.*, LOWER(REPLACE(TRIM(c.fkz), ' ', '+')) AS legacy_form_key
    FROM foerderkatalog_input c
    WHERE c.fkz IS NOT NULL AND TRIM(c.fkz) != '' AND c.ressort = 'BMFTR'
),
-- (a) today's BMFTR export; published FKZ string kept where one exists
g_cur AS (
    SELECT
        COALESCE(l.fkz, TRIM(c.fkz)) AS funder_award_id,
        NULLIF(TRIM(c.title), '') AS title,
        TRY_CAST(c.amount_eur AS DOUBLE) AS amount,
        NULLIF(TRIM(c.lps_text), '') AS scheme,
        CASE WHEN c.title LIKE 'EXIST-Gründerstipendium%' THEN 'fellowship' ELSE 'grant' END AS funding_type,
        TRY_TO_DATE(c.start_date, 'yyyy-MM-dd') AS start_d,
        TRY_TO_DATE(c.end_date, 'yyyy-MM-dd') AS end_d,
        CASE WHEN NULLIF(TRIM(c.recipient), '') IS NOT NULL AND c.recipient NOT LIKE 'Keine Anzeige%' THEN TRIM(c.recipient) END AS inst,
        NULLIF(TRIM(c.recipient_country_iso), '') AS inst_country,
        c.landing_page_url
    FROM cur c
    LEFT JOIN legacy l ON l.legacy_key = c.legacy_form_key
    WHERE l.legacy_key IS NOT NULL
       OR COALESCE(TRIM(c.lps_text), '') NOT IN (
            'Übrige, nicht FuE-relevante Ausgaben der beruflichen Bildung',
            'Förderung hochschulbezogener zentraler Maßnahmen studentischer Verbände und anderer Organisationen')
),
-- (b) published legacy rows not in today's BMFTR export: original (pre-#1491) transformation, verbatim keys
g_legacy AS (
    SELECT
        l.fkz AS funder_award_id,
        l.title AS title,
        TRY_CAST(l.amount AS DOUBLE) AS amount,
        l.foerderprofil AS scheme,
        CASE
            WHEN LOWER(l.foerderart) LIKE '%stipend%' THEN 'fellowship'
            WHEN LOWER(l.foerderart) LIKE '%ausbildung%' THEN 'training'
            WHEN LOWER(l.foerderart) LIKE '%infrastruktur%' THEN 'infrastructure'
            ELSE 'grant'
        END AS funding_type,
        TRY_TO_DATE(l.start_date, 'yyyy-MM-dd') AS start_d,
        TRY_TO_DATE(l.end_date, 'yyyy-MM-dd') AS end_d,
        CASE WHEN l.zuwendungsempfaenger IS NOT NULL AND TRIM(l.zuwendungsempfaenger) != '' THEN l.zuwendungsempfaenger END AS inst,
        COALESCE(l.staat, 'Germany') AS inst_country,
        l.landing_page_url
    FROM legacy l
    LEFT ANTI JOIN cur c ON c.legacy_form_key = l.legacy_key
),
g AS (
    SELECT * FROM g_cur
    UNION ALL
    SELECT * FROM g_legacy
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.funder_award_id)))) % 9000000000 as id,
        g.title as display_name,
        CAST(NULL AS STRING) as description,
        f.funder_id,
        g.funder_award_id,
        g.amount,
        'EUR' as currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,
        g.funding_type,
        g.scheme as funder_scheme,
        'foerderkatalog' as provenance,
        g.start_d as start_date,
        g.end_d as end_date,
        -- Future-dated placeholders (start more than a year ahead) get no years; see the
        -- how-to-add-a-funder "Future-dated start/end years" note.
        CASE WHEN YEAR(g.start_d) > YEAR(current_date()) + 1 THEN NULL ELSE YEAR(g.start_d) END as start_year,
        CASE WHEN YEAR(g.start_d) > YEAR(current_date()) + 1 THEN NULL ELSE YEAR(g.end_d) END as end_year,
        -- No PI names in the Förderkatalog: institution-only lead (BMEL precedent);
        -- struct field order MUST match openalex_awards_raw.
        CASE WHEN g.inst IS NOT NULL THEN named_struct(
            'given_name', CAST(NULL AS STRING),
            'family_name', CAST(NULL AS STRING),
            'orcid', CAST(NULL AS STRING),
            'role_start', CAST(NULL AS DATE),
            'affiliation', named_struct(
                'name', g.inst,
                'country', g.inst_country,
                'ids', CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>)
            )
        ) END as lead_investigator,
        CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) as co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>>) as investigators,
        g.landing_page_url,
        CAST(NULL AS STRING) as doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.funder_award_id)))) % 9000000000) as works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM g
    CROSS JOIN src_funder f
)
