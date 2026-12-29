-- Mapping from CreateANIDAwards.ipynb (origin 6d9f375f): its awards-table SELECT over anid_github_input (was the staging table
-- read from s3://openalex-ingest/awards/anid/anid_projects.parquet); created_date and updated_date are the run timestamp.
-- Amount: ANID states each row's unit in MONEDA (the loader's currency_note). 'Miles de pesos (M$)', in any case, and 'M$' are
-- thousands of CLP; 'EUROS' is EUR. A row with no unit has no amount. The old notebook labelled every raw number CLP, so
-- 44,605 amounts were served 1,000 times too small and 38 euro grants as pesos (oxjob #2485, 16 Dec 2026).
-- One row per code: ANID lists some codes once per stage or year (118 FONDEF projects, 136 codes, 307 extra rows), and 173
-- 2005 journal grants share the placeholder SININFORMACION. The row kept is the one served before this mapping: Nightly
-- Grants' tie-break inside one source sorts rows by their JSON, where the title is the first field that differs, so the
-- alphabetically first title wins (no title last); with one title, ANID's first listing (its row number N).
WITH
anid_funder AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320331146  -- ANID
),

anid_prepared AS (
    SELECT
        *,
        CASE
            WHEN upper(trim(currency_note)) IN ('MILES DE PESOS (M$)', 'M$') THEN 'CLP'
            WHEN upper(trim(currency_note)) = 'EUROS' THEN 'EUR'
        END AS unit_currency,
        CASE
            WHEN upper(trim(currency_note)) IN ('MILES DE PESOS (M$)', 'M$') THEN amount * 1000
            WHEN upper(trim(currency_note)) = 'EUROS' THEN amount
        END AS unit_amount
    FROM anid_github_input
    WHERE project_code IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY lower(project_code) ORDER BY NULLIF(TRIM(title), '') NULLS LAST, row_number) = 1
),

awards_transformed AS (
    SELECT
        -- Generate unique ID using xxhash64 of funder_id:project_code
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(a.project_code)))) % 9000000000 as id,

        -- Display name = project title
        NULLIF(TRIM(a.title), '') as display_name,

        -- No description/abstract available in this dataset
        CAST(NULL AS STRING) as description,

        -- A unit this mapping doesn't know, on a row with an amount, leaves the row without a funder: the guard counts it
        -- invalid and holds ANID, rather than serving a number in a guessed unit
        CASE WHEN a.amount IS NULL OR a.unit_currency IS NOT NULL THEN f.funder_id END as funder_id,
        a.project_code as funder_award_id,

        a.unit_amount as amount,
        CASE WHEN a.unit_amount IS NOT NULL THEN a.unit_currency END as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type - map based on program
        CASE
            WHEN UPPER(a.program) LIKE '%POSTDOC%' THEN 'fellowship'
            WHEN UPPER(a.program) LIKE '%DOCTORADO%' THEN 'fellowship'
            WHEN UPPER(a.program) LIKE '%BECAS%' THEN 'fellowship'
            WHEN UPPER(a.program) LIKE '%EQUIPAMIENTO%' THEN 'equipment'
            WHEN UPPER(a.program) LIKE '%INFRAESTRUCTURA%' THEN 'infrastructure'
            ELSE 'research'
        END as funding_type,

        -- Funder scheme = program + instrument
        CASE
            WHEN a.instrument IS NOT NULL THEN CONCAT(COALESCE(a.program, ''), ' - ', a.instrument)
            ELSE a.program
        END as funder_scheme,

        -- Provenance
        'anid_github' as provenance,

        -- Dates - construct from year
        CASE
            WHEN TRY_CAST(a.start_year AS INT) IS NOT NULL THEN TRY_TO_DATE(CONCAT(a.start_year, '-01-01'), 'yyyy-MM-dd')
            ELSE NULL
        END as start_date,
        CASE
            WHEN TRY_CAST(a.end_year AS INT) IS NOT NULL THEN TRY_TO_DATE(CONCAT(a.end_year, '-12-31'), 'yyyy-MM-dd')
            ELSE NULL
        END as end_date,
        TRY_CAST(a.start_year AS INT) as start_year,
        TRY_CAST(a.end_year AS INT) as end_year,

        -- Lead investigator from PI name and institution
        CASE
            WHEN a.pi_name IS NOT NULL THEN
                struct(
                    a.pi_given_name as given_name,
                    a.pi_family_name as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    CASE
                        WHEN a.institution IS NOT NULL THEN
                            struct(
                                a.institution as name,
                                'Chile' as country,
                                CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                            )
                        ELSE CAST(NULL AS STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>)
                    END as affiliation
                )
            WHEN a.institution IS NOT NULL THEN
                struct(
                    CAST(NULL AS STRING) as given_name,
                    CAST(NULL AS STRING) as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        a.institution as name,
                        'Chile' as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- Co-lead and other investigators (not available)
        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,

        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) as investigators,

        -- Landing page URL (source repository)
        a.source_url as landing_page_url,

        -- No DOI for ANID grants
        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(a.project_code)))) % 9000000000) as works_api_url,

        -- Timestamps
        current_timestamp() as created_date,
        current_timestamp() as updated_date

    FROM anid_prepared a
    CROSS JOIN anid_funder f
)
