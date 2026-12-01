-- NHMRC (nhmrc, p12): moved from the hand-run CreateNHMRCAwards.ipynb (oxjob #2014, stage 1). Its two transforms, unchanged:
-- the main file (nhmrc/nhmrc_projects.parquet) and the 1993-2016 historical file, read in place as a side object; a historical
-- award is kept only when the main file lacks its number, as the notebook appended it. The run timestamp for created and
-- updated dates. Same objects, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
-- Get NHMRC funder from OpenAlex by explicit funder_id
nhmrc_funder AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320334705  -- National Health and Medical Research Council
),

-- Parse CIA name into given/family names
-- NHMRC format is typically "Family, Given" or "Dr Given Family"
cia_parsed AS (
    SELECT
        *,
        CASE
            WHEN cia_name LIKE '%,%' THEN TRIM(SUBSTRING_INDEX(cia_name, ',', -1))
            WHEN cia_name LIKE '% %' THEN TRIM(SUBSTRING_INDEX(TRIM(REGEXP_REPLACE(cia_name, '^((Dr|Prof|Professor|Associate Professor|A/Prof|A/Pr|Assoc Prof|Mr|Ms|Mrs|Miss|E/Pr)\\.?\\s+)+', '')), ' ', 1))
            ELSE NULL
        END as cia_given_name,
        CASE
            WHEN cia_name LIKE '%,%' THEN TRIM(SUBSTRING_INDEX(cia_name, ',', 1))
            WHEN cia_name LIKE '% %' THEN TRIM(SUBSTRING_INDEX(TRIM(REGEXP_REPLACE(cia_name, '^((Dr|Prof|Professor|Associate Professor|A/Prof|A/Pr|Assoc Prof|Mr|Ms|Mrs|Miss|E/Pr)\\.?\\s+)+', '')), ' ', -1))
            ELSE cia_name
        END as cia_family_name
    FROM nhmrc_input
),

nhmrc_primary AS (
    SELECT
        -- Generate unique ID using xxhash64 of funder_id:grant_id or app_id
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(COALESCE(g.grant_id, g.app_id))))) % 9000000000 as id,

        -- Display name = grant title
        COALESCE(g.grant_title, g.simplified_title) as display_name,

        -- Description from plain_description field
        g.plain_description as description,

        -- Funder info
        f.funder_id,
        COALESCE(g.grant_id, g.app_id) as funder_award_id,

        -- Amount in AUD - use TRY_CAST for safety
        TRY_CAST(g.total AS DOUBLE) as amount,
        'AUD' as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type - map NHMRC grant types
        CASE
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%investigator%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%ideas%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%synergy%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%fellowship%' THEN 'fellowship'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%scholarship%' THEN 'fellowship'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%postgraduate%' THEN 'fellowship'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%clinical trial%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%cohort%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%project%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%program%' THEN 'research'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%centre%' THEN 'infrastructure'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%equipment%' THEN 'infrastructure'
            WHEN LOWER(COALESCE(g.grant_type, g.grant_sub_type)) LIKE '%development%' THEN 'research'
            ELSE 'grant'
        END as funding_type,

        -- Funder scheme = grant type + sub type
        CONCAT_WS(' - ', g.grant_type, g.grant_sub_type) as funder_scheme,

        -- Provenance
        'nhmrc' as provenance,

        -- Dates - use start_date/end_date if available, else derive from start_year/end_year
        COALESCE(
            TRY_TO_DATE(g.start_date, 'yyyy-MM-dd HH:mm:ss'),
            TRY_TO_DATE(g.start_date, 'yyyy-MM-dd'),
            CASE WHEN TRY_CAST(g.start_year AS INT) IS NOT NULL 
                 THEN TO_DATE(CONCAT(g.start_year, '-01-01')) 
                 ELSE NULL END
        ) as start_date,
        COALESCE(
            TRY_TO_DATE(g.end_date, 'yyyy-MM-dd HH:mm:ss'),
            TRY_TO_DATE(g.end_date, 'yyyy-MM-dd'),
            CASE WHEN TRY_CAST(g.end_year AS INT) IS NOT NULL 
                 THEN TO_DATE(CONCAT(g.end_year, '-12-31')) 
                 ELSE NULL END
        ) as end_date,
        COALESCE(
            TRY_CAST(g.start_year AS INT),
            YEAR(TRY_TO_DATE(g.start_date, 'yyyy-MM-dd HH:mm:ss')),
            YEAR(TRY_TO_DATE(g.start_date, 'yyyy-MM-dd'))
        ) as start_year,
        COALESCE(
            TRY_CAST(g.end_year AS INT),
            YEAR(TRY_TO_DATE(g.end_date, 'yyyy-MM-dd HH:mm:ss')),
            YEAR(TRY_TO_DATE(g.end_date, 'yyyy-MM-dd'))
        ) as end_year,

        -- Lead investigator (CIA) - now includes ORCID from 2025 data
        CASE
            WHEN g.cia_name IS NOT NULL AND TRIM(g.cia_name) != '' THEN
                struct(
                    g.cia_given_name as given_name,
                    g.cia_family_name as family_name,
                    g.cia_orcid as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.administering_institution as name,
                        'Australia' as country,
                        -- Include ROR ID if available (from 2025 data)
                        CASE 
                            WHEN g.administering_institution_ror_id IS NOT NULL 
                            THEN ARRAY(
                                struct(
                                    g.administering_institution_ror_id as id, 
                                    'ror' as type, 
                                    'nhmrc' as asserted_by
                                )
                            )
                            ELSE CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>)
                        END as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- Co-lead and other investigators (not available in public data)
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

        -- Landing page URL
        CAST(NULL AS STRING) as landing_page_url,

        -- No DOI for NHMRC grants
        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(COALESCE(g.grant_id, g.app_id))))) % 9000000000) as works_api_url,

        -- Timestamps
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date

    FROM cia_parsed g
    CROSS JOIN nhmrc_funder f
    WHERE COALESCE(g.grant_id, g.app_id) IS NOT NULL
      AND TRIM(COALESCE(g.grant_id, g.app_id)) != ''
),

-- historical file (its funder CTE is the same as nhmrc_funder above)
nhmrc_historical_dedup AS (
    -- 3 in-file duplicate award_ids: keep latest application_year
    SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY award_id
            ORDER BY CAST(TRY_CAST(application_year AS DOUBLE) AS INT) DESC) AS rn
        FROM read_files('s3://openalex-ingest/awards/nhmrc/nhmrc_historical_1993_2016.parquet', format => 'parquet')
        WHERE award_id IS NOT NULL AND TRIM(award_id) != ''
    ) WHERE rn = 1
),
nhmrc_historical_pi AS (
    SELECT *,
        CASE
            WHEN pi_name LIKE '%,%' THEN TRIM(SUBSTRING_INDEX(pi_name, ',', -1))
            WHEN pi_name LIKE '% %' THEN TRIM(SUBSTRING_INDEX(TRIM(REGEXP_REPLACE(pi_name, '^((Dr|Prof|Professor|Associate Professor|A/Prof|A/Pr|Assoc Prof|Mr|Ms|Mrs|Miss|E/Pr)\\.?\\s+)+', '')), ' ', 1))
            ELSE NULL
        END as pi_given_name,
        CASE
            WHEN pi_name LIKE '%,%' THEN TRIM(SUBSTRING_INDEX(pi_name, ',', 1))
            WHEN pi_name LIKE '% %' THEN TRIM(SUBSTRING_INDEX(TRIM(REGEXP_REPLACE(pi_name, '^((Dr|Prof|Professor|Associate Professor|A/Prof|A/Pr|Assoc Prof|Mr|Ms|Mrs|Miss|E/Pr)\\.?\\s+)+', '')), ' ', -1))
            ELSE pi_name
        END as pi_family_name
    FROM nhmrc_historical_dedup
),
nhmrc_historical AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_id)))) % 9000000000 as id,
        g.title as display_name,
        CAST(NULL AS STRING) as description,
        f.funder_id,
        g.award_id as funder_award_id,
        TRY_CAST(g.budget_total AS DOUBLE) as amount,
        'AUD' as currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name, f.ror_id, f.doi
        ) as funder,
        CASE
            WHEN LOWER(g.grant_type) LIKE '%fellowship%' THEN 'fellowship'
            WHEN LOWER(g.grant_type) LIKE '%scholarship%' THEN 'fellowship'
            WHEN LOWER(g.grant_type) LIKE '%postgraduate%' THEN 'fellowship'
            WHEN LOWER(g.grant_type) LIKE '%centre%' THEN 'infrastructure'
            WHEN LOWER(g.grant_type) LIKE '%equipment%' THEN 'infrastructure'
            WHEN g.grant_type IS NOT NULL THEN 'research'
            ELSE 'grant'
        END as funding_type,
        g.grant_type as funder_scheme,
        'nhmrc' as provenance,
        CASE WHEN CAST(TRY_CAST(g.start_year AS DOUBLE) AS INT) IS NOT NULL
             THEN TO_DATE(CONCAT(CAST(TRY_CAST(g.start_year AS DOUBLE) AS INT), '-01-01')) END as start_date,
        CASE WHEN CAST(TRY_CAST(g.end_year AS DOUBLE) AS INT) IS NOT NULL
             THEN TO_DATE(CONCAT(CAST(TRY_CAST(g.end_year AS DOUBLE) AS INT), '-12-31')) END as end_date,
        CAST(TRY_CAST(g.start_year AS DOUBLE) AS INT) as start_year,
        CAST(TRY_CAST(g.end_year AS DOUBLE) AS INT) as end_year,
        CASE
            WHEN g.pi_name IS NOT NULL AND TRIM(g.pi_name) != '' THEN
                struct(
                    g.pi_given_name as given_name,
                    g.pi_family_name as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.institution as name,
                        'Australia' as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) as investigators,
        CAST(NULL AS STRING) as landing_page_url,
        CAST(NULL AS STRING) as doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_id)))) % 9000000000) as works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM nhmrc_historical_pi g
    CROSS JOIN nhmrc_funder f
),
-- the main file wins; historical awards it doesn't carry are appended (the notebook's ANTI JOIN)
awards_transformed AS (
    SELECT * FROM nhmrc_primary
    UNION ALL
    SELECT h.* FROM nhmrc_historical h LEFT ANTI JOIN nhmrc_primary p ON LOWER(h.funder_award_id) = LOWER(p.funder_award_id)
)
