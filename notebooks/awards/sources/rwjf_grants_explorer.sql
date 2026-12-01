-- Robert Wood Johnson Foundation (rwjf_grants_explorer, p46): moved from the hand-run CreateRWJFAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (rwj/rwj_grants.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH rwj_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320306139
),
src AS (
    SELECT
        *,
        abs(xxhash64(CONCAT(
            COALESCE(grant_title, ''), ':',
            CAST(COALESCE(year_awarded, 0) AS STRING), ':',
            COALESCE(CAST(amount_usd AS STRING), ''), ':',
            COALESCE(location, ''), ':',
            CAST(page AS STRING), ':',
            CAST(monotonically_increasing_id() AS STRING)
        ))) % 9000000000 AS surrogate_id
    FROM rwjf_grants_explorer_input
    WHERE grant_title IS NOT NULL AND TRIM(grant_title) != ''
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':rwj:', CAST(s.surrogate_id AS STRING)))) % 9000000000 AS id,
        s.grant_title AS display_name,
        CAST(NULL AS STRING) AS description,
        f.funder_id,
        CAST(s.surrogate_id AS STRING) AS funder_award_id,
        s.amount_usd AS amount,
        'USD' AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'grant' AS funding_type,
        -- Program Area / Areas (multi-line in source; collapse to single string)
        CASE WHEN s.program_area IS NOT NULL AND TRIM(s.program_area) != ''
             THEN regexp_replace(s.program_area, '[\\n\\r]+', ' / ')
             ELSE NULL END AS funder_scheme,
        'rwjf_grants_explorer' AS provenance,
        CASE WHEN s.year_awarded IS NOT NULL
             THEN TRY_TO_DATE(CONCAT(CAST(s.year_awarded AS STRING), '-01-01'), 'yyyy-MM-dd') END AS start_date,
        CASE WHEN s.year_awarded IS NOT NULL
             THEN TRY_TO_DATE(CONCAT(CAST(s.year_awarded AS STRING), '-12-31'), 'yyyy-MM-dd') END AS end_date,
        s.year_awarded AS start_year,
        s.year_awarded AS end_year,
        struct(
            CAST(NULL AS STRING) AS given_name,
            CAST(NULL AS STRING) AS family_name,
            CAST(NULL AS STRING) AS orcid,
            CAST(NULL AS DATE) AS role_start,
            struct(
                CAST(NULL AS STRING) AS name,  -- listing has location only, not org
                -- Last token of "City, ST" is the state/country code
                element_at(split(s.location, ', '), -1) AS country,
                CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
            ) AS affiliation
        ) AS lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,
        CONCAT('https://www.rwjf.org/en/grants/awarded-grants.html?s=', CAST(s.page AS STRING)) AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':rwj:', CAST(s.surrogate_id AS STRING)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM src s
    CROSS JOIN rwj_funder f
)
