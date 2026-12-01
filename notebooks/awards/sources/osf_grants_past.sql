-- OSF grants (past grants) (osf_grants_past, p45): moved from the hand-run CreateOSFAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (osf/osf_grants.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH osf_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320306189
),
src AS (
    -- Multiple grants to the same grantee in the same year are common; build
    -- a stable surrogate key from grantee + year + amount + page index.
    SELECT
        *,
        abs(xxhash64(CONCAT(
            COALESCE(grantee_name, ''), ':', CAST(year AS STRING), ':',
            COALESCE(CAST(amount_usd AS STRING), ''), ':', CAST(page AS STRING),
            ':', CAST(monotonically_increasing_id() AS STRING)
        ))) % 9000000000 AS surrogate_id
    FROM osf_grants_past_input
    WHERE grantee_name IS NOT NULL AND TRIM(grantee_name) != ''
),
awards_transformed AS (
    SELECT
        -- Hash funder_id with the surrogate so the OpenAlex ID is stable across re-runs
        abs(xxhash64(CONCAT(f.funder_id, ':osf:', CAST(s.surrogate_id AS STRING)))) % 9000000000 AS id,
        -- "{Grantee} ({YYYY})" gives a readable display
        CONCAT(s.grantee_name, ' (', CAST(s.year AS STRING), ')') AS display_name,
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
        CAST(NULL AS STRING) AS funder_scheme,
        'osf_grants_past' AS provenance,
        -- Listing exposes only year; default start = Jan 1, end = Dec 31 of that year
        TRY_TO_DATE(CONCAT(s.year, '-01-01'), 'yyyy-MM-dd') AS start_date,
        TRY_TO_DATE(CONCAT(s.year, '-12-31'), 'yyyy-MM-dd') AS end_date,
        s.year AS start_year,
        s.year AS end_year,
        -- OSF funds organisations; no PI on public listing
        struct(
            CAST(NULL AS STRING) AS given_name,
            CAST(NULL AS STRING) AS family_name,
            CAST(NULL AS STRING) AS orcid,
            CAST(NULL AS DATE) AS role_start,
            struct(
                s.grantee_name AS name,
                CAST(NULL AS STRING) AS country,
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
        CONCAT('https://www.opensocietyfoundations.org/grants/past?page=', CAST(s.page AS STRING)) AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':osf:', CAST(s.surrogate_id AS STRING)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM src s
    CROSS JOIN osf_funder f
)
