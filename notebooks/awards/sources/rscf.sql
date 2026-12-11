-- RSF (rscf, p399): Russian Science Foundation project cards from rscf.ru/project/, fetched 12 Jul 2026 by scripts/local/rscf_to_s3.py
-- (15,015 cards 2014-2026; seeded from the numbers papers cite, since the site's search backend was broken, so it is not every RSF
-- project). Mapped from the hand-run CreateRSCFAwards.ipynb (never run; oxjob #2014 moves it here). Cards publish no amounts and
-- no dates: start_year is 2000 + the number's YY prefix, as the fetcher wrote it. The lead's name is Family Given Patronymic.
WITH
rscf_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320324099
),

raw_prepared AS (
    SELECT
        *,
        TRIM(funder_award_id) AS native_award_id,
        TRY_CAST(start_year AS INT) AS parsed_start_year
    FROM rscf_input
    WHERE funder_award_id IS NOT NULL
      AND TRIM(funder_award_id) != ''
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.native_award_id)))) % 9000000000 AS id,
        NULLIF(TRIM(g.display_name), '') AS display_name,
        NULLIF(TRIM(g.description), '') AS description,
        f.funder_id,
        g.native_award_id AS funder_award_id,
        CAST(NULL AS DOUBLE) AS amount,
        CAST(NULL AS STRING) AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'research' AS funding_type,
        NULLIF(TRIM(g.funder_scheme), '') AS funder_scheme,
        'rscf' AS provenance,
        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        g.parsed_start_year AS start_year,
        CAST(NULL AS INT) AS end_year,
        CASE
            WHEN NULLIF(TRIM(g.lead_family_name), '') IS NULL AND NULLIF(TRIM(g.organization), '') IS NULL THEN NULL
            ELSE struct(
                NULLIF(TRIM(g.lead_given_name), '') AS given_name,
                NULLIF(TRIM(g.lead_family_name), '') AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    NULLIF(TRIM(g.organization), '') AS name,
                    'RU' AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,
        CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>>) AS investigators,
        NULLIF(TRIM(g.landing_page_url), '') AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.native_award_id)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM raw_prepared g
    CROSS JOIN rscf_funder f
)
