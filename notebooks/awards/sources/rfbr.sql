-- RFBR (rfbr, p401): the Russian Foundation for Basic Research's funded projects 1993-2019 from its legacy portal www.rfbr.ru/project_search,
-- fetched 12 Jul 2026 by scripts/local/rfbr_to_s3.py (122,623 rows, only 'поддержана' = funded; RFBR merged into RSF in 2021, so the
-- file is final). Mapped from the hand-run CreateRFBRAwards.ipynb (never run; oxjob #2014 moves it here), with one change: 3,789
-- titles that are the portal's own placeholder codes are served blank, not as titles: 3,748 lower-case codes (13 distinct: вннн,
-- вгнн, мннн ... for leading-science-school grants, verified on the live pages in July), 40 'MTB' (every one an equipment-base
-- project, scheme «б» материально-техническая база) and one 'г 01' (a conference grant). No amounts, host organisations or dates
-- beyond the year are published.
WITH
rfbr_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321079
),

raw_prepared AS (
    SELECT
        *,
        TRIM(funder_award_id) AS native_award_id,
        CASE WHEN TRIM(display_name) RLIKE '^[а-яё]{3,6}$' OR TRIM(display_name) IN ('MTB', 'г 01') THEN NULL
             ELSE NULLIF(TRIM(display_name), '') END AS clean_title,
        TRY_CAST(start_year AS INT) AS parsed_start_year
    FROM rfbr_input
    WHERE funder_award_id IS NOT NULL
      AND TRIM(funder_award_id) != ''
      AND status = 'поддержана'
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.native_award_id)))) % 9000000000 AS id,
        g.clean_title AS display_name,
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
        'rfbr' AS provenance,
        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        g.parsed_start_year AS start_year,
        CAST(NULL AS INT) AS end_year,
        CASE
            WHEN NULLIF(TRIM(g.lead_family_name), '') IS NULL THEN NULL
            ELSE struct(
                NULLIF(TRIM(g.lead_given_name), '') AS given_name,
                TRIM(g.lead_family_name) AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    CAST(NULL AS STRING) AS name,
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
    CROSS JOIN rfbr_funder f
)
