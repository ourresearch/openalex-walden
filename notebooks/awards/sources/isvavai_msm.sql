-- Czech MEYS (IS VaVaI) (isvavai_msm, p226): moved from the hand-run CreateMEYSAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (meys/meys_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH funder_resolved AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321005
), cleaned AS (
    SELECT
        *,
        COALESCE(lead_org_name_participant, lead_org_name_project) AS lead_org_name,
        COALESCE(lead_country_participant, lead_country_project) AS lead_country,
        TRY_CAST(start_year AS INT) AS start_year_int,
        TRY_CAST(end_year AS INT) AS end_year_int,
        TRY_CAST(state_support_czk AS DOUBLE) AS amount_czk
    FROM isvavai_msm_input
    WHERE funder_award_id IS NOT NULL
), awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(
            TRY_CAST(f.funder_id AS STRING), ':', LOWER(TRIM(c.funder_award_id))
        ))) % 9000000000 AS id,
        COALESCE(c.title_en, c.title_original, CONCAT('MEYS project ', c.funder_award_id)) AS display_name,
        COALESCE(c.objectives_en, c.objectives_original, c.keywords_en) AS description,
        f.funder_id,
        c.funder_award_id,
        CASE WHEN c.amount_czk > 0 THEN c.amount_czk ELSE NULL END AS amount,
        CASE WHEN c.amount_czk > 0 THEN 'CZK' ELSE NULL END AS currency,
        struct(
            CONCAT('https://openalex.org/F', TRY_CAST(f.funder_id AS STRING)) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'grant' AS funding_type,
        c.program_code AS funder_scheme,
        'isvavai_msm' AS provenance,
        TRY_TO_DATE(c.start_date, 'yyyy-MM-dd') AS start_date,
        TRY_TO_DATE(c.end_date, 'yyyy-MM-dd') AS end_date,
        CASE
            WHEN c.start_year_int > YEAR(current_date()) + 1 THEN NULL
            ELSE c.start_year_int
        END AS start_year,
        CASE
            WHEN c.start_year_int > YEAR(current_date()) + 1 THEN NULL
            ELSE c.end_year_int
        END AS end_year,
        CASE
            WHEN c.lead_org_name IS NOT NULL THEN struct(
                CAST(NULL AS STRING) AS given_name,
                CAST(NULL AS STRING) AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    c.lead_org_name AS name,
                    c.lead_country AS country,
                    CASE
                        WHEN c.lead_ror IS NOT NULL THEN array(struct(c.lead_ror AS id, 'ror' AS type, 'source' AS asserted_by))
                        ELSE CAST(array() AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>)
                    END AS ids
                ) AS affiliation
            )
            ELSE NULL
        END AS lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,
        c.source_url AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G',
               TRY_CAST(abs(xxhash64(CONCAT(
                   TRY_CAST(f.funder_id AS STRING), ':', LOWER(TRIM(c.funder_award_id))
               ))) % 9000000000 AS STRING)) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM cleaned c
    CROSS JOIN funder_resolved f
)
