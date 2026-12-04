-- IATI, one publisher per row (iati_fcdo, iati_sida, iati_norad; priority 600, as published on 5 Oct): moved from the
-- hand-run CreateIATIAwards.ipynb (oxjob #2014, stage 1). Its transform, unchanged, over one publisher's file instead of a
-- glob of all three (each file holds one publisher's activities, so the rows are the same). The research filter it
-- re-applied as defence in depth is the WHERE below; the notebook's own assert cells (research filter, one funder per id,
-- no person names) are what that WHERE and the Awards guard (funder list, keys) now enforce. Sida's and Norad's rows reuse
-- this mapping. The run timestamp for created and updated dates.
WITH src AS (
    SELECT
        r.*,
        TRY_CAST(r.openalex_funder_id AS BIGINT) AS funder_id_num,
        TRIM(r.funder_award_id) AS award_id,
        TRY_CAST(r.award_amount AS DOUBLE) AS amount_num,
        TRY_TO_DATE(r.award_start_date, 'yyyy-MM-dd') AS d_start,
        TRY_TO_DATE(r.award_end_date, 'yyyy-MM-dd') AS d_end
    FROM iati_fcdo_input r
    -- Defence in depth: the research filter is re-applied here.
    WHERE r.ship = 'true'
      AND r.is_research = 'true'
      AND r.research_rule_ids IS NOT NULL
      AND r.funder_award_id IS NOT NULL
      AND TRIM(r.funder_award_id) != ''
      -- Placeholder and administrative lines that pass the DAC-code filter (#1570): 1-unit amounts,
      -- 'Not in use' / 'changed' titles, staff travel, programme support costs.
      AND NOT COALESCE(
            TRY_CAST(r.award_amount AS DOUBLE) <= 1
         OR LOWER(TRIM(r.title)) IN ('not in use', 'changed')
         OR LOWER(TRIM(r.title)) RLIKE '^(travel\\b|programme related costs)'
         , false)
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.award_id)))) % 9000000000 AS id,
        NULLIF(TRIM(s.title), '') AS display_name,
        NULLIF(TRIM(s.description), '') AS description,
        f.funder_id,
        s.award_id AS funder_award_id,
        -- Amount only when positive (zero / negative totals are placeholders or reversals)
        CASE WHEN s.amount_num > 0 THEN s.amount_num END AS amount,
        CASE WHEN s.amount_num > 0 THEN s.award_currency END AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'grant' AS funding_type,
        -- leaf grain: the parent programme's title is the scheme (FCDO programme -> component)
        NULLIF(TRIM(s.parent_title), '') AS funder_scheme,
        s.provenance AS provenance,
        -- 1900-01-01 style placeholders are not dates
        CASE WHEN YEAR(s.d_start) >= 1950 THEN s.d_start END AS start_date,
        CASE WHEN YEAR(s.d_end) >= 1950 THEN s.d_end END AS end_date,
        CASE WHEN YEAR(s.d_start) >= 1950 THEN YEAR(s.d_start) END AS start_year,
        CASE WHEN YEAR(s.d_end) >= 1950 THEN YEAR(s.d_end) END AS end_year,
        -- IATI funds organisations: affiliation only. country = where the organisation is
        -- registered (from its IATI org identifier), never the activity's recipient country.
        CASE WHEN NULLIF(TRIM(s.lead_org_name), '') IS NOT NULL THEN struct(
            CAST(NULL AS STRING) AS given_name,
            CAST(NULL AS STRING) AS family_name,
            CAST(NULL AS STRING) AS orcid,
            CAST(NULL AS DATE) AS role_start,
            struct(
                TRIM(s.lead_org_name) AS name,
                s.lead_org_country AS country,
                CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
            ) AS affiliation
        ) END AS lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,
        s.landing_page_url AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.award_id)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM src s
    JOIN openalex.funders.funders f ON f.funder_id = s.funder_id_num
)
