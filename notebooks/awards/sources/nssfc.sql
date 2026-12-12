-- keying: award   (rule A: 1,754 of 25,060 rows publish no number; oxjob #2014)
-- NSSFC (nssfc, p475): National Social Science Fund of China project rosters 2022-2026 from nopss.gov.cn (the Fund's office site),
-- fetched 12 Jul 2026 by scripts/local/nssfc_to_s3.py (25,060 rows: 23,306 with their 批准号, e.g. 24BGL270; post-funding and special
-- rosters print none). Mapped from the hand-run CreateNSSFCAwards.ipynb (never run; oxjob #2014 moves it here), with changes:
--   * a space the PDF line wrap put between two Chinese characters is removed (title, lead, institution; 6,988 titles had one);
--   * a title the roster withholds (题目略, 略: 86 rows) is served blank;
--   * every project is 'research' (a Youth Project is a research grant, not a fellowship); the roster year is start_year only
--     (no start_date: the roster gives no day);
--   * the institution's country is the ISO code 'CN'.
-- A numbered row is keyed by its number; a row without one by its title and institution (unique among those rows, measured 9 Dec).
-- Rosters publish no amounts. Lead: the full Chinese name in family_name (NSFC precedent).
WITH
nssfc_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320335869
),

raw_prepared AS (
    SELECT
        *,
        NULLIF(TRIM(funder_award_id), '') AS native_award_id,
        NULLIF(TRIM(regexp_replace(display_name, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_title,
        NULLIF(TRIM(regexp_replace(lead_family_name, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_lead,
        NULLIF(TRIM(regexp_replace(institution, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_institution,
        TRY_CAST(start_year AS INT) AS parsed_start_year
    FROM nssfc_input
    WHERE NULLIF(TRIM(display_name), '') IS NOT NULL
),

keyed AS (
    SELECT *,
        COALESCE(LOWER(native_award_id), CONCAT(LOWER(TRIM(display_name)), '|', LOWER(TRIM(COALESCE(institution, ''))))) AS row_key
    FROM raw_prepared
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', g.row_key))) % 9000000000 AS id,
        CASE WHEN g.clean_title IN ('题目略', '略') THEN NULL ELSE g.clean_title END AS display_name,
        CAST(NULL AS STRING) AS description,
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
        'nssfc' AS provenance,
        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        g.parsed_start_year AS start_year,
        CAST(NULL AS INT) AS end_year,
        CASE
            WHEN g.clean_lead IS NULL AND g.clean_institution IS NULL THEN NULL
            ELSE struct(
                CAST(NULL AS STRING) AS given_name,
                g.clean_lead AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    g.clean_institution AS name,
                    'CN' AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,
        CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>>) AS investigators,
        NULLIF(TRIM(g.landing_page_url), '') AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', g.row_key))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM keyed g
    CROSS JOIN nssfc_funder f
)
