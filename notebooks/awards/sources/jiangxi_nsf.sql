-- keying: award   (rule A: no number, a shared number or repeated rows; oxjob #2014)
-- Jiangxi NSF (jiangxi_nsf, p465): Natural Science Foundation of Jiangxi Province proposed-for-funding rosters (拟立项 公示) for 2020-2025 from
-- kjt.jiangxi.gov.cn, fetched 12 Jul 2026 by scripts/local/jiangxi_nsf_to_s3.py (1,035 rows, one of them the roster's header row, dropped here).
-- Mapped from the hand-run CreateJiangxiNSFAwards.ipynb (never run; deleted 4 Dec by oxjob #2014 stage 1, which said a later load
-- comes in here), the same way as the six provincial NSFs already in this file (heilongjiang_nsf ...): rosters print no grant
-- number, so a row is keyed by its title and institution. Changes from that notebook: a space the PDF line wrap put between two
-- Chinese characters is removed (title, lead, institution); no start_date (the roster gives a year); the country is the ISO code 'CN'.
-- Amount: 43 rows (2024 joint fund, 2025 key projects) print 立项金额（万元）: x 10,000 CNY; none elsewhere. Lead: the full Chinese name in family_name (NSFC precedent).
WITH
jiangxi_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320322665
),

raw_prepared AS (
    SELECT
        *,
        NULLIF(TRIM(regexp_replace(display_name, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_title,
        NULLIF(TRIM(regexp_replace(lead_family_name, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_lead,
        NULLIF(TRIM(regexp_replace(institution, '(?<=[^\\x00-\\x7F])[\\s\\u3000]+(?=[^\\x00-\\x7F])', '')), '') AS clean_institution,
        TRY_CAST(start_year AS INT) AS parsed_start_year,
        CONCAT(LOWER(TRIM(display_name)), '|', LOWER(TRIM(COALESCE(institution, '')))) AS row_key
    FROM jiangxi_nsf_input
    WHERE NULLIF(TRIM(display_name), '') IS NOT NULL
      AND TRIM(display_name) <> '项目名称'
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', g.row_key))) % 9000000000 AS id,
        g.clean_title AS display_name,
        CAST(NULL AS STRING) AS description,
        f.funder_id,
        CAST(NULL AS STRING) AS funder_award_id,
        CASE WHEN TRY_CAST(g.amount_raw AS DOUBLE) > 0 THEN TRY_CAST(g.amount_raw AS DOUBLE) * 10000 END AS amount,
        CASE WHEN TRY_CAST(g.amount_raw AS DOUBLE) > 0 THEN 'CNY' END AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        CASE
            WHEN g.funder_scheme LIKE '%杰出青年%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%优秀青年%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%青年%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%博士%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%重大%' THEN 'research'
            WHEN g.funder_scheme LIKE '%重点%' THEN 'research'
            WHEN g.funder_scheme LIKE '%创新研究群体%' THEN 'research'
            WHEN g.funder_scheme LIKE '%联合基金%' THEN 'research'
            ELSE 'grant'
        END AS funding_type,
        NULLIF(TRIM(g.funder_scheme), '') AS funder_scheme,
        'jiangxi_nsf' AS provenance,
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
    FROM raw_prepared g
    CROSS JOIN jiangxi_funder f
)
