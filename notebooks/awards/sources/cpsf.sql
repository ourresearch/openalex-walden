-- China Postdoctoral Science Foundation grants from the foundation's own published award lists (cpsf, p98, oxjob #2014).
-- One row per grant number (资助编号: 2025M780001, 2024T170001, 2025T001HN), written monthly by
-- notebooks/awards/fetchers/lib/cpsf_awards.py from the PDF lists of people funded that the foundation posts at www.chinapostdoctor.org.cn: general grants
-- (M), special grants (T; TQ before the postdoc starts), the western-region and regional plans (MD) and the joint schemes with provinces and companies.
-- Final lists only: a proposed list carries no grant numbers.
-- The lists leave some people out (the foundation says so in their titles), so a number papers cite can be real and absent here;
-- such a grant stays as it is.
-- Published per grant: the person, the discipline, in most lists the host institution and the amount (10,000 CNY
-- units). No project title is published, so there is none here; the scheme
-- field says the kind of grant and the batch. No dates either: start_year is the year in the number, the year of the batch.
-- The person is kept as printed, whole, in family_name: most names are Chinese and the lists don't split them. The postdoc
-- registry id printed beside each name is a personal number: the fetcher never writes it.
-- The id is the one a paper-side grant with the same number already has (funder id and lower-case number), so that grant keeps
-- its id and its papers and gains this record. It ranks as the funder's own data (rank 1).
WITH
cpsf_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321543  -- China Postdoctoral Science Foundation
),

cpsf_rows AS (
    SELECT
        trim(g.funder_award_id) AS number,
        CAST(g.year AS INT) AS award_year,
        nullif(trim(g.scheme), '') AS scheme,
        nullif(trim(g.batch), '') AS batch,
        nullif(trim(g.name), '') AS person,
        nullif(trim(g.institution), '') AS institution,
        CASE WHEN g.amount > 0 THEN g.amount END AS amount,
        coalesce(nullif(trim(g.notice_url), ''), g.file_url) AS landing_page_url
    FROM cpsf_input g
    WHERE g.funder_award_id IS NOT NULL AND trim(g.funder_award_id) != ''
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.number)))) % 9000000000 AS id,

        CAST(NULL AS STRING) AS display_name,  -- the foundation publishes no project titles
        CAST(NULL AS STRING) AS description,

        f.funder_id,
        r.number AS funder_award_id,

        r.amount,
        CASE WHEN r.amount IS NOT NULL THEN 'CNY' END AS currency,

        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,

        'fellowship' AS funding_type,

        concat_ws(', ', r.scheme, concat('batch ', r.batch)) AS funder_scheme,  -- 'General grant, batch 71'

        'cpsf' AS provenance,

        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        r.award_year AS start_year,
        CAST(NULL AS INT) AS end_year,

        -- a row without a name keeps its host alone, as for AEI
        CASE WHEN r.person IS NOT NULL OR r.institution IS NOT NULL THEN
            struct(
                CAST(NULL AS STRING) AS given_name,
                r.person AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    r.institution AS name,
                    -- every host is a postdoctoral station on the mainland; the 2025-26 lists print none
                    CASE WHEN r.institution IS NOT NULL THEN 'CN' END AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,

        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,

        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,

        r.landing_page_url,

        CAST(NULL AS STRING) AS doi,

        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.number)))) % 9000000000) AS works_api_url,

        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date

    FROM cpsf_rows r
    CROSS JOIN cpsf_funder f
)
