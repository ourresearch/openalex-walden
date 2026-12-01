-- NSFC (Knowledge Discovery) (nsfc_kd, p209): moved from the hand-run CreateNSFCAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (nsfc/nsfc_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
-- Get NSFC funder from OpenAlex by explicit funder_id
nsfc_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321001  -- National Natural Science Foundation of China
),

awards_transformed AS (
    SELECT
        -- Unique ID from funder_id:funder_award_id (ratify_no)
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.funder_award_id)))) % 9000000000 as id,

        -- Display name = project title
        g.display_name as display_name,

        -- Description: source list API exposes no abstract -> NULL (keywords kept in raw only)
        CAST(NULL AS STRING) as description,

        -- Funder info
        f.funder_id,
        g.funder_award_id as funder_award_id,

        -- Amount (already CNY from nsfc_to_s3.py); 0/neg already NULLed upstream (6.7)
        TRY_CAST(g.amount AS DOUBLE) as amount,
        CASE WHEN TRY_CAST(g.amount AS DOUBLE) > 0 THEN 'CNY' ELSE NULL END as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type from NSFC programme (funder_scheme)
        CASE
            WHEN g.funder_scheme LIKE '%杰出青年%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%优秀青年%' THEN 'fellowship'
            WHEN g.funder_scheme LIKE '%创新研究群体%' THEN 'research'
            WHEN g.funder_scheme LIKE '%基础科学中心%' THEN 'research'
            WHEN g.funder_scheme LIKE '%重点%' THEN 'research'
            WHEN g.funder_scheme LIKE '%重大%' THEN 'research'
            ELSE 'grant'
        END as funding_type,

        -- Funder scheme = NSFC project type
        g.funder_scheme as funder_scheme,

        -- Provenance
        'nsfc_kd' as provenance,

        -- Dates: start = approval year, end = conclusion year (both real)
        TRY_TO_DATE(g.start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(CONCAT(g.conclusion_year, '-12-31'), 'yyyy-MM-dd') as end_date,
        TRY_CAST(g.start_year AS INT) as start_year,
        TRY_CAST(g.conclusion_year AS INT) as end_year,

        -- Lead investigator: NSFC gives PI given_name / family_name / affiliation
        -- struct field order MUST match openalex_awards_raw: ...orcid, role_start, affiliation
        CASE
            WHEN (g.family_name IS NOT NULL AND TRIM(g.family_name) != '')
              OR (g.institution IS NOT NULL AND TRIM(g.institution) != '') THEN
                struct(
                    g.given_name as given_name, g.family_name as family_name, CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.institution as name,
                        'China' as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- Co-lead / other investigators not exposed by the list API
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) as investigators,

        -- Landing page = NSFC project detail page
        CONCAT('https://kd.nsfc.cn/finalDetails?id=', g.project_id) as landing_page_url,

        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.funder_award_id)))) % 9000000000) as works_api_url,

        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date

    FROM nsfc_kd_input g
    CROSS JOIN nsfc_funder f
    WHERE g.funder_award_id IS NOT NULL
      AND TRIM(CAST(g.funder_award_id AS STRING)) != ''
)
