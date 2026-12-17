-- National Key R&D Program of China projects from the Ministry of Science and Technology's public lists (most_key_rd, p94, oxjob #2014).
-- One saved object, one row per project number (2018YFC0309200): 1,853 projects of 2016-2021, read on 9 and 15 Dec 2026 from the PDFs
-- at service.most.gov.cn. Two kinds of list, and the description on every record says which one it came from:
--   proposed   1,629 projects on a list of projects proposed for approval (拟立项项目公示清单), posted for comment before the award.
--              Not a list of final awards, so only projects that at least one paper cites by number are in the file.
--   evaluated  224 finished projects on a list of final evaluation results (综合绩效评价结论). The verdict is not in the file.
-- Only whole projects: a number ending in 00. Papers also cite a project's parts (2018YFC0309201); those stay as they are.
-- The lists print the title and, in part of them, the lead institution, the project leader and the central government budget
-- (10,000 CNY units, converted in the file). No dates: start_year is the year in the number.
-- The leader is kept as printed, whole, in family_name: the lists don't split Chinese names.
-- The id is the one a paper-side grant with the same number already has (funder id and lower-case number), so that grant keeps
-- its id and its papers and gains this record. It ranks as the funder's own data (rank 1).
WITH
most_key_rd_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320335777  -- National Key Research and Development Program of China
),

most_key_rd_rows AS (
    SELECT
        trim(g.funder_award_id) AS number,
        CAST(g.year AS INT) AS award_year,
        CASE g.list_kind
            WHEN 'evaluated' THEN 'From the Ministry of Science and Technology list of final evaluation results for finished projects.'
            WHEN 'proposed' THEN 'From the Ministry of Science and Technology list of projects proposed for approval, not a list of final awards.'
        END AS description,
        nullif(trim(g.title), '') AS title,
        nullif(trim(g.special_project), '') AS special_project,
        nullif(trim(g.person), '') AS person,
        nullif(trim(g.institution), '') AS institution,
        CASE WHEN g.amount > 0 THEN g.amount END AS amount,
        g.file_url AS landing_page_url
    FROM most_key_rd_input g
    WHERE g.funder_award_id IS NOT NULL AND trim(g.funder_award_id) != ''
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.number)))) % 9000000000 AS id,

        r.title AS display_name,

        r.description,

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

        'grant' AS funding_type,

        r.special_project AS funder_scheme,

        'most_key_rd' AS provenance,

        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        r.award_year AS start_year,
        CAST(NULL AS INT) AS end_year,

        CASE WHEN r.person IS NOT NULL OR r.institution IS NOT NULL THEN
            struct(
                CAST(NULL AS STRING) AS given_name,
                r.person AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    r.institution AS name,
                    -- two leads are Hong Kong universities; every other one is on the mainland
                    CASE WHEN r.institution LIKE '香港%' THEN 'HK' WHEN r.institution IS NOT NULL THEN 'CN' END AS country,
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

    FROM most_key_rd_rows r
    CROSS JOIN most_key_rd_funder f
)
