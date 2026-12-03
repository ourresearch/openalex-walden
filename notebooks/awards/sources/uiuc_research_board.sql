-- Illinois Campus Research Board awards, read from the newest object under s3://openalex-ingest/awards/uiuc_research_board/
-- (openalex-ingest uiuc_research_board_awards.py, monthly: the Board's public past-awards API, every field as published;
-- oxjob #2628). One award per LogID, the number papers cite (RB24096).
-- Funder: the University of Illinois Urbana-Champaign, with the programme in funder_scheme (#2625's proposal). Papers file
-- these numbers under UIUC (F4320332222) and under the programme's own record, Campus Research Board (F4320338407);
-- a paper's number joins the award only under the award's funder. To serve them under the Board instead, set
-- uiuc_rb.funder_id to 4320338407 and the sources.csv row's funder_ids to F4320338407 (one commit).
-- Year: Illinois's fiscal year N runs 1 July N-1 to 30 June N; start_year is FY - uiuc_rb.fy_offset (1: the year the
-- fiscal year opens). The API gives no dates, amounts or end year: those stay NULL.
-- People: PI is printed "Family, Given" (every award on 2026-11-30). The Board funds UIUC faculty, so the lead's
-- institution is UIUC (ROR 047426m28); college and department stay in the S3 object. The list's Abstract is always
-- NULL; description reads it if Illinois ever fills it. Beckman: the Board designates some awards Arnold O. Beckman Awards.
-- Priority 589: the next number free in raw, sources.csv and open PRs on 2026-12-02 (577 is conquer_cancer_recipients_db's).
-- created_date and updated_date are the run timestamp.
WITH
uiuc_rb AS (
    SELECT 4320332222 AS funder_id, 1 AS fy_offset
),

uiuc_rb_funder AS (
    SELECT f.funder_id, f.display_name, f.ror_id, f.doi, c.fy_offset
    FROM openalex.funders.funders f
    JOIN uiuc_rb c ON f.funder_id = c.funder_id
),

uiuc_rb_awards AS (
    SELECT
        g.*,
        upper(trim(g.log_id)) AS award_number,
        TRY_CAST(g.fiscal_year AS INT) AS fy,
        nullif(trim(substring_index(g.pi, ',', 1)), '') AS pi_family_name,
        CASE WHEN g.pi LIKE '%,%' THEN nullif(trim(substr(g.pi, instr(g.pi, ',') + 1)), '') END AS pi_given_name
    FROM uiuc_research_board_input g
    WHERE g.log_id RLIKE '^ *RB[0-9]{5} *$'
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_number)))) % 9000000000 as id,

        -- (?U): line breaks, tabs and no-break spaces in 16 titles become one space, as on the Board's page
        trim(regexp_replace(g.title, '(?U)\\s+', ' ')) as display_name,

        nullif(trim(g.abstract), '') as description,

        f.funder_id,
        g.award_number as funder_award_id,

        CAST(NULL AS DOUBLE) as amount,
        CAST(NULL AS STRING) as currency,

        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        'grant' as funding_type,

        CASE WHEN g.awarded_beckman = 'True' THEN 'Campus Research Board, Arnold O. Beckman Award'
             ELSE 'Campus Research Board' END as funder_scheme,

        'uiuc_research_board' as provenance,

        CAST(NULL AS DATE) as start_date,
        CAST(NULL AS DATE) as end_date,
        CASE WHEN g.fy BETWEEN 2000 AND 2100 THEN g.fy - f.fy_offset END as start_year,
        CAST(NULL AS INT) as end_year,

        CASE
            WHEN g.pi_family_name IS NOT NULL THEN struct(
                g.pi_given_name as given_name,
                g.pi_family_name as family_name,
                CAST(NULL AS STRING) as orcid,
                CAST(NULL AS DATE) as role_start,
                struct(
                    'University of Illinois Urbana-Champaign' as name,
                    'United States' as country,
                    array(named_struct('id', 'https://ror.org/047426m28', 'type', 'ror', 'asserted_by', 'funder')) as ids
                ) as affiliation
            )
        END as lead_investigator,

        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,

        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) as investigators,

        CAST(NULL AS STRING) as landing_page_url,

        CAST(NULL AS STRING) as doi,

        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_number)))) % 9000000000) as works_api_url,

        session.awards_timestamp as created_date,
        session.awards_timestamp as updated_date

    FROM uiuc_rb_awards g
    CROSS JOIN uiuc_rb_funder f
)
