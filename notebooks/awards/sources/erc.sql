-- Mapping from CreateERCAwards.ipynb (origin e22fdf7f); created_date and updated_date are the run timestamp.
-- It reads the newest monthly CORDIS file, the one the cordis source reads, and takes its ERC projects; cordis.sql takes every other
-- project. Until 23 Dec 2026 it read a CORDIS download of ERC's projects saved in January, so an ERC grant signed later had no funder's
-- own record, and papers' copies of it had none to join (oxjob #3910).
WITH
erc_funders AS (
    SELECT * FROM (
        VALUES
        ('H2020', 4320338335, 'H2020 European Research Council', '10.13039/100010663'),
        ('FP7', 4320338352, 'FP7 Ideas: European Research Council', '10.13039/100011199'),
        ('HORIZON', 4320338453, 'HORIZON EUROPE European Research Council', '10.13039/100019180')
    ) AS t(framework_programme, funder_id, display_name, doi)
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(COALESCE(f.funder_id, 4320334678), ':', LOWER(g.cordis_project_id)))) % 9000000000 as id,

        regexp_replace(g.title, '\\s*[\\r\\n]+\\s*', ' ') as display_name,   -- CORDIS breaks lines inside some titles

        g.objective as description,

        COALESCE(f.funder_id, 4320334678) as funder_id,
        g.cordis_project_id as funder_award_id,

        TRY_CAST(g.ec_max_contribution AS DOUBLE) as amount,
        'EUR' as currency,

        struct(
            CONCAT('https://openalex.org/F', COALESCE(f.funder_id, 4320334678)) as id,
            COALESCE(f.display_name, 'European Research Council') as display_name,
            'https://ror.org/0472cxd90' as ror_id,
            COALESCE(f.doi, '10.13039/501100000781') as doi
        ) as funder,

        CASE
            WHEN UPPER(g.funding_scheme) LIKE '%STG%' THEN 'fellowship'
            WHEN UPPER(g.funding_scheme) LIKE '%COG%' THEN 'fellowship'
            WHEN UPPER(g.funding_scheme) LIKE '%ADG%' THEN 'fellowship'
            WHEN UPPER(g.funding_scheme) LIKE '%SYG%' THEN 'research'
            WHEN UPPER(g.funding_scheme) LIKE '%POC%' THEN 'commercialization'
            WHEN UPPER(g.funding_scheme) LIKE '%LVG%' THEN 'travel'
            ELSE 'research'
        END as funding_type,

        g.funding_scheme as funder_scheme,

        'erc' as provenance,

        TRY_TO_DATE(g.start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(g.end_date, 'yyyy-MM-dd') as end_date,
        YEAR(TRY_TO_DATE(g.start_date, 'yyyy-MM-dd')) as start_year,
        YEAR(TRY_TO_DATE(g.end_date, 'yyyy-MM-dd')) as end_year,

        CASE
            WHEN g.coordinator_name IS NOT NULL THEN
                struct(
                    CAST(NULL AS STRING) as given_name,
                    CAST(NULL AS STRING) as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.coordinator_name as name,
                        g.coordinator_country as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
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

        CONCAT('https://cordis.europa.eu/project/id/', g.cordis_project_id) as landing_page_url,

        CASE
            WHEN g.grant_doi IS NOT NULL AND TRIM(g.grant_doi) != '' 
            THEN g.grant_doi
            ELSE NULL
        END as doi,

        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(COALESCE(f.funder_id, 4320334678), ':', LOWER(g.cordis_project_id)))) % 9000000000) as works_api_url,

        session.awards_timestamp as created_date,
        session.awards_timestamp as updated_date

    FROM erc_input g
    LEFT JOIN erc_funders f ON g.framework_programme = f.framework_programme
    WHERE g.cordis_project_id IS NOT NULL
      AND TRIM(g.cordis_project_id) != ''
      -- the exact opposite of cordis.sql's filter: each CORDIS project is in one of the two sources
      AND (UPPER(g.funding_scheme) LIKE 'ERC-%' OR UPPER(g.funding_scheme) LIKE 'HORIZON-ERC%')
)
