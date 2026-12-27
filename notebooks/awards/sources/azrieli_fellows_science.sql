-- keying: award   (rule A: these foundations publish no grant numbers; oxjob #2014)
-- Six foundations' own published grant lists, one file each and one shape, built by scripts/local/foundation_lists_to_s3.py (27 Dec 2026):
-- Azrieli (this row), Brinson, Dana, Curci, Moody Foundation and Manton; the other five rows reuse this mapping. Every value is the
-- foundation's own. None prints a grant number, so funder_award_id stays NULL and the id hashes the file's own key, which is built from
-- the row (grantee or person, purpose, year, amount) and doesn't change on a re-read. A row with no person names only its grantee
-- organisation; Azrieli's and Curci's lists give no amounts.
WITH
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', g.key))) % 9000000000 as id,
        TRIM(g.title) as display_name,
        CAST(NULL AS STRING) as description,
        f.funder_id,
        CAST(NULL AS STRING) as funder_award_id,
        TRY_CAST(NULLIF(CAST(g.amount AS STRING), '') AS DOUBLE) as amount,
        NULLIF(g.currency, '') as currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,
        g.funding_type as funding_type,
        NULLIF(g.scheme, '') as funder_scheme,
        g.source as provenance,
        -- The lists print years, not days
        TRY_TO_DATE(CONCAT(NULLIF(LEFT(CAST(g.start_year AS STRING), 4), ''), '-01-01'), 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(CONCAT(NULLIF(LEFT(CAST(g.end_year AS STRING), 4), ''), '-12-31'), 'yyyy-MM-dd') as end_date,
        TRY_CAST(NULLIF(LEFT(CAST(g.start_year AS STRING), 4), '') AS INT) as start_year,
        TRY_CAST(NULLIF(LEFT(CAST(g.end_year AS STRING), 4), '') AS INT) as end_year,
        CASE
            WHEN g.family != '' OR g.org != '' THEN
                struct(
                    NULLIF(g.given, '') as given_name,
                    NULLIF(g.family, '') as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        NULLIF(g.org, '') as name,
                        NULLIF(g.country, '') as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,
        -- Co-investigators, on Azrieli's science grants only
        CASE
            WHEN g.co_leads != '[]' THEN
                TRANSFORM(from_json(g.co_leads, 'array<struct<given:string,family:string,org:string>>'), p -> struct(
                    NULLIF(p.given, '') as given_name,
                    NULLIF(p.family, '') as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        NULLIF(p.org, '') as name,
                        CASE WHEN p.org != '' THEN NULLIF(g.country, '') END as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                ))
        END as investigators,
        NULLIF(g.url, '') as landing_page_url,
        CAST(NULL AS STRING) as doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', g.key))) % 9000000000) as works_api_url,
        session.awards_timestamp as created_date,
        session.awards_timestamp as updated_date
    FROM azrieli_fellows_science_input g
    JOIN openalex.funders.funders f ON f.funder_id = CAST(SUBSTRING(g.funder_id, 2) AS BIGINT)
)
