-- Independent Research Fund Denmark (forskningsportal_dk, p30): moved from the hand-run CreateIndependentResearchFundDenmarkAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (independent_research_fund_denmark/independent_research_fund_denmark.jsonl), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
-- Get Independent Research Fund Denmark funder from OpenAlex
dff_funder AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320322928  -- Independent Research Fund Denmark
),

awards_transformed AS (
    SELECT
        -- Generate unique ID using xxhash64 of funder_id:grant_id
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(CAST(g.grant_id AS STRING))))) % 9000000000 as id,

        -- Display name = project title
        TRIM(g.title) as display_name,

        -- Description = abstract
        TRIM(g.abstract) as description,

        -- Funder info
        f.funder_id,
        g.grant_id as funder_award_id,

        -- Amount in DKK
        TRY_CAST(g.amount_granted AS DOUBLE) as amount,
        'DKK' as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type - map Danish types
        CASE
            WHEN LOWER(g.funding_type) LIKE '%fellowship%' THEN 'fellowship'
            WHEN LOWER(g.funding_type) LIKE '%postdoctoral%' THEN 'fellowship'
            WHEN LOWER(g.funding_type) LIKE '%sapere aude%' THEN 'fellowship'
            WHEN LOWER(g.funding_type) LIKE '%individual%' THEN 'grant'
            WHEN LOWER(g.funding_type) LIKE '%research project%' THEN 'grant'
            ELSE 'grant'
        END as funding_type,

        -- Funder scheme = funding instrument/call
        COALESCE(g.funder_specific_instrument, g.call) as funder_scheme,

        -- Provenance
        'forskningsportal_dk' as provenance,

        -- Dates
        TRY_TO_DATE(g.grant_start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(g.grant_end_date, 'yyyy-MM-dd') as end_date,
        TRY_CAST(g.grant_year AS INT) as start_year,
        TRY_CAST(YEAR(TRY_TO_DATE(g.grant_end_date, 'yyyy-MM-dd')) AS INT) as end_year,

        -- Lead investigator
        CASE
            WHEN g.last_name IS NOT NULL AND g.person_role = 'Principal Investigator' THEN
                struct(
                    g.first_name as given_name,
                    g.last_name as family_name,
                    NULLIF(TRIM(g.orcid), '') as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.organisation_name as name,
                        g.organisation_country as country,
                        CASE
                            WHEN g.organisation_ror IS NOT NULL THEN
                                array(struct(
                                    g.organisation_ror as id,
                                    'ror' as type,
                                    'funder' as asserted_by
                                ))
                            ELSE CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>)
                        END as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- Co-lead and other investigators (not in this dataset)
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

        -- Landing page URL
        g.project_url as landing_page_url,

        -- DOI for grant
        NULLIF(TRIM(g.grant_doi), '') as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(CAST(g.grant_id AS STRING))))) % 9000000000) as works_api_url,

        -- Timestamps
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date

    FROM forskningsportal_dk_input g
    CROSS JOIN dff_funder f
    WHERE g.grant_id IS NOT NULL
      AND g.person_role = 'Principal Investigator'  -- Only get PI rows to avoid duplicates
)
