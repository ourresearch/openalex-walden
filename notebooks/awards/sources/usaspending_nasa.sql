-- provenance: usaspending
-- USAspending, NASA (usaspending_nasa, p23): moved from the hand-run CreateNASAAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (nasa/nasa_awards.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
-- Get NASA funder from OpenAlex by funder_id
nasa_funder AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320306101  -- National Aeronautics and Space Administration
),

awards_transformed AS (
    SELECT
        -- Generate unique ID using xxhash64 of funder_id:award_id_fain
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_id_fain)))) % 9000000000 as id,

        -- Display name = transaction description (title)
        COALESCE(g.prime_award_base_transaction_description, g.transaction_description) as display_name,

        -- Description (USAspending doesn't have separate abstracts)
        COALESCE(g.prime_award_base_transaction_description, g.transaction_description) as description,

        -- Funder info
        f.funder_id,
        g.award_id_fain as funder_award_id,

        -- Amount (in USD)
        CAST(g.total_obligated_amount AS DOUBLE) as amount,
        'USD' as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type based on assistance_type_code
        CASE
            WHEN g.assistance_type_code = '02' THEN 'grant'  -- Block Grant
            WHEN g.assistance_type_code = '03' THEN 'grant'  -- Formula Grant
            WHEN g.assistance_type_code = '04' THEN 'grant'  -- Project Grant
            WHEN g.assistance_type_code = '05' THEN 'grant'  -- Cooperative Agreement
            ELSE 'grant'
        END as funding_type,

        -- Funder scheme = CFDA program title
        g.cfda_title as funder_scheme,

        -- Provenance
        'usaspending' as provenance,

        -- Dates
        TRY_TO_DATE(g.period_of_performance_start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(g.period_of_performance_current_end_date, 'yyyy-MM-dd') as end_date,
        YEAR(TRY_TO_DATE(g.period_of_performance_start_date, 'yyyy-MM-dd')) as start_year,
        YEAR(TRY_TO_DATE(g.period_of_performance_current_end_date, 'yyyy-MM-dd')) as end_year,

        -- Lead investigator - USAspending doesn't have PI info, only recipient org
        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as lead_investigator,

        -- Co-lead and other investigators (not available in USAspending)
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

        -- Landing page URL (USAspending permalink)
        g.usaspending_permalink as landing_page_url,

        -- No DOI for USAspending grants
        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.award_id_fain)))) % 9000000000) as works_api_url,

        -- Timestamps
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date,

        -- Keep recipient info for potential future use
        g.recipient_name,
        g.recipient_state_name,
        g.recipient_country_name

    FROM usaspending_nasa_input g
    CROSS JOIN nasa_funder f
    WHERE g.award_id_fain IS NOT NULL
      AND TRIM(g.award_id_fain) != ''
)
