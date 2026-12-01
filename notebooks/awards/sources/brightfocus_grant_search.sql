-- BrightFocus Foundation (brightfocus_grant_search, p562): moved from the hand-run CreateBrightFocusAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (brightfocus/brightfocus_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH
src_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320308990  -- BrightFocus Foundation
),

parsed AS (
    SELECT
        g.*,
        -- struct field order MUST match openalex_awards_raw: ...orcid, role_start, affiliation.
        CASE WHEN NULLIF(TRIM(g.lead_family_name), '') IS NOT NULL THEN named_struct(
            'given_name', NULLIF(TRIM(g.lead_given_name), ''),
            'family_name', NULLIF(TRIM(g.lead_family_name), ''),
            'orcid', CAST(NULL AS STRING),
            'role_start', CAST(NULL AS DATE),
            'affiliation', named_struct(
                'name', NULLIF(TRIM(g.lead_institution), ''),
                'country', NULLIF(TRIM(g.lead_country), ''),
                'ids', CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>)
            )
        ) END AS lead
    FROM brightfocus_grant_search_input g
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(TRIM(g.funder_award_id))))) % 9000000000 as id,
        NULLIF(TRIM(g.title), '') as display_name,
        NULLIF(TRIM(g.description), '') as description,
        f.funder_id,
        TRIM(g.funder_award_id) as funder_award_id,
        TRY_CAST(g.amount AS DOUBLE) as amount,
        CASE WHEN TRY_CAST(g.amount AS DOUBLE) IS NOT NULL THEN 'USD' END as currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,
        CASE WHEN LOWER(g.award_type) LIKE '%fellow%' THEN 'fellowship' ELSE 'research' END as funding_type,
        -- program + award type, e.g. "Alzheimer's Disease Research: Postdoctoral Fellowship"
        CONCAT_WS(': ', NULLIF(TRIM(g.program), ''), NULLIF(TRIM(g.award_type), '')) as funder_scheme,
        'brightfocus_grant_search' as provenance,
        TRY_TO_DATE(g.start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(g.end_date, 'yyyy-MM-dd') as end_date,
        YEAR(TRY_TO_DATE(g.start_date, 'yyyy-MM-dd')) as start_year,
        YEAR(TRY_TO_DATE(g.end_date, 'yyyy-MM-dd')) as end_year,
        g.lead as lead_investigator,
        CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) as co_lead_investigator,
        CASE WHEN g.lead IS NOT NULL THEN array(g.lead) END as investigators,
        g.landing_page_url as landing_page_url,
        CAST(NULL AS STRING) as doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(TRIM(g.funder_award_id))))) % 9000000000) as works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM parsed g
    CROSS JOIN src_funder f
    WHERE g.funder_award_id IS NOT NULL AND TRIM(g.funder_award_id) != ''
      AND g.excluded IS NULL  -- scope exclusions (see header)
)
