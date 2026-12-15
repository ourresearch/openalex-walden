-- keying: reference   (a GtR reference names one project, whatever funder it is filed under: award_source_rank.NATIVE_LOADERS; oxjob #2014)
-- Gateway to Research projects (UKRI's councils and Innovate UK), from openalex-ingest gtr_awards (monthly, day 1).
-- Ported from CreateGTRProjectAwards.ipynb (via the 3 Nov GtR kit): the PI's names and ORCID, and every PI, fellow and
-- co-investigator in the fetcher's sorted order. Ids and keys as the notebook made them.
WITH
-- Map grant ID prefix directly to OpenAlex funder_id
-- Using explicit funder_ids avoids alternate_title collisions (e.g., "NERC" matching both
-- Natural Environment Research Council AND Sight Research UK which was formerly
-- "National Eye Research Centre")
prefix_to_funder AS (
    SELECT * FROM (VALUES
        ('EP/', 4320334627),  -- EPSRC
        ('MR/', 4320334626),  -- MRC
        ('ST/', 4320334632),  -- STFC
        ('BB/', 4320334629),  -- BBSRC
        ('NE/', 4320334631),  -- NERC
        ('ES/', 4320334630),  -- ESRC
        ('AH/', 4320334609)   -- AHRC
    ) AS t(prefix, funder_id)
),

-- Get OpenAlex funder records for UK research councils using explicit funder_ids
funders AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id IN (
        4320334609,  -- Arts and Humanities Research Council (AHRC)
        4320334629,  -- Biotechnology and Biological Sciences Research Council (BBSRC)
        4320334627,  -- Engineering and Physical Sciences Research Council (EPSRC)
        4320334630,  -- Economic and Social Research Council (ESRC)
        4320334626,  -- Medical Research Council (MRC)
        4320334631,  -- Natural Environment Research Council (NERC)
        4320334632,  -- Science and Technology Facilities Council (STFC)
        4320335087   -- Innovate UK
    )
),

-- List of council names for identifying programmes vs standard council grants
council_names AS (
    SELECT explode(array(
        'AHRC', 'BBSRC', 'EPSRC', 'ESRC', 'MRC', 'NERC', 'STFC', 'Innovate UK',
        'Arts and Humanities Research Council',
        'Biotechnology and Biological Sciences Research Council',
        'Engineering and Physical Sciences Research Council',
        'Economic and Social Research Council',
        'Medical Research Council',
        'Natural Environment Research Council',
        'Science and Technology Facilities Council'
    )) AS council_name
),

-- The investigators: everyone whose best GtR role is PI, fellow, co-investigator or researcher co-investigator, in the
-- file's order (so the PI comes first). Project managers (PM_PER) and named researchers (RESEARCH_PER) stay in the S3 file
-- only. An ORCID is kept as https://orcid.org/<iD> when GtR's value is well formed, else NULL.
people AS (
    SELECT
        g.*,
        CASE WHEN upper(regexp_replace(trim(g.pi_orcid), '(?i)^(https?://)?(www[.])?orcid[.]org/', ''))
                  RLIKE '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$'
             THEN concat('https://orcid.org/', upper(regexp_replace(trim(g.pi_orcid), '(?i)^(https?://)?(www[.])?orcid[.]org/', '')))
        END AS pi_orcid_url,
        filter(transform(g.persons, p -> named_struct(
            'person_id', p.person_id, 'role', p.role, 'given_name', p.given_name, 'family_name', p.family_name,
            'orcid', CASE WHEN upper(regexp_replace(trim(p.orcid), '(?i)^(https?://)?(www[.])?orcid[.]org/', ''))
                               RLIKE '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$'
                          THEN concat('https://orcid.org/', upper(regexp_replace(trim(p.orcid), '(?i)^(https?://)?(www[.])?orcid[.]org/', '')))
                     END)),
            p -> p.role IN ('PI_PER', 'FELLOW_PER', 'COI_PER', 'RESEARCH_COI_PER') AND p.family_name IS NOT NULL
        ) AS named_investigators
    FROM gateway_to_research_input g
),

-- Parse grant reference to extract funder and programme
parsed AS (
    SELECT
        g.*,
        -- Extract prefix (e.g., "EP/" from "EP/Y036530/1")
        CASE
            WHEN g.grant_reference IS NOT NULL AND LENGTH(g.grant_reference) >= 3
            THEN CONCAT(SUBSTRING(g.grant_reference, 1, 2), '/')
            ELSE NULL
        END as grant_prefix,

        -- Determine if lead_funder is a council name or a programme name
        -- If it's NOT a council name, it's a programme (UKRI FLF, GCRF, etc.)
        CASE
            WHEN g.lead_funder IN (SELECT council_name FROM council_names)
            THEN NULL  -- Standard council grant, no special programme
            ELSE g.lead_funder  -- This is a programme name
        END as programme
    FROM people g
    WHERE g.grant_reference IS NOT NULL
),

-- Join to get funder_id from grant prefix or lead_funder
with_funder AS (
    SELECT
        p.*,
        -- Use prefix to determine funder_id, fall back to lead_funder matching
        COALESCE(
            ptf.funder_id,
            CASE
                WHEN p.lead_funder = 'Innovate UK' THEN 4320335087
                WHEN p.lead_funder LIKE '%EPSRC%' THEN 4320334627
                WHEN p.lead_funder LIKE '%MRC%' THEN 4320334626
                WHEN p.lead_funder LIKE '%BBSRC%' THEN 4320334629
                WHEN p.lead_funder LIKE '%NERC%' THEN 4320334631
                WHEN p.lead_funder LIKE '%ESRC%' THEN 4320334630
                WHEN p.lead_funder LIKE '%AHRC%' THEN 4320334609
                WHEN p.lead_funder LIKE '%STFC%' THEN 4320334632
                ELSE NULL
            END
        ) as matched_funder_id
    FROM parsed p
    LEFT JOIN prefix_to_funder ptf ON p.grant_prefix = ptf.prefix
),

-- Final join with funders
awards_transformed AS (
    SELECT
        -- Generate unique ID using xxhash64 of funder_id:grant_reference
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.grant_reference)))) % 9000000000 as id,

        -- Display name = project title
        g.title as display_name,

        -- Description = abstract
        g.abstract as description,

        -- Funder info
        f.funder_id,
        g.grant_reference as funder_award_id,

        -- Funding amount
        CAST(g.amount AS DOUBLE) as amount,
        'GBP' as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Map grant_category to funding_type
        CASE
            WHEN g.grant_category = 'Research Grant' THEN 'research'
            WHEN g.grant_category = 'Fellowship' THEN 'fellowship'
            WHEN g.grant_category = 'Training Grant' THEN 'training'
            WHEN g.grant_category = 'Studentship' THEN 'studentship'
            WHEN g.grant_category = 'Vouchers' THEN 'voucher'
            WHEN g.grant_category IS NULL THEN NULL
            ELSE LOWER(REPLACE(g.grant_category, ' ', '_'))
        END as funding_type,

        -- Programme name as funder_scheme (UKRI FLF, GCRF, etc.) or NULL
        g.programme as funder_scheme,

        -- Provenance
        'gateway_to_research' as provenance,

        -- Dates
        -- start_year/end_year are nulled when start is more than one year
        -- in the future. GTR carries draft project records pre-dated to
        -- 2028+; see plans/awards/how-to-add-a-funder.md
        -- "Future-dated start/end years".
        CAST(g.start_date AS DATE) as start_date,
        CAST(g.end_date AS DATE) as end_date,
        CASE WHEN YEAR(g.start_date) > YEAR(current_date()) + 1
             THEN NULL
             ELSE YEAR(g.start_date)
        END as start_year,
        CASE WHEN YEAR(g.start_date) > YEAR(current_date()) + 1
             THEN NULL
             ELSE YEAR(g.end_date)
        END as end_year,

        -- Lead investigator: the project's PI (GtR PI_PER), affiliated with the lead organisation
        CASE
            WHEN g.pi_family_name IS NOT NULL THEN
                struct(
                    g.pi_given_name as given_name,
                    g.pi_family_name as family_name,
                    g.pi_orcid_url as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        g.lead_org_name as name,
                        'United Kingdom' as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- GtR has no co-lead role; co-investigators are listed in investigators
        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,

        -- Every investigator, PI first. Only the PI carries an affiliation (GtR names no organisation per co-investigator).
        CASE
            WHEN size(g.named_investigators) > 0 THEN
                transform(g.named_investigators, p -> struct(
                    p.given_name as given_name,
                    p.family_name as family_name,
                    p.orcid as orcid,
                    CAST(NULL AS DATE) as role_start,
                    CASE WHEN p.person_id <=> g.pi_id THEN struct(
                        g.lead_org_name as name,
                        'United Kingdom' as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) END as affiliation
                ))
            ELSE NULL
        END as investigators,

        -- Landing page URL
        CONCAT('https://gtr.ukri.org/projects?ref=', g.grant_reference) as landing_page_url,

        -- No DOI for GTR grants
        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.grant_reference)))) % 9000000000) as works_api_url,

        -- Timestamps
        session.awards_timestamp as created_date,
        session.awards_timestamp as updated_date

    FROM with_funder g
    JOIN funders f ON g.matched_funder_id = f.funder_id
    WHERE g.matched_funder_id IS NOT NULL
)
