-- US HHS TAGGS (hhs_taggs, p417): moved from the hand-run CreateHHSTaggsAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (hhs_taggs/hhs_taggs_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
-- One change from the notebook: its roll-up broke ties non-deterministically (MODE, MAX_BY on title length), so a re-run could
-- give a different scheme for an award with tied values (8 awards on 30 Nov). Ties now go to the lowest value (mode(x, true))
-- and the longest-then-last title: the replay then rebuilds raw exactly, and every nightly re-read writes nothing.
WITH
-- OPDIV -> OpenAlex funder map (runbook §2.3.2: never blanket-assign one funder).
-- Resolve every OPDIV, including ASPR, by funder ID.
funder_map AS (
    SELECT m.opdiv, f.funder_id, f.display_name, f.ror_id, f.doi
    FROM (VALUES
        ('SAMHSA',  4320332164),
        ('IHS',     4320332207),
        ('CMS',     4320332205),
        ('DHHS/OS', 4320306085),
        ('ASPR',    1724715131)
    ) AS m(opdiv, funder_id)
    JOIN openalex.funders.funders f ON f.funder_id = m.funder_id
),

-- Parse action-level fields defensively
actions AS (
    SELECT
        opdiv,
        UPPER(TRIM(award_number)) AS award_number,
        NULLIF(TRIM(award_title), '') AS award_title,
        NULLIF(TRIM(aln), '') AS aln,
        NULLIF(TRIM(assistance_listing), '') AS assistance_listing,
        NULLIF(TRIM(award_class_type), '') AS award_class_type,
        NULLIF(TRIM(state), '') AS state,
        NULLIF(TRIM(legal_entity_name), '') AS legal_entity_name,
        TRY_CAST(REGEXP_REPLACE(award_amount, '[$,()]', '') AS DOUBLE)
          * CASE WHEN award_amount LIKE '%(%' THEN -1 ELSE 1 END AS amount_signed,
        COALESCE(
            TRY_TO_DATE(action_date, 'M/d/yyyy'),
            TRY_TO_DATE(action_date, 'MM/dd/yyyy')
        ) AS action_dt,
        TRY_CAST(budget_year AS INT) AS budget_yr
    FROM hhs_taggs_input
    WHERE award_number IS NOT NULL AND TRIM(award_number) != ''
),

-- Roll obligation actions up to award level
awards_rolled AS (
    SELECT
        opdiv,
        award_number,
        max_by(award_title, named_struct('len', LENGTH(award_title), 'title', award_title)) AS award_title,
        mode(assistance_listing, true) AS assistance_listing,
        mode(award_class_type, true) AS award_class_type,
        mode(legal_entity_name, true) AS recipient_name,
        mode(state, true) AS recipient_state,
        SUM(amount_signed) AS total_obligated,
        -- start only when the award's budget-period-1 action is in-window;
        -- otherwise NULL (the true start predates the FY2022-26 export window)
        MIN(CASE WHEN budget_yr = 1 THEN action_dt END) AS start_dt,
        MIN(action_dt) AS first_action_dt,
        MAX(action_dt) AS last_action_dt,
        COUNT(*) AS n_actions
    FROM actions
    GROUP BY opdiv, award_number
),

-- Research/discretionary scope (see header): competitively awarded classes only
awards_scoped AS (
    SELECT * FROM awards_rolled
    WHERE award_class_type IN ('DISCRETIONARY', 'COOPERATIVE AGREEMENT')
),

awards_transformed AS (
    SELECT
        -- Unique ID from funder_id : native award number
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(a.award_number)))) % 9000000000 as id,

        a.award_title as display_name,

        -- TAGGS export has no abstract/description
        CAST(NULL AS STRING) as description,

        f.funder_id,
        a.award_number as funder_award_id,

        -- Sum of signed obligations in the FY2022-26 window; NULL when <= 0
        CASE WHEN a.total_obligated > 0 THEN a.total_obligated END as amount,
        'USD' as currency,

        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        'grant' as funding_type,

        -- Scheme = Assistance Listing (CFDA) program name
        a.assistance_listing as funder_scheme,

        'hhs_taggs' as provenance,

        a.start_dt as start_date,
        CAST(NULL AS DATE) as end_date,
        YEAR(a.start_dt) as start_year,
        CAST(NULL AS INT) as end_year,

        -- PI not published in the TAGGS search export -> NULL by design
        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as lead_investigator,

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

        -- TAGGS detail pages need a ProgOfficeCode the export doesn't carry
        CAST(NULL AS STRING) as landing_page_url,

        CAST(NULL AS STRING) as doi,

        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(a.award_number)))) % 9000000000) as works_api_url,

        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date,

        -- Helper columns (not inserted into openalex_awards_raw)
        a.opdiv,
        a.award_class_type,
        a.recipient_name,
        a.recipient_state,
        a.n_actions,
        a.first_action_dt,
        a.last_action_dt

    FROM awards_scoped a
    JOIN funder_map f ON f.opdiv = a.opdiv
)
