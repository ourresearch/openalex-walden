-- Movember (F4320310747): one award per funded program on Movember's report cards (us.movember.com/report-cards), fetched by
-- scripts/local/movember_to_s3.py (IAMHRF ask 6, 3 Dec 2026). funder_award_id is Movember's own report card id (the number in
-- the card's URL). Those ids are 1-4 digits, so openalex.common.is_usable_award_id (under 5 characters) keeps the PDF award tagger
-- from searching papers for them: a replay on 3 Dec found 108 hits in 58 Movember papers, nearly all page numbers, dates or other
-- funders' numbers. Fields are Movember's own; nothing is estimated:
--   amount/currency: "Movember Funding to Date" only when it reads "<currency> <number>" with a currency Movember funds in (two
--     cards write GDP and CAN, which are no currency, and get none); a card that shows a global program total ("Global funding
--     AUD equivalent ...", shared by every country card of that program) gets no amount.
--   start_year: the year of "Project start date" (month and year on the card, so start_date stays empty).
--   end_year: the year of a status that reads "(Project) Completed <month> <year>" (no card gives an end date).
--   lead_investigator: no person is published; the affiliation is "Implemented by" (Movember itself for programs it runs),
--     with no country (the card's Country is where the program runs, not where the partner is).
--   description: "What we seek to achieve", then "About the project", each under Movember's own heading. Kyle's yes of 16 Dec 2026
--     (oxjob #2014): show the text, link back to the card (landing_page_url), and take it down if Movember objects.
WITH
movember_funder AS (
    SELECT CAST(funder_id AS BIGINT) AS funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders WHERE funder_id = 4320310747
),
movember_cards AS (
    SELECT
        TRIM(g.report_card_id) AS funder_award_id,
        NULLIF(TRIM(g.title), '') AS title,
        NULLIF(TRIM(g.aim), '') AS aim,
        NULLIF(TRIM(g.about), '') AS about,
        CASE WHEN TRY_CAST(g.amount AS DECIMAL(18,2)) > 0
              AND g.currency IN ('AUD', 'CAD', 'CHF', 'CZK', 'DKK', 'EUR', 'GBP', 'HKD', 'NOK', 'NZD', 'SEK', 'SGD', 'USD', 'ZAR')
             THEN TRY_CAST(g.amount AS DECIMAL(18,2)) END AS amount,
        NULLIF(TRIM(g.category), '') AS category,
        CAST(NULLIF(regexp_extract(coalesce(g.start_text, ''), '((19|20)[0-9]{2})$', 1), '') AS INT) AS start_year_raw,
        CAST(NULLIF(regexp_extract(coalesce(g.status, ''), '^(Project )?Completed( [A-Za-z]+)? ((19|20)[0-9]{2})$', 3), '') AS INT)
            AS end_year_raw,
        NULLIF(TRIM(g.implemented_by), '') AS implemented_by,
        g.currency,
        g.url
    FROM movember_report_cards_input g
    WHERE g.report_card_id RLIKE '^[0-9]+$'
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(c.funder_award_id)))) % 9000000000 AS id,
        c.title AS display_name,
        NULLIF(concat_ws('\n\n',
            CASE WHEN c.aim IS NOT NULL THEN CONCAT('What we seek to achieve: ', c.aim) END,
            CASE WHEN c.about IS NOT NULL THEN CONCAT('About the project: ', c.about) END), '') AS description,
        f.funder_id,
        c.funder_award_id,
        c.amount,
        CASE WHEN c.amount IS NOT NULL THEN c.currency END AS currency,
        struct(CONCAT('https://openalex.org/F', f.funder_id) AS id, f.display_name, f.ror_id, f.doi) AS funder,
        'grant' AS funding_type,
        c.category AS funder_scheme,
        'movember_report_cards' AS provenance,
        CAST(NULL AS DATE) AS start_date,
        CAST(NULL AS DATE) AS end_date,
        CASE WHEN c.start_year_raw BETWEEN 2003 AND YEAR(current_date()) + 1 THEN c.start_year_raw END AS start_year,
        CASE WHEN c.end_year_raw BETWEEN 2003 AND YEAR(current_date()) + 10
              AND (c.start_year_raw IS NULL OR c.end_year_raw >= c.start_year_raw) THEN c.end_year_raw END AS end_year,
        CASE WHEN c.implemented_by IS NOT NULL THEN
            struct(
                CAST(NULL AS STRING) AS given_name,
                CAST(NULL AS STRING) AS family_name,
                CAST(NULL AS STRING) AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    c.implemented_by AS name,
                    CAST(NULL AS STRING) AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,
        c.url AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(c.funder_award_id)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM movember_cards c
    CROSS JOIN movember_funder f
)
