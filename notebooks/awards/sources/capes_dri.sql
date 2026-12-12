-- CAPES DRI (capes_dri, p455): CAPES's open dataset "[2017 a 2025] Bolsistas dos Programas da Diretoria de Relações Internacionais"
-- (dadosabertos.capes.gov.br), one row per process number (ID_PROCESSO, 8888d.dddddd/yyyy-dd, the number papers cite), built 5 Aug
-- 2026 by scripts/local/capes_dri_to_s3.py: 35,499 processes of PrInt, PDSE, Ciência sem Fronteiras, BRAFITEC, COFECUB ... Mapped
-- from CreateCAPESDRIAwards.ipynb (never run; oxjob #2014 moves it here), with changes:
--   * amount and currency only where the currency is an ISO code (EUR, USD, BRL, GBP, CAD, AUD, SEK, DKK, CHF, NOK, JPY; 27,079 rows,
--     VL_TOTAL_RECEBIDO_MOEDA, the total received, summed by the fetcher over the process's lines when they share one currency).
--     1,858 rows (2020-21 starts) name the currency in Portuguese (EURO, REAL, DOLAR AMERICANO ...) with medians of 25 to 90, a different unit
--     from the ISO rows (EUR median 10,895): they get no amount; one row of 0 neither;
--   * no country on the institution: it is the beneficiary's origin institution, which is abroad for visiting professors
--     (Université Grenoble Alpes, Inria), so the file's constant 'Brazil' is not the institution's country.
--   * the title is the fetcher's label (programme, level, beneficiary, year; the dataset has no project title), as the Rome Prize
--     fellows' are, less its doubled prefix ('CAPES CAPES-PRINT ...' -> 'CAPES-PRINT ...', 10,993 rows);
--   * every process is an individual's scholarship (sandwich doctorate, visiting professor, postdoc ...): 'fellowship';
--   * no end date on the 7 rows that end before they start (a month or so early: typed dates).
WITH
capes_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320321091
),

raw_prepared AS (
    SELECT
        *,
        TRIM(funder_award_id) AS native_award_id,
        CASE WHEN UPPER(TRIM(currency)) IN ('EUR', 'USD', 'BRL', 'GBP', 'CAD', 'AUD', 'SEK', 'DKK', 'CHF', 'NOK', 'JPY')
              AND TRY_CAST(amount AS DOUBLE) > 0 THEN TRY_CAST(amount AS DOUBLE) END AS parsed_amount,
        TRY_TO_DATE(start_date_raw, 'yyyy-MM-dd') AS parsed_start_date,
        CASE WHEN TRY_TO_DATE(end_date_raw, 'yyyy-MM-dd') >= TRY_TO_DATE(start_date_raw, 'yyyy-MM-dd')
              OR TRY_TO_DATE(start_date_raw, 'yyyy-MM-dd') IS NULL THEN TRY_TO_DATE(end_date_raw, 'yyyy-MM-dd') END AS parsed_end_date
    FROM capes_dri_input
    WHERE funder_award_id IS NOT NULL
      AND TRIM(funder_award_id) != ''
),

awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.native_award_id)))) % 9000000000 AS id,
        NULLIF(regexp_replace(TRIM(g.title), '^CAPES CAPES-', 'CAPES-'), '') AS display_name,
        NULLIF(TRIM(g.description), '') AS description,
        f.funder_id,
        g.native_award_id AS funder_award_id,
        g.parsed_amount AS amount,
        CASE WHEN g.parsed_amount IS NOT NULL THEN UPPER(TRIM(g.currency)) END AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'fellowship' AS funding_type,
        NULLIF(TRIM(g.scheme), '') AS funder_scheme,
        'capes_dri' AS provenance,
        g.parsed_start_date AS start_date,
        g.parsed_end_date AS end_date,
        YEAR(g.parsed_start_date) AS start_year,
        YEAR(g.parsed_end_date) AS end_year,
        CASE
            WHEN NULLIF(TRIM(g.pi_family), '') IS NULL AND NULLIF(TRIM(g.institution), '') IS NULL THEN NULL
            ELSE struct(
                NULLIF(TRIM(g.pi_given), '') AS given_name,
                NULLIF(TRIM(g.pi_family), '') AS family_name,
                CAST(NULL AS STRING) AS orcid,
                g.parsed_start_date AS role_start,
                struct(
                    NULLIF(TRIM(g.institution), '') AS name,
                    CAST(NULL AS STRING) AS country,
                    CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
                ) AS affiliation
            )
        END AS lead_investigator,
        CAST(NULL AS STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE, affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>>>) AS investigators,
        NULLIF(TRIM(g.landing_page_url), '') AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        CONCAT('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(g.native_award_id)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM raw_prepared g
    CROSS JOIN capes_funder f
)
