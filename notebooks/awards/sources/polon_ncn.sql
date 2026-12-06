-- NCN grants from Poland's POLON registry (polon_ncn, p32; IAMHRF item 4). One row per NCN registration number (UMO number,
-- e.g. 2018/29/B/HS1/02676), built by scripts/local/polon_ncn_to_s3.py from RAD-on's open projects API: the English title and
-- summary where the registry has them (else the Polish ones), dates, the PLN amount, the project leader (with ORCID) and the
-- leader's institution. The id is the one a paper-side grant with the bare number already has (funder id and lower-case
-- number), so such a grant keeps its id and shows the registry's record. It ranks as NCN's own data (rank 1), like ncbr from
-- the same registry. NCN's ranking lists (ncn_ranking_lists) stay as they are.
-- In the 3 Dec 2026 pull, 9,472 of NCN's 21,841 registry grants carry an English summary and 12,141 an English title; the file
-- marks each text's language (title_lang, description_lang: en or pl). No text is translated.
WITH polon_ncn_language AS (
    -- THE SWITCH (one line; Rohan + Kyle): true = English where the registry has it, else NCN's Polish text; false = English only
    SELECT true AS polish_when_no_english
),
polon_ncn_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320322511  -- Narodowe Centrum Nauki
),
src AS (
    SELECT
        trim(g.funder_award_id) AS funder_award_id,
        CASE WHEN g.title_lang = 'en' OR (g.title_lang = 'pl' AND l.polish_when_no_english) THEN nullif(trim(g.title), '') END AS title,
        CASE WHEN g.description_lang = 'en' OR (g.description_lang = 'pl' AND l.polish_when_no_english)
             THEN nullif(trim(g.description), '') END AS description,
        CASE WHEN TRY_CAST(g.amount AS DOUBLE) > 0 THEN TRY_CAST(g.amount AS DOUBLE) END AS amount,
        TRY_TO_DATE(g.start_date_raw, 'yyyy-MM-dd') AS start_date,
        TRY_TO_DATE(g.end_date_raw, 'yyyy-MM-dd') AS end_date,
        nullif(trim(g.pi_given), '') AS pi_given,
        nullif(trim(g.pi_family), '') AS pi_family,
        CASE WHEN upper(trim(g.pi_orcid)) RLIKE '^[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$'
             THEN concat('https://orcid.org/', upper(trim(g.pi_orcid))) END AS pi_orcid,
        nullif(trim(g.institution), '') AS institution,
        nullif(trim(g.scheme), '') AS scheme
    FROM polon_ncn_input g
    CROSS JOIN polon_ncn_language l
    WHERE g.funder_award_id RLIKE '^[0-9]{4}/[0-9]{2}/[A-Z]{1,2}/[A-Z]{2,3}[0-9]{1,2}/[0-9]{5}$'
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.funder_award_id)))) % 9000000000 AS id,
        s.title AS display_name,
        s.description,
        f.funder_id,
        s.funder_award_id,
        s.amount,
        CASE WHEN s.amount IS NOT NULL THEN 'PLN' END AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'grant' AS funding_type,
        s.scheme AS funder_scheme,
        'polon_ncn' AS provenance,
        s.start_date,
        s.end_date,
        YEAR(s.start_date) AS start_year,
        YEAR(s.end_date) AS end_year,
        CASE WHEN s.pi_family IS NOT NULL OR s.institution IS NOT NULL THEN
            struct(
                CASE WHEN s.pi_family IS NOT NULL THEN s.pi_given END AS given_name,
                s.pi_family AS family_name,
                CASE WHEN s.pi_family IS NOT NULL THEN s.pi_orcid END AS orcid,
                CAST(NULL AS DATE) AS role_start,
                struct(
                    s.institution AS name,
                    CASE WHEN s.institution IS NOT NULL THEN 'Poland' END AS country,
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
        CAST(NULL AS STRING) AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.funder_award_id)))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM src s
    CROSS JOIN polon_ncn_funder f
)
