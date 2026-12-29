-- The grant lists that funders register with Europe PMC (Kyle, 15 Dec 2026), read from the newest object under
-- s3://openalex-ingest/awards/europepmc_grants/, written by europepmc_grants_awards.py (oxjob #3524; it goes to
-- notebooks/awards/fetchers/lib/ with the fetch job): one row per funder and grant number, the funder named on the row.
-- Took over bhf_europepmc_grist, diabetes_uk_europepmc_grist and india_alliance_europepmc_grist: same ids, same fields.
-- A grant another of our records already serves under another spelling of its number takes that number (numbered), so both records sit
-- on one grant; one that another funder's feed serves is left out (elsewhere).
-- created_date and updated_date are the run timestamp.
WITH
src_funder AS (
    SELECT funder_id, display_name, ror_id, doi
    FROM openalex.funders.funders
),

-- Active ROR records' names (no acronyms), lower case without punctuation, with their country, parents and children.
ror_names AS (
    SELECT DISTINCT r.id AS ror, get(r.locations, 0).geonames_details.country_code AS country,
        trim(regexp_replace(lower(n.value), '[\\p{P}\\p{S}\\s]+', ' ')) AS name,
        transform(filter(r.relationships, x -> x.type IN ('parent', 'child')), x -> x.id) AS family
    FROM openalex.institutions.ror r LATERAL VIEW explode(r.names) t AS n
    WHERE r.status = 'active' AND NOT array_contains(n.types, 'acronym')
),

-- One row per person, in the file's order (the lead first).
people AS (
    SELECT g.funder_id, g.funder_award_id, t.pos, t.p.*
    FROM europepmc_grants_input g
    LATERAL VIEW posexplode(from_json(g.people_json, 'ARRAY<STRUCT<given_name:STRING, family_name:STRING, title:STRING, orcid:STRING, institution:STRING, institution_ror:STRING>>')) t AS pos, p
),

-- The ROR ids we keep, with their country. Europe PMC puts some ids on the wrong institution (since autumn 2026 University College
-- London has Oxford's). An id is left out when the name is exactly that of one other active record in the same country, neither its
-- parent nor its child; the Nightly then matches the name.
asserted AS (
    SELECT p.institution, p.institution_ror, max(a.country) AS country,
        count(DISTINCT o.ror) = 1 AND max(o.ror) <> p.institution_ror
          AND NOT coalesce(array_contains(max(o.family), p.institution_ror), false) AS wrong
    FROM (SELECT DISTINCT institution, institution_ror FROM people WHERE institution_ror IS NOT NULL) p
    LEFT JOIN ror_names a ON a.ror = p.institution_ror
    LEFT JOIN ror_names o ON o.country = a.country AND o.name = trim(regexp_replace(lower(p.institution), '[\\p{P}\\p{S}\\s]+', ' '))
    GROUP BY p.institution, p.institution_ror
),

-- The country lets the Nightly drop a name match in another country ("University of Newcastle" is also one in Australia).
investigators AS (
    SELECT p.funder_id, p.funder_award_id,
        transform(array_sort(collect_list(named_struct('pos', p.pos, 'person', named_struct(
            'given_name', NULLIF(TRIM(p.given_name), ''),
            'family_name', NULLIF(TRIM(p.family_name), ''),
            'orcid', CONCAT('https://orcid.org/', p.orcid),
            'role_start', CAST(NULL AS DATE),
            'affiliation', named_struct(
                'name', NULLIF(TRIM(p.institution), ''),
                'country', a.country,   -- right even when the id is wrong: its name is a record's in the same country
                'ids', CASE WHEN p.institution_ror IS NOT NULL AND NOT coalesce(a.wrong, false)
                            THEN array(named_struct('id', p.institution_ror, 'type', 'ror', 'asserted_by', 'funder'))
                            ELSE CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) END
            )
        )))), x -> x.person) AS people
    FROM people p
    LEFT JOIN asserted a ON a.institution <=> p.institution AND a.institution_ror = p.institution_ror
    GROUP BY p.funder_id, p.funder_award_id
),

-- Funders that write a number with or without an ending (G0401527 / G0401527/1), as in nightly_grants/lib/number_endings.py, which joins the
-- numbers papers write (test_number_endings.py compares the two). Group 1 is the number without it: base, below.
endings AS (
    SELECT * FROM VALUES
        (4320334626, '^(g[0-9]{6,7}|g[0-9]{2,3}/[0-9]{2,4}|mr/[a-z][0-9]{5}[0-9x])( |-e[0-9]{2})?/[0-9]{1,2}$'),
        (4320319992, '^([a-z]{2}/[0-9]{2}/[0-9]{1,3})/[0-9]{4,5}$'),
        (4320320084, '^([0-9]{3})/[0-9]{2}$')
    AS t(funder_id, pattern)
),

our_numbers AS (
    SELECT DISTINCT r.funder_id, TRIM(r.funder_award_id) AS our_number, r.start_date,
        coalesce(nullif(regexp_extract(lower(TRIM(r.funder_award_id)), e.pattern, 1), ''), lower(TRIM(r.funder_award_id))) AS base
    FROM openalex.awards.openalex_awards_raw r
    JOIN endings e ON e.funder_id = r.funder_id
    WHERE (r.provenance = 'gateway_to_research' AND r.start_date IS NOT NULL) OR r.provenance IN ('bhf_annual_reports', 'ms_society_grants')
),

registered_numbers AS (
    SELECT g.funder_id, g.funder_award_id, e.funder_id AS with_endings, lower(TRIM(g.funder_award_id)) AS number, TRY_TO_DATE(g.start_date, 'yyyy-MM-dd') AS start_date,
        coalesce(nullif(regexp_extract(lower(TRIM(g.funder_award_id)), e.pattern, 1), ''), lower(TRIM(g.funder_award_id))) AS base
    FROM europepmc_grants_input g
    LEFT JOIN endings e ON e.funder_id = CAST(g.funder_id AS BIGINT)
),

-- The number each grant is loaded under: ours, when it is the same one or one of the two leaves the ending out and they start within a
-- month of each other. Gateway to Research may list only a later part (G0401232/2, 2008); the MRC's G0401232 (2005) is then a grant of its own.
-- Where two parts are listed (/01, /02), on either side, a number without an ending can't be told apart from them: each keeps its own.
claimed AS (
    SELECT g.funder_id, g.funder_award_id, g.number, g.base,
        min(CASE WHEN lower(o.our_number) = g.number THEN o.our_number END) AS same_number,
        min(o.our_number) AS our_number,
        count(DISTINCT lower(o.our_number)) AS ours,
        count(CASE WHEN g.number <> g.base THEN 1 END) OVER (PARTITION BY g.funder_id, g.base) AS parts
    FROM registered_numbers g
    LEFT JOIN our_numbers o ON o.funder_id = g.with_endings AND o.base = g.base
        AND (lower(o.our_number) = g.number
            OR (g.number = g.base OR lower(o.our_number) = o.base)
                AND coalesce(abs(datediff(o.start_date, g.start_date)) <= 31, o.start_date IS NULL))
    GROUP BY g.funder_id, g.funder_award_id, g.number, g.base
),

load_numbers AS (
    SELECT funder_id, funder_award_id, number,
        coalesce(same_number, CASE WHEN ours = 1 AND (number = base OR parts = 1) THEN our_number END, TRIM(funder_award_id)) AS load_number
    FROM claimed
),

numbered AS (
    SELECT funder_id, funder_award_id, load_number
    FROM load_numbers
    QUALIFY row_number() OVER (PARTITION BY funder_id, lower(load_number) ORDER BY lower(load_number) <> number, funder_award_id) = 1   -- one grant a number
),

-- Grants another funder's feed serves under the same number: NIHR's that are filed under the Department of Health and Social Care, which
-- commissions them, and grants of two research councils.
elsewhere AS (
    SELECT DISTINCT funder_id, provenance, lower(TRIM(funder_award_id)) AS number, lower(TRIM(display_name)) AS title
    FROM openalex.awards.openalex_awards_raw
    WHERE provenance = 'nihr_ods_dhsc' OR provenance = 'gateway_to_research' AND start_date IS NOT NULL
),

awards_transformed AS (
SELECT
    abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(n.load_number)))) % 9000000000 as id,
    NULLIF(TRIM(g.title), '') as display_name,
    NULLIF(TRIM(g.abstract), '') as description,
    f.funder_id,
    n.load_number as funder_award_id,
    TRY_CAST(g.amount AS DOUBLE) as amount,
    CASE WHEN TRY_CAST(g.amount AS DOUBLE) IS NOT NULL THEN NULLIF(TRIM(g.currency), '') END as currency,
    struct(
        CONCAT('https://openalex.org/F', f.funder_id) as id,
        f.display_name,
        f.ror_id,
        f.doi
    ) as funder,
    g.funding_type as funding_type,
    NULLIF(TRIM(g.award_type), '') as funder_scheme,
    'europepmc_grants' as provenance,
    TRY_TO_DATE(g.start_date, 'yyyy-MM-dd') as start_date,
    TRY_TO_DATE(g.end_date, 'yyyy-MM-dd') as end_date,
    TRY_CAST(g.start_year AS INT) as start_year,
    TRY_CAST(g.end_year AS INT) as end_year,
    try_element_at(i.people, 1) as lead_investigator,
    try_element_at(i.people, 2) as co_lead_investigator,
    i.people as investigators,
    g.landing_page_url as landing_page_url,
    CAST(NULL AS STRING) as doi,
    concat('https://api.openalex.org/works?filter=awards.id:G',
           abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(n.load_number)))) % 9000000000) as works_api_url,
    session.awards_timestamp as created_date,
    session.awards_timestamp as updated_date
FROM europepmc_grants_input g
JOIN numbered n ON n.funder_id = g.funder_id AND n.funder_award_id = g.funder_award_id
LEFT JOIN src_funder f ON f.funder_id = CAST(g.funder_id AS BIGINT)   -- a funder no longer in the registry: the row is invalid and the run says so
LEFT JOIN investigators i ON i.funder_id = g.funder_id AND i.funder_award_id = g.funder_award_id
LEFT ANTI JOIN elsewhere e ON e.number = LOWER(TRIM(g.funder_award_id)) AND e.funder_id <> f.funder_id
    AND (e.provenance = 'nihr_ods_dhsc' AND f.funder_id = 4320319990 OR e.title = LOWER(TRIM(g.title)))
WHERE NULLIF(TRIM(g.funder_award_id), '') IS NOT NULL
)
