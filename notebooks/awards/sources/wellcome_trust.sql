-- Legacy mapping from CreateWellcomeAwards.ipynb, origin c3db0a32.
-- _change is runner metadata, never a raw column. Compare all 22 other columns null-safely.
WITH
-- Get Wellcome Trust funder from OpenAlex by explicit funder_id
wellcome_funder AS (
    SELECT
        funder_id,
        display_name,
        ror_id,
        doi
    FROM openalex.funders.funders
    WHERE funder_id = 4320311904  -- Wellcome Trust
),

-- Names rule (oxjob #3296): drop the team's titles (arc.sql's list) with the honours Wellcome prints (Sir, Dame, Lord, Lady),
-- stacked ("Prof Sir Magdi Yacoub"), and a nickname in brackets ("Dr Chui Man (Ruby) Chau"). A family name is what follows " - "
-- ("Dr Tippawan - Prapamontol"), else the last word with the particles before it ("van de Wiel"), joined by e, y or i to
-- the word before ("de Brito e Raimundo"). Scored on the 26,235 leads whose surname Wellcome gives (11 Dec): 98.5% right, the
-- misses double surnames with no particle.
wellcome_names_rule AS (
    SELECT '^((Dr|Prof|Professor|Associate Professor|A/Prof|A/Pr|Asst Prof|Assoc Prof|Mr|Ms|Mrs|Miss|Emeritus Professor|Emeritus Prof|Em/Prof|E/Prof|E/Pr|Adj/Prof|Adjunct Professor|Hon|Sir|Dame|Lord|Lady)\\.?\\s+)+' AS titles,
        '\\s*\\([^)]*\\)' AS nickname,
        '^(.+?)\\s+((?:(?:(?:da|de|di|do|du|dos|das|del|della|der|den|van|von|la|le|ten|ter|bin|binti|al|el|Da|De|Di|Do|Du|Dos|Das|Del|Della|Der|Den|Van|Von|La|Le|Ten|Ter|Bin|Binti|Al|El)\\s+)*\\S+\\s+(?:e|y|i)\\s+)?(?:(?:da|de|di|do|du|dos|das|del|della|der|den|van|von|la|le|ten|ter|bin|binti|al|el|Da|De|Di|Do|Du|Dos|Das|Del|Della|Der|Den|Van|Von|La|Le|Ten|Ter|Bin|Binti|Al|El)\\s+)*\\S+)$' AS given_family
),

-- Wellcome gives each lead's surname. A co-applicant who leads another grant under the same name takes that surname
-- (a name that always leads with one surname): Wellcome's own split, for 41% of co-applicants.
wellcome_lead_surnames AS (
    SELECT map_from_entries(collect_list(struct(k, s))) AS m
    FROM (
        SELECT lower(trim(regexp_replace(trim(regexp_replace(trim(w.lead_applicant_name), r.nickname, '')), r.titles, ''))) AS k,
            min(trim(w.applicant_surname)) AS s
        FROM wellcome_trust_input w CROSS JOIN wellcome_names_rule r
        WHERE nullif(trim(w.applicant_surname), '') IS NOT NULL AND w.lead_applicant_name <> 'No data available'
        GROUP BY 1
        HAVING count(DISTINCT trim(w.applicant_surname)) = 1 AND k <> ''
    )
),

-- Parse lead applicant name into given/family name
parsed_names AS (
    SELECT
        w.*,
        -- Lead applicant format varies: "Smith, John" or "John Smith"
        -- We have applicant_surname separately, so use that for family name
        w.applicant_surname as parsed_family_name,
        -- Extract given name by removing surname from full name
        CASE
            WHEN w.lead_applicant_name LIKE CONCAT(w.applicant_surname, ',%') THEN
                TRIM(SUBSTRING(w.lead_applicant_name, LENGTH(w.applicant_surname) + 2))
            WHEN w.lead_applicant_name LIKE CONCAT('% ', w.applicant_surname) THEN
                TRIM(SUBSTRING(w.lead_applicant_name, 1, LENGTH(w.lead_applicant_name) - LENGTH(w.applicant_surname) - 1))
            ELSE
                -- If pattern doesn't match, try to extract first name from lead_applicant_name
                CASE
                    WHEN INSTR(w.lead_applicant_name, ',') > 0 THEN
                        TRIM(SUBSTRING(w.lead_applicant_name, INSTR(w.lead_applicant_name, ',') + 1))
                    WHEN INSTR(w.lead_applicant_name, ' ') > 0 THEN
                        TRIM(SUBSTRING(w.lead_applicant_name, 1, INSTR(w.lead_applicant_name, ' ') - 1))
                    ELSE NULL
                END
        END as parsed_given_name,
        -- Other Applicant(s): "Dr A B, Prof C D" (up to 39, in no fixed order), titles removed, each once, the lead not repeated,
        -- Wellcome's placeholders ("Anonymised") left out
        transform(
            array_distinct(filter(transform(split(coalesce(w.other_applicants, ''), ','), x -> trim(regexp_replace(trim(regexp_replace(trim(x), r.nickname, '')), r.titles, ''))),
                x -> x <> '' AND lower(x) NOT IN ('anonymised', 'no data available') AND lower(x) <> lower(coalesce(trim(regexp_replace(trim(regexp_replace(trim(w.lead_applicant_name), r.nickname, '')), r.titles, '')), '')))),
            x -> named_struct('name', x, 'surname', try_element_at(ls.m, lower(x)))
        ) as co_applicants,
        r.titles as titles,
        r.nickname as nickname,
        r.given_family as given_family
    FROM wellcome_trust_input w
    CROSS JOIN wellcome_names_rule r
    CROSS JOIN wellcome_lead_surnames ls
),

awards_transformed AS (
    SELECT
        -- Generate unique ID: xxhash64 of funder_id:grant_ref (citable reference)
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(w.grant_ref)))) % 9000000000 as id,

        -- Display name = title
        RTRIM(w.title) as display_name,

        -- Description
        w.description as description,

        -- Funder info
        f.funder_id,
        w.grant_ref as funder_award_id,

        -- Amount in GBP
        TRY_CAST(w.amount AS DOUBLE) as amount,
        COALESCE(w.currency, 'GBP') as currency,

        -- Funder struct
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) as id,
            f.display_name,
            f.ror_id,
            f.doi
        ) as funder,

        -- Funding type - map from grant programme
        CASE
            WHEN LOWER(w.grant_programme) LIKE '%phd%' THEN 'fellowship'
            WHEN LOWER(w.grant_programme) LIKE '%studentship%' THEN 'fellowship'
            WHEN LOWER(w.grant_programme) LIKE '%fellowship%' THEN 'fellowship'
            WHEN LOWER(w.grant_programme) LIKE '%scholarship%' THEN 'fellowship'
            WHEN LOWER(w.grant_programme) LIKE '%training%' THEN 'training'
            WHEN LOWER(w.grant_programme) LIKE '%career%' THEN 'fellowship'
            WHEN LOWER(w.grant_programme) LIKE '%investigator%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%project%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%strategic%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%collaborative%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%seed%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%discovery%' THEN 'research'
            WHEN LOWER(w.grant_programme) LIKE '%equipment%' THEN 'infrastructure'
            WHEN LOWER(w.grant_programme) LIKE '%capital%' THEN 'infrastructure'
            WHEN LOWER(w.grant_programme) LIKE '%building%' THEN 'infrastructure'
            WHEN LOWER(w.grant_programme) LIKE '%open access%' THEN 'other'
            WHEN LOWER(w.grant_programme) LIKE '%vacation%' THEN 'fellowship'
            ELSE 'grant'
        END as funding_type,

        -- Funder scheme = grant programme
        w.grant_programme as funder_scheme,

        -- Provenance
        'wellcome_trust' as provenance,

        -- Dates
        TRY_TO_DATE(w.start_date, 'yyyy-MM-dd') as start_date,
        TRY_TO_DATE(w.end_date, 'yyyy-MM-dd') as end_date,
        YEAR(TRY_TO_DATE(w.start_date, 'yyyy-MM-dd')) as start_year,
        YEAR(TRY_TO_DATE(w.end_date, 'yyyy-MM-dd')) as end_year,

        -- Lead investigator
        -- the lead: Wellcome's surname, the given name without its title ("Dr Kyle" -> "Kyle"). "No data available" names no
        -- one: the lead keeps the grant's institution, without a name.
        CASE
            WHEN w.lead_applicant_name IS NOT NULL THEN
                struct(
                    CASE WHEN w.lead_applicant_name <> 'No data available' THEN nullif(trim(regexp_replace(regexp_replace(
                        concat(trim(regexp_replace(trim(w.parsed_given_name), w.nickname, '')), ' '), w.titles, ''), '\\s+-\\s*$', '')), '')
                        END as given_name,
                    CASE WHEN w.lead_applicant_name <> 'No data available' THEN w.parsed_family_name END as family_name,
                    CAST(NULL AS STRING) as orcid,
                    CAST(NULL AS DATE) as role_start,
                    struct(
                        w.recipient_org_name as name,
                        w.recipient_orgcountry as country,
                        CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) as ids
                    ) as affiliation
                )
            ELSE NULL
        END as lead_investigator,

        -- Wellcome has no co-lead role: its other applicants are investigators (below)
        CAST(NULL AS STRUCT<
            given_name:STRING,
            family_name:STRING,
            orcid:STRING,
            role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) as co_lead_investigator,

        -- Other Applicant(s), sorted (Wellcome reorders the list between editions: the award must not change with it). Family
        -- name: the surname Wellcome gives the same name as a lead (it knows " - " can sit inside a surname: "Knowles - Dixon"),
        -- else what follows " - ", else the names rule. A given name never ends in Wellcome's " - " ("baoyue - zhang"). No institution
        -- per co-applicant in Wellcome's file (the lead's org is the grant's). NULL when there are none, as before.
        CASE WHEN size(w.co_applicants) > 0 THEN sort_array(transform(w.co_applicants, p -> struct(
            CASE WHEN p.surname IS NOT NULL AND lower(right(p.name, length(p.surname) + 1)) = lower(concat(' ', p.surname))
                     THEN nullif(trim(regexp_replace(left(p.name, length(p.name) - length(p.surname)), '\\s+-\\s*$', '')), '')
                 WHEN p.name LIKE '% - %' THEN nullif(trim(substring_index(p.name, ' - ', 1)), '')
                 ELSE nullif(regexp_extract(p.name, w.given_family, 1), '') END as given_name,
            CASE WHEN p.surname IS NOT NULL AND lower(right(p.name, length(p.surname) + 1)) = lower(concat(' ', p.surname))
                     THEN right(p.name, length(p.surname))
                 WHEN p.name LIKE '% - %' THEN trim(substring_index(p.name, ' - ', -1))
                 ELSE coalesce(nullif(regexp_extract(p.name, w.given_family, 2), ''), p.name) END as family_name,
            CAST(NULL AS STRING) as orcid,
            CAST(NULL AS DATE) as role_start,
            CAST(NULL AS STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>) as affiliation
        ))) END as investigators,

        -- Landing page URL - Wellcome grants page
        CONCAT('https://wellcome.org/grant-funding/people-and-projects/grants-awarded?q=', w.grant_ref) as landing_page_url,

        -- No DOI for Wellcome grants
        CAST(NULL AS STRING) as doi,

        -- Works API URL
        concat('https://api.openalex.org/works?filter=awards.id:G', abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(w.grant_ref)))) % 9000000000) as works_api_url,

        -- Timestamps
        session.awards_timestamp as created_date,
        session.awards_timestamp as updated_date

    FROM parsed_names w
    CROSS JOIN wellcome_funder f
    WHERE w.grant_ref IS NOT NULL
      AND TRIM(w.grant_ref) != ''
      -- guard: the citable ref must never carry the 360Giving prefix
      AND w.grant_ref NOT LIKE '360G-%'
)
