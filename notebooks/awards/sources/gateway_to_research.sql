-- keying: reference   (a GtR reference names one project, whatever funder it is filed under: award_source_rank.NATIVE_LOADERS; oxjob #2014)
-- Gateway to Research projects (UKRI's councils and Innovate UK), from openalex-ingest gtr_awards (monthly, day 1).
-- Ported from CreateGTRProjectAwards.ipynb (via the 3 Nov GtR kit): the PI's names and ORCID, and every PI, fellow and
-- co-investigator in the fetcher's sorted order. Ids and keys as the notebook made them.
-- The monthly file leaves projects out (GtR's API listed 158,710 on 3 Nov 2026, about 16,000 short of what our files hold) and gives
-- some no investigator, so every file we have is read, the laptop's January and May 2026 ones too, and for each project the latest
-- file that has it, or its investigators, wins (oxjob #3585). An older file never replaces what a newer one gave.
WITH
january AS (
    SELECT * FROM read_files('s3://openalex-ingest/awards/gtr/gtr_projects.2026-05-15.bak.parquet', format => 'parquet')
),
files AS (
    SELECT ingested_at AS fetched, lower(grant_reference) AS reference, grant_reference, title, abstract, grant_category, lead_funder, amount, start_date, end_date, lead_org_name,
        pi_id, pi_given_name, pi_family_name, pi_orcid,
        transform(persons, p -> struct(p.person_id, p.role, p.given_name, p.family_name, p.orcid)) AS persons
    FROM gateway_to_research_input
    UNION ALL
    SELECT ingested_at, lower(grant_reference), grant_reference, title, abstract, grant_category, lead_funder, amount, start_date, end_date, lead_org_name,
        pi_id, pi_given_name, pi_family_name, pi_orcid,
        transform(persons, p -> struct(p.person_id, p.role, p.given_name, p.family_name, p.orcid)) AS persons
    FROM read_files('s3://openalex-ingest/awards/gateway_to_research/*.parquet', format => 'parquet')
    WHERE ingested_at < (SELECT max(ingested_at) FROM gateway_to_research_input)
    UNION ALL   -- these two kept each PI's GtR id and lost the name, and '1' and '2' sort before any fetch time
    SELECT '2', lower(grant_reference), grant_reference, title, abstract, grant_category, lead_funder, amount, start_date, end_date, lead_org_name, pi_id, NULL, NULL, NULL, array()
    FROM read_files('s3://openalex-ingest/awards/gtr/gtr_projects.parquet', format => 'parquet')
    UNION ALL
    SELECT '1', lower(grant_reference), grant_reference, title, abstract, grant_category, lead_funder, amount, start_date, end_date, lead_org_name, pi_id, NULL, NULL, NULL, array()
    FROM january
),
latest AS (
    SELECT reference, max_by(struct(grant_reference, title, abstract, grant_category, lead_funder, amount, start_date, end_date, lead_org_name), struct(fetched, title, start_date)) AS project,
        max_by(struct(pi_id, pi_given_name, pi_family_name, pi_orcid, persons), struct(fetched, pi_id)) FILTER (WHERE pi_id IS NOT NULL
            OR exists(persons, p -> p.role IN ('PI_PER', 'FELLOW_PER', 'COI_PER', 'RESEARCH_COI_PER'))) AS people
    FROM files
    WHERE reference IS NOT NULL
    GROUP BY reference
),
-- A GtR person id names the same person from file to file (67,744 of the 69,208 projects with a PI in May and November have the
-- same id; the rest changed PI), so a PI without a name takes the one another project gives that id.
person_names AS (
    SELECT p.person_id, max_by(struct(p.given_name, p.family_name, p.orcid), struct(fetched, p.orcid, p.family_name, p.given_name)) AS name
    FROM (SELECT fetched, explode(persons) AS p FROM files)
    WHERE p.family_name IS NOT NULL
    GROUP BY p.person_id
),
projects AS (
    SELECT project.*, people.pi_id, pi.given_name AS pi_given_name, pi.family_name AS pi_family_name, pi.orcid AS pi_orcid,
        -- a PI whose name came from another project goes first in the investigators too
        CASE WHEN pi.family_name IS NULL OR exists(people.persons, p -> p.person_id = people.pi_id AND p.family_name IS NOT NULL) THEN people.persons
             ELSE concat(array(struct(people.pi_id AS person_id, 'PI_PER' AS role, pi.given_name, pi.family_name, pi.orcid)),
                 filter(people.persons, p -> NOT (p.person_id <=> people.pi_id))) END AS persons
    FROM (
        SELECT l.project, l.people,
            CASE WHEN l.people.pi_family_name IS NOT NULL
                 THEN struct(l.people.pi_given_name AS given_name, l.people.pi_family_name AS family_name, l.people.pi_orcid AS orcid)
                 -- by November GtR named only someone else as these projects' PI: no name rather than an old one
                 WHEN l.reference NOT IN ('bb/d012643/1', 'bb/h531500/1', 'ep/x038769/1', 'ep/y00812x/1', 'ep/z532861/1',
                     'ep/z533117/2', 'es/l001624/1', 'ne/d002303/1', 'ne/d005728/1', 'ne/g52398x/1')
                 THEN struct(coalesce(l.people.pi_given_name, n.name.given_name) AS given_name, n.name.family_name AS family_name,
                     coalesce(l.people.pi_orcid, n.name.orcid) AS orcid)
            END AS pi
        FROM latest l LEFT JOIN person_names n ON n.person_id = l.people.pi_id
    )
),

-- Not loaded (oxjob #3585). Checked against a November 2026 copy of GtR: grants papers credit under another funder only; NC3Rs grants
-- europepmc_grants loads already, the studentships (1792938) under their grant's number (NC/N002598/1) and 16 under the MRC; MRC-unit
-- grants GtR now files under UKRI, which we don't serve yet; and grants GtR no longer lists under this number, so that none shows
-- twice (it has renumbered some: NC/Y000838/1 is now UKRI6127). Our files also list some projects a second time under another number,
-- with the same title, lead and dates (BB/J000949/2 is BBS/E/J/000CA585): the copy production doesn't show yet stays out.
held AS (
    SELECT explode(split(trim(regexp_replace('
        bb/e003540/2 bb/f006764/2 bb/h009337/2 bb/j000949/2 bb/l003198/2 ep/c01202x/3
        nc/x001873/1 nc/x002470/1
        112152/2 119101/2 119154/2 119175/2 119219/2 119360/2 119397/2 119549/2 2279777 2425162 2626043 2758631 2871416
        2886468 2930633 2940311 2949008 ah/d001722/2 ah/d50094x/2 ah/d503116/2 ah/e002293/2 ah/e003508/2 ah/e005691/2
        ah/e507115/2 ah/e508545/2 ah/e50891x/2 ah/e509207/2 ah/e510493/2 ah/g000417/2 ah/g010552/2 ah/h011307/2 ah/h018522/2
        ah/h032436/2 ah/h033386/2 ah/h03353x/2 ah/h03370x/2 ah/h039961/2 ah/i023139/2 ah/i023201/2 ah/i024704/2 ah/i025786/2
        ah/i026162/2 ah/i027010/2 ah/i500022/2 ah/i504966/2 ah/i505202/2 ah/i505237/2 ah/i505792/2 ah/i506012/2 ah/i507426/2
        ah/j008516/2 ah/k00011x/2 ah/k002538/2 ah/k007475/2 ah/k502789/2 ah/l013053/2 ah/l013169/2 ah/m00600x/2 ah/m006336/2
        ah/m008037/2 ah/m010821/2 ah/m011275/2 ah/m504221/2 ah/n002180/2 ah/n003225/2 ah/n007395/2 ah/n00891x/2 ah/n504439/2
        ah/n504592/2 ah/y007166/1 bb/c519370/2 bb/c519370/3 bb/d006074/2 bb/d007046/2 bb/d012953/2 bb/d019141/2 bb/d019141/3
        bb/d019508/2 bb/e00184x/2 bb/e001971/2 bb/e002900/2 bb/e00654x/2 bb/e014372/2 bb/e016707/2 bb/e023576/2 bb/e024831/2
        bb/e527563/2 bb/e528352/2 bb/f003765/2 bb/f010311/2 bb/f018460/2 bb/f021208/2 bb/f023588/2 bb/g001979/2 bb/g007721/2
        bb/g009430/2 bb/h002006/2 bb/h006974/2 bb/h011455/2 bb/h01313x/2 bb/h016449/2 bb/h019243/2 bb/h531486/2 bb/h531500/2
        bb/h531635/2 bb/i015841/2 bb/i015914/2 bb/i016023/2 bb/i016058/2 bb/i024526/2 bb/j009091/2 bb/j020133/2 bb/j500008/2
        bb/k010972/2 bb/k012754/2 bb/k501116/2 bb/k501669/2 bb/l002477/2 bb/l017466/2 bb/l017474/2 bb/l018454/2 bb/m004570/2
        bb/m005445/2 bb/m018105/2 bb/m018121/2 bb/m018172/2 cc/d000092/2 cc/d000157/2 dt/e004687/2 ep/c005740/2 ep/c007573/2
        ep/c527747/2 ep/c532066/2 ep/c539052/2 ep/c542150/2 ep/c545222/2 ep/d010233/2 ep/d034280/2 ep/d03664x/2 ep/d037840/2
        ep/d038553/2 ep/d038812/2 ep/d039444/2 ep/d040345/2 ep/d048133/2 ep/d048133/3 ep/d050863/2 ep/d054621/2 ep/d057310/2
        ep/d058937/2 ep/d061970/2 ep/d064546/2 ep/d066565/2 ep/d073227/2 ep/d077141/2 ep/d07973x/2 ep/d080304/2 ep/d503957/2
        ep/d505372/2 ep/e00119x/2 ep/e001696/2 ep/e006833/2 ep/e006876/2 ep/e009670/2 ep/e011179/2 ep/e01657x/2 ep/e024734/2
        ep/e026974/2 ep/e027563/2 ep/e028705/2 ep/e029787/2 ep/e030300/2 ep/e032605/2 ep/e040039/2 ep/e043976/2 ep/e045308/2
        ep/e053033/2 ep/e055567/2 ep/e058256/2 ep/f000987/2 ep/f013116/2 ep/f017413/2 ep/f041217/2 ep/f061242/2 ep/f065663/2
        ep/g014019/2 ep/g031754/2 ep/g040176/2 ep/g06749x/2 ep/g068038/2 ep/g069042/2 ep/h002383/2 ep/h004084/2 ep/h016619/2
        ep/h027610/2 ep/h028056/2 ep/i037881/2 ep/j003964/2 ep/j004529/2 ep/j005371/2 ep/j012947/2 ep/k020781/2 ep/k504105/2
        ep/m000206/2 ep/m020738/2 ep/n50841x/2 ep/n509954/2 es/g010072/2 es/h008357/2 es/h040889/2 es/j011819/2 es/j019259/2
        es/j019607/2 es/j019801/2 es/j020567/2 es/j020761/2 es/j021504/2 es/j021601/2 es/j021784/2 es/k001078/2 es/k009214/2
        es/l000741/2 es/l00125x/2 es/m011615/2 es/n008340/2 es/n01510x/2 es/y00146x/1 gr/s93714/02 gr/s93714/03 pp/c000706/2
        pp/d003202/2 pp/d004098/2 pta-035-25-0049-a res-000-22-1125-a res-000-22-2440-a res-000-22-3097-a res-000-22-3201-a
        res-000-22-3272-a res-000-23-1416-a res-062-23-0369-a res-062-23-0536-a res-139-25-0184-a res-139-25-0184-b
        res-166-25-0055-a res-188-25-0021-a res-451-25-4078-a res-451-25-4232-a res-451-26-0494-a st/f008260/2 st/g002266/2
        st/g004420/2 st/h000909/2 st/h001077/2 st/h003819/2 st/h005498/2 st/i00422x/2 st/l502571/2 st/x002411/1 st/y004205/1
        ukri1938 ukri2124 ukri2133 ukri2134 ukri2137 ukri2138 ukri2139 ukri2140 ukri2147 ukri2150 ukri2151 ukri2155 ukri2156
        ukri2164 ukri2557 ukri2783 ukri2853 ukri2860 ukri3109 ukri506
        1792938 1801029 1801639 1803316 1804540 1859697 1944721 2002423 2004502 2041599 2094067 2096870 2103295 2223805
        2271233 2281629 2289295 2302487 2306591 2317076 2325673 2338125 2365320 2385039 2438304 2446841 2476622 2488104
        2488438 2512097 2516885 2522834 2559864 2561829 2573731 2594640 2604663 2607741 2610396 2613555 2641001 2691180
        2734652 2749044 2749710 2751290 2758347 2763946 2815557 2869867 2884092 2887636 2887667 2889092 2899069 2910729
        2935237 2939671 2942250
        g0800697/1 g0800720/1 g0800737/1 g1100600/1 nc/k000225/1 nc/k000527/1 nc/k001159/1 nc/k001280/1 nc/k500045/1
        nc/k500513/1 nc/l000148/1 nc/l000423/1 nc/l000539/1 nc/l000660/1 nc/l000970/1 nc/l001004/1
        mc_pc_mr/r024723/1 mc_pc_mr/r024731/1 mc_pc_mr/t037660/1 mc_pc_mr/t038004/1 mc_pc_mr/t038179/1 mc_pc_mr/t038241/1
        10139252 2747326 ah/u507672/1 ah/z507167/1 bb/u517598/1 bb/z515917/1 bb/z516302/1 bb/z516739/1 ep/z53075x/1
        ep/z530803/1 ep/z530931/1 es/z503472/1 mr/y020189/1 mr/y034090/1 mr/y034201/1 mr/z000106/1 mr/z000130/1 mr/z000203/1
        mr/z000211/1 mr/z000262/1 mr/z000343/1 mr/z00036x/1 mr/z000408/1 mr/z000521/1 mr/z505031/1 mr/z505043/1 mr/z505523/1
        mr/z505626/1 mr/z506473/1 mr/z506503/1 nc/w001896/1 nc/x001121/1 nc/x001512/1 nc/y00082x/1 nc/y000838/1 nc/y000870/1
        nc/y000889/1 nc/y000951/1 nc/y000978/1 nc/y500550/1 nc/y500562/1 nc/y500586/1 nc/y500598/1 nc/y500604/1 nc/y500616/1
        nc/y500628/1 nc/y500641/1 nc/z500653/1 nc/z500665/1 nc/z500677/1 nc/z500689/1 nc/z500690/1 ne/w009943/1 ne/x014975/1
        ne/y000811/1 ne/y001338/1 st/y004795/1 ukri096 ukri1225 ukri1276 ukri1281 ukri1501 ukri1933 ukri2127 ukri2149 ukri2169
        ukri2425 ukri2680 ukri2838 ukri2859 ukri519 ukri525 ukri905
        ', '\\s+', ' ')), ' ')) AS reference
),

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
        4320335087,  -- Innovate UK
        4320320333   -- National Centre for the Replacement, Refinement and Reduction of Animals in Research (NC3Rs)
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
    FROM projects g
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
                WHEN p.lead_funder = 'NC3Rs' THEN 4320320333
                -- MRC's own units, served as MRC today: GtR now names only a programme and named MRC in January. The letters alone
                -- don't decide, and COVID grants wait for a decision on their funder (oxjob #3585).
                WHEN p.grant_reference LIKE 'MC\\_%' AND p.programme <> 'COVID' AND j.lead_funder = 'MRC' THEN 4320334626
                ELSE NULL
            END
        ) as matched_funder_id
    FROM parsed p
    LEFT JOIN prefix_to_funder ptf ON p.grant_prefix = ptf.prefix
    LEFT JOIN january j ON lower(j.grant_reference) = lower(p.grant_reference)
    WHERE lower(p.grant_reference) NOT IN (SELECT reference FROM held)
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
        nullif(g.programme, 'NC3Rs') as funder_scheme,   -- NC3Rs is the funder there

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
