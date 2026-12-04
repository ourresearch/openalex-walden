-- keying: award   (rule A: no number, a shared number or repeated rows; oxjob #2014)
-- Argentina MINCYT (argentina_mincyt, p43): moved from the hand-run CreateArgentinaMINCYTAwards.ipynb (oxjob #2014, stage 1), mechanically:
-- its awards SELECT over the laptop object it read (argentina_mincyt/argentina_mincyt_projects.parquet), the run timestamp for created and
-- updated dates. Same object, keys, ids and columns, so the Awards MERGE leaves the rows as they are.
WITH fuente_to_funder AS (
    -- proyecto_fuente -> OpenAlex funder_id
    SELECT * FROM (VALUES
        ('ANPCYT',  4320334832),  -- Agencia I+D+i
        ('CONICET', 4320321594),  -- CONICET
        ('INTA',    4320326565)   -- INTA
    ) AS t(proyecto_fuente, funder_id)
),
funders_resolved AS (
    SELECT m.proyecto_fuente, f.funder_id, f.display_name, f.ror_id, f.doi
    FROM fuente_to_funder m
    JOIN openalex.funders.funders f USING (funder_id)
),
awards_transformed AS (
    SELECT
        abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(CAST(r.proyecto_id AS STRING))))) % 9000000000 AS id,
        r.titulo AS display_name,
        r.resumen AS description,
        f.funder_id,
        -- funder_award_id: prefer the source's stable codigo_identificacion when present,
        -- fall back to the surrogate proyecto_id
        COALESCE(r.codigo_identificacion, CAST(r.proyecto_id AS STRING)) AS funder_award_id,
        -- Use the total-awarded field (monto_total_adjudicado), not the requested or funder-share
        TRY_CAST(r.monto_total_adjudicado AS DOUBLE) AS amount,
        'ARS' AS currency,
        struct(
            CONCAT('https://openalex.org/F', f.funder_id) AS id,
            f.display_name,
            f.ror_id,
            f.doi
        ) AS funder,
        'research' AS funding_type,
        -- Surface fuente as funder_scheme so users can filter by source agency in OpenAlex
        r.proyecto_fuente AS funder_scheme,
        'argentina_mincyt' AS provenance,
        -- Source dates are "yyyy/MM/dd HH:mm:ss.SSS" — try multiple parse paths
        COALESCE(
            TRY_TO_DATE(SUBSTRING(r.fecha_inicio, 1, 10), 'yyyy/MM/dd'),
            TRY_TO_DATE(SUBSTRING(r.fecha_inicio, 1, 10), 'yyyy-MM-dd')
        ) AS start_date,
        COALESCE(
            TRY_TO_DATE(SUBSTRING(r.fecha_finalizacion, 1, 10), 'yyyy/MM/dd'),
            TRY_TO_DATE(SUBSTRING(r.fecha_finalizacion, 1, 10), 'yyyy-MM-dd')
        ) AS end_date,
        YEAR(COALESCE(
            TRY_TO_DATE(SUBSTRING(r.fecha_inicio, 1, 10), 'yyyy/MM/dd'),
            TRY_TO_DATE(SUBSTRING(r.fecha_inicio, 1, 10), 'yyyy-MM-dd')
        )) AS start_year,
        YEAR(COALESCE(
            TRY_TO_DATE(SUBSTRING(r.fecha_finalizacion, 1, 10), 'yyyy/MM/dd'),
            TRY_TO_DATE(SUBSTRING(r.fecha_finalizacion, 1, 10), 'yyyy-MM-dd')
        )) AS end_year,
        -- The MINCYT raw data identifies the project director by gender (sexo_director)
        -- but does not expose given/family name fields. Affiliation is also not present.
        -- We leave lead_investigator empty; downstream enrichment can fill from the
        -- proyecto_participante reference table when ingested.
        struct(
            CAST(NULL AS STRING) AS given_name,
            CAST(NULL AS STRING) AS family_name,
            CAST(NULL AS STRING) AS orcid,
            CAST(NULL AS DATE) AS role_start,
            struct(
                CAST(NULL AS STRING) AS name,
                'AR' AS country,
                CAST(NULL AS ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>) AS ids
            ) AS affiliation
        ) AS lead_investigator,
        CAST(NULL AS STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >) AS co_lead_investigator,
        CAST(NULL AS ARRAY<STRUCT<
            given_name:STRING, family_name:STRING, orcid:STRING, role_start:DATE,
            affiliation:STRUCT<name:STRING, country:STRING, ids:ARRAY<STRUCT<id:STRING, type:STRING, asserted_by:STRING>>>
        >>) AS investigators,
        CONCAT(
            'https://datos.gob.ar/dataset/mincyt-proyectos-ciencia-tecnologia-innovacion/archivo/proyectos_',
            CAST(r._source_year AS STRING)
        ) AS landing_page_url,
        CAST(NULL AS STRING) AS doi,
        concat('https://api.openalex.org/works?filter=awards.id:G',
               abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(CAST(r.proyecto_id AS STRING))))) % 9000000000) AS works_api_url,
        session.awards_timestamp AS created_date,
        session.awards_timestamp AS updated_date
    FROM argentina_mincyt_input r
    JOIN funders_resolved f ON r.proyecto_fuente = f.proyecto_fuente
    WHERE r.proyecto_id IS NOT NULL
)
