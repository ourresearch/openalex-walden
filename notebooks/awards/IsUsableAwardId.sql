-- openalex.common.is_usable_award_id: is a deposited or extracted string usable as a grant number? (the shared junk-number filter)
-- Owner: matcher-legs-2, oxjob #2373 (cos-1203, 4 Dec 2026). Written by Richard Orr in April 2026 (walden 2424f54c, d97ab04a,
-- a3c985d5) and never kept in walden: the body below is the live one (DESCRIBE FUNCTION EXTENDED, 4 Dec 2026) plus the rules below.
-- Callers: Crossref and DataCite work funders, CreateBackfillAwards, InsertCrossrefAwardsToRaw, StageCrossrefFunderMentions,
-- FunderResolver, the PDF tagger's step 5 and its backfill copy. Changing it changes every one of them at its next run.
-- Applied by hand (cos), not by a job: this file is the definition of record. tests/test_is_usable_award_id.py keeps the bare-prefix
-- rule equal to Nightly Grants' grant_doi.BARE, and the six branches after it equal to grant_doi.not_a_grant('funder_award_id').
-- Order: the denylist, then the allowlist, then the bare prefix and the six rules. An allowlist row rescues a real grant number one
-- of the rules catches by mistake, here and in Nightly Grants (grant_doi.keep_number reads the same table as extra input
-- award_id_allowlist). Neon review item 7, 8 Dec 2026.
--
-- 4 Dec 2026: a bare DOI prefix or fragment ('10.55776', '10.13039', 'doi 10') is never a grant number. It passed before (digits,
-- 10 Dec 2026: a DOI registrant code never starts with 0, so '10.0030' (Latvian Council of Science) and '10.002946' (Swiss
-- FOPH) are grant numbers, not prefixes (oxjob #2373).
-- 5+ characters), so the tagger matched one junk FWF record '10.55776' inside every FWF grant DOI: 95 served grants with such a
-- number carried 61,728 paper links on 3 Dec (AEI '10.13039' 38,853).
--
-- 7 Dec 2026 (oxjob #2373, with the rules from #2952): six more kinds of number are never a grant number, one branch each after
-- the bare prefix, first true wins (all below the denylist and allowlist). Rule A: a funder-registry DOI or id with nothing grant-like left (A_registry_doi, A_registry_id:
-- 'MCIN/AEI/10.13039/501100011033', '501100011033'), a registry DOI cut after its 10 (A_agency_truncated: 'AEI/10'). Rule B: a
-- programme's label and period, y1 < y2 <= y1 + 15 (B_year_span_wrapped 'FP7/2007–2013', B_year_span_glued 'FP7/20072013',
-- B_programme_start_year 'FP7/2007'). Still usable: 13039 in a real number (23K13039, MC_PC_13039, HL-13039), a grant with a
-- registry DOI (PID2019-106099RB-C43/AEI/10.13039/501100011033) or after one ('10.13039/501100011033, 123456', '10.13039, 4321',
-- '10.13039/501100011033, HL-13039': GPT review, 9 Dec), YYYY/YY (1937/12),
-- a bare year (/2017), a bare period ('2008-2015' is a Cariplo grant: Neon review, 9 Dec).
CREATE OR REPLACE FUNCTION openalex.common.is_usable_award_id(funder_award_id STRING)
RETURNS BOOLEAN
READS SQL DATA
RETURN
(
  CASE
    WHEN funder_award_id IS NULL OR LENGTH(TRIM(funder_award_id)) = 0 THEN FALSE
    WHEN LENGTH(TRIM(funder_award_id)) < 5 THEN FALSE
    WHEN NOT TRIM(funder_award_id) RLIKE '[a-zA-Z0-9]' THEN FALSE
    WHEN EXISTS (
      SELECT 1 FROM openalex.common.funder_award_id_denylist d
      WHERE d.funder_award_id = TRIM(is_usable_award_id.funder_award_id)
    ) THEN FALSE
    WHEN EXISTS (
      SELECT 1 FROM openalex.common.funder_award_id_allowlist a
      WHERE a.funder_award_id = TRIM(is_usable_award_id.funder_award_id)
    ) THEN TRUE
    WHEN LOWER(TRIM(funder_award_id)) RLIKE '^((grant[- ]?)?doi[: ]*10([.][1-9][0-9]{3,8})?|(grant[- ]?)?10[.][1-9][0-9]{3,8})/?$' THEN FALSE
    WHEN funder_award_id RLIKE '(?<![A-Za-z0-9_])(1?0\\s*)?[.,]\\s*13039(?![0-9])|^\\s*13039\\s*$|(?<![A-Za-z0-9_])13039\\s*[/.,]?\\s*(5011|1000[0-9]{5}(?![0-9]))' AND regexp_replace(upper(regexp_replace(funder_award_id,'(?i)((https?://)?(dx\\.)?(doi\\.org/)?((?<![0-9])1?0\\s*[.,]\\s*13039(?![0-9])|(?<![A-Za-z0-9_])[.,]\\s*13039(?![0-9])|^\\s*13039\\s*$|(?<![A-Za-z0-9_])13039(?=\\s*[/.,]\\s*(5011|1000[0-9]{5}(?![0-9]))|\\s*(5011[0-9]{8}|1000[0-9]{5})(?![0-9])))(\\s*[/.][\\s/.]*((5011[0-9]{8}|1000[0-9]{5})(?![0-9])|[0-9]((,|\\s+)?[0-9]){0,11}(?![0-9])|[0-9]+)|[\\s,]*(5011[0-9]{8}|1000[0-9]{5})(?![0-9]))?)|(?<![0-9])5011[0-9]{8}(?![0-9])',' ')),'\\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|MECD|MICIIN|MINCIENCIAS|AEI|FEDER|ERDF|UE|EU|NEXTGENERATIONEU|NEXT|GENERATION|PRTR|FSE|ESF|DOI|HTTPS|HTTP|ORG|DX|AND|Y|E|UNION|EUROPEA|EUROPEAN|UNIÓN|FUNDING|FUNDED|BY|GRANT|ISCIII|CDTI|FONDOS|FONDO|A|WAY|OF|MAKING|EUROPE|CROSSREF|FUNDER|ID|FUNDREF|REGISTRY)\\b|[^A-Z0-9]','') RLIKE '^([A-Z]*|.{0,3})$' THEN FALSE
    WHEN funder_award_id RLIKE '(?<![0-9])5011[0-9]{8}(?![0-9])' AND regexp_replace(upper(regexp_replace(funder_award_id,'(?i)((https?://)?(dx\\.)?(doi\\.org/)?((?<![0-9])1?0\\s*[.,]\\s*13039(?![0-9])|(?<![A-Za-z0-9_])[.,]\\s*13039(?![0-9])|^\\s*13039\\s*$|(?<![A-Za-z0-9_])13039(?=\\s*[/.,]\\s*(5011|1000[0-9]{5}(?![0-9]))|\\s*(5011[0-9]{8}|1000[0-9]{5})(?![0-9])))(\\s*[/.][\\s/.]*((5011[0-9]{8}|1000[0-9]{5})(?![0-9])|[0-9]((,|\\s+)?[0-9]){0,11}(?![0-9])|[0-9]+)|[\\s,]*(5011[0-9]{8}|1000[0-9]{5})(?![0-9]))?)|(?<![0-9])5011[0-9]{8}(?![0-9])',' ')),'\\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|MECD|MICIIN|MINCIENCIAS|AEI|FEDER|ERDF|UE|EU|NEXTGENERATIONEU|NEXT|GENERATION|PRTR|FSE|ESF|DOI|HTTPS|HTTP|ORG|DX|AND|Y|E|UNION|EUROPEA|EUROPEAN|UNIÓN|FUNDING|FUNDED|BY|GRANT|ISCIII|CDTI|FONDOS|FONDO|A|WAY|OF|MAKING|EUROPE|CROSSREF|FUNDER|ID|FUNDREF|REGISTRY)\\b|[^A-Z0-9]','') RLIKE '^([A-Z]*|.{0,3})$' THEN FALSE
    WHEN funder_award_id RLIKE '(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})(\\s*[-‐‑‒–—−/ ]\\s*((19|20)[0-9]{2}))?\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$' AND try_cast(regexp_extract(funder_award_id,'(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})(\\s*[-‐‑‒–—−/ ]\\s*((19|20)[0-9]{2}))?\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$',5) AS INT)-try_cast(regexp_extract(funder_award_id,'(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})(\\s*[-‐‑‒–—−/ ]\\s*((19|20)[0-9]{2}))?\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$',2) AS INT) BETWEEN 1 AND 15 THEN FALSE
    WHEN funder_award_id RLIKE '(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})((19|20)[0-9]{2})\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$' AND try_cast(regexp_extract(funder_award_id,'(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})((19|20)[0-9]{2})\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$',4) AS INT)-try_cast(regexp_extract(funder_award_id,'(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})((19|20)[0-9]{2})\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$',2) AS INT) BETWEEN 1 AND 15 THEN FALSE
    WHEN funder_award_id RLIKE '(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})(\\s*[-‐‑‒–—−/ ]\\s*((19|20)[0-9]{2}))?\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$' AND regexp_extract(funder_award_id,'(?i)^\\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\\s/:._-]*((19|20)[0-9]{2})(\\s*[-‐‑‒–—−/ ]\\s*((19|20)[0-9]{2}))?\\s*[’‘\\x27\\x22`.,\\x3B:)\\]/]*\\s*$',5)='' THEN FALSE
    WHEN funder_award_id RLIKE '(?<![0-9])10\\s*[.,/]?\\s*$' AND upper(funder_award_id) RLIKE '\\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|AEI|FEDER|ERDF|UE|EU|DOI)\\b' AND regexp_replace(upper(funder_award_id),'\\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|MECD|MICIIN|MINCIENCIAS|AEI|FEDER|ERDF|UE|EU|NEXTGENERATIONEU|NEXT|GENERATION|PRTR|FSE|ESF|DOI|HTTPS|HTTP|ORG|DX|AND|Y|E|UNION|EUROPEA|EUROPEAN|UNIÓN|FUNDING|FUNDED|BY|GRANT|ISCIII|CDTI|FONDOS|FONDO|A|WAY|OF|MAKING|EUROPE|CROSSREF|FUNDER|ID|FUNDREF|REGISTRY)\\b|[^A-Z0-9]','')='10' THEN FALSE
    WHEN NOT TRIM(funder_award_id) RLIKE '[0-9]' THEN FALSE
    WHEN TRIM(funder_award_id) RLIKE '^[a-zA-Z0-9 ]+$' THEN (
      SELECT AVG(COALESCE(m.log_prob, u.log_prob)) <= -4.8
      FROM (
        SELECT SUBSTRING(
          CONCAT('^^', TRIM(REGEXP_REPLACE(LOWER(REGEXP_REPLACE(funder_award_id, '[^a-zA-Z0-9\\-/._(),;:+=# @&\'*]', ' ')), '\\s+', ' ')), '$$'),
          pos, 3) as trigram
        FROM (SELECT EXPLODE(SEQUENCE(1,
          LENGTH(CONCAT('^^', TRIM(REGEXP_REPLACE(LOWER(REGEXP_REPLACE(funder_award_id, '[^a-zA-Z0-9\\-/._(),;:+=# @&\'*]', ' ')), '\\s+', ' ')), '$$')) - 2
        )) as pos)
      ) t
      LEFT JOIN openalex.common.english_trigram_model m ON t.trigram = m.trigram
      CROSS JOIN (SELECT log_prob FROM openalex.common.english_trigram_model WHERE trigram = '__UNSEEN__') u
    )
    ELSE (
      SELECT AVG(COALESCE(m.log_prob, u.log_prob)) <= -4.4
      FROM (
        SELECT SUBSTRING(
          CONCAT('^^', TRIM(REGEXP_REPLACE(LOWER(REGEXP_REPLACE(funder_award_id, '[^a-zA-Z0-9\\-/._(),;:+=# @&\'*]', ' ')), '\\s+', ' ')), '$$'),
          pos, 3) as trigram
        FROM (SELECT EXPLODE(SEQUENCE(1,
          LENGTH(CONCAT('^^', TRIM(REGEXP_REPLACE(LOWER(REGEXP_REPLACE(funder_award_id, '[^a-zA-Z0-9\\-/._(),;:+=# @&\'*]', ' ')), '\\s+', ' ')), '$$')) - 2
        )) as pos)
      ) t
      LEFT JOIN openalex.common.english_trigram_model m ON t.trigram = m.trigram
      CROSS JOIN (SELECT log_prob FROM openalex.common.english_trigram_model WHERE trigram = '__UNSEEN__') u
    )
  END
);
