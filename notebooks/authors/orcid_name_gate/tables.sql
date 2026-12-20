-- oxjob #3491: tables of the ORCID name gate. A seat with no usable ORCID of its own never goes, by name or by vector, to a
-- profile holding iD X whose ORCID record names a clearly different person: the record's first given name is absent from
-- the printed name (test 1, below) and samename 0.2.5 calls the two names a CONFLICT of full given names (scored outside
-- SQL, cached here). MatchAuthors reads these tables (cells "ORCID name gate"); a daily scorer fills the cache.
-- Run once by hand; every statement is idempotent. Revert: set the control to 'off'. Drop these objects only after the
-- MatchAuthors cells that read them are gone (the cells read them in every mode).

-- One definition of the record's names for the gate, the seed and the scorer. names_key changes when the record's names
-- change, so a cached verdict counts only while the record still says what was scored.
CREATE OR REPLACE VIEW openalex.authors.orcid_record_names
COMMENT 'oxjob #3491: active ORCID records names, names_key (a verdict holds while it is unchanged) and the tokens of test 1' AS
SELECT upper(trim(orcid)) AS orcid, given_names, family_name, credit_name, other_names,
       to_json(named_struct('g', coalesce(given_names, ''), 'f', coalesce(family_name, ''), 'c', coalesce(credit_name, ''),
                            'o', array_sort(coalesce(other_names, array())))) AS names_key,
       -- titles and degrees are not given names ('Associate Professor Dr. Mohamed Awad'); the scorer strips the same list
       filter(split(regexp_replace(lower(coalesce(given_names, '')), '[^\\p{L}]+', ' '), ' '),
              t -> t <> '' AND t NOT IN ('dr', 'dra', 'drs', 'prof', 'professor', 'assoc', 'associate', 'assist', 'assistant',
                                         'mr', 'mrs', 'miss', 'sir', 'phd', 'doctor', 'lecturer', 'eng', 'ing')) AS given_tokens,
       filter(split(regexp_replace(lower(coalesce(family_name, '')), '[^\\p{L}]+', ' '), ' '), t -> t <> '') AS family_tokens
FROM openalex.orcid.records
WHERE status = 'active';

-- verdict REFUSE = the gate refuses (raw_author_name, orcid); ALLOW = scored, not refused. rule_version 'v1' is the rule
-- the gate reads (narrow CONFLICT + test 1); one row per (raw_author_name, orcid), written only by MERGE. A pair passing test 1 with no
-- row for the record's current names_key is a miss: the gate lets it through and queues it for the scorer.
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_name_verdicts (
  raw_author_name STRING NOT NULL, orcid STRING NOT NULL, names_key STRING NOT NULL,
  verdict STRING NOT NULL, level STRING, best_ref STRING, reasons ARRAY<STRING>,
  rule_version STRING NOT NULL, samename_version STRING, scored_at TIMESTAMP NOT NULL
) CLUSTER BY (raw_author_name)
COMMENT 'oxjob #3491: samename verdicts on (printed name, ORCID record) pairs that pass test 1; one row per (raw_author_name, orcid)';

-- Profiles the gate leaves alone: most of their no-iD seats are the other person, so the iD is what is wrong (#2225 moves it).
-- Keyed by (author_id, orcid): once the profile's iD changes the row no longer applies.
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_name_majority (
  author_id BIGINT NOT NULL, orcid STRING NOT NULL, flag_share DOUBLE, listed_at TIMESTAMP NOT NULL
) COMMENT 'oxjob #3491: (profile, iD) pairs where most no-iD seats conflict with the record; the gate does not apply';

-- The control (orcid_name_gate_control), the nightly log (orcid_name_gate_log) and the miss queue (orcid_name_queue) are
-- created by the MatchAuthors cells that use them, so the job's own principal owns them.
