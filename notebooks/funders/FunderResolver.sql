-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### The shared funder name matcher (oxjob #2373, prototype)
-- MAGIC
-- MAGIC Written by `scripts/build_funder_resolver_notebook.py` from `notebooks/funders/resolver/`. Do not edit here.
-- MAGIC Readers stage their mentions in `openalex.funders.funder_mentions` (one `source` each). This notebook writes the rules'
-- MAGIC answers to `funder_resolver_rules`; `FunderMatcherNightly` then answers new names and writes each mention's final answer to
-- MAGIC `funder_mention_resolution`; `FunderResolverNumbers` keeps the grant numbers. No Crossref funder ID is read.

-- COMMAND ----------

-- Funder families: a funder with its parents and children (oxjob #624's ancestor table) and records that share one ROR
-- record. Piece 2's relations table replaces this.
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_family AS
WITH live AS (SELECT funder_id, lower(regexp_extract(trim(ror_id),r'(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$',1)) rk FROM openalex.funders.funders WHERE merge_into_id IS NULL),
e AS (SELECT fid a, anc b FROM openalex.transient.oxjob624_funder_anc WHERE fid<>anc
 UNION SELECT anc, fid FROM openalex.transient.oxjob624_funder_anc WHERE fid<>anc
 UNION SELECT x.funder_id, y.funder_id FROM live x JOIN live y ON x.rk=y.rk AND x.rk<>'' AND x.funder_id<>y.funder_id),
l1 AS (SELECT f.funder_id, least(f.funder_id, coalesce(min(e.b), f.funder_id)) g FROM live f LEFT JOIN e ON e.a=f.funder_id GROUP BY f.funder_id),
l2 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l1 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l1 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g),
l3 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l2 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l2 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g),
l4 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l3 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l3 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g)
SELECT funder_id, concat('G', g) family_id FROM l4

-- COMMAND ----------

-- Served, unmerged funders. A funder with no country of its own takes its ROR record's.
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_catalogue AS
WITH ror AS (SELECT lower(regexp_extract(trim(id),r'(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$',1)) rk, max(locations[0].geonames_details.country_code) rc FROM openalex.institutions.ror GROUP BY 1)
SELECT f.funder_id, openalex.funders.funder_name_key(f.display_name) display_key, coalesce(nullif(trim(f.country_code),''), r.rc) country_code,
 nullif(lower(regexp_extract(trim(f.ror_id),r'(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$',1)),'') ror_key, g.family_id
FROM openalex.funders.funders f JOIN openalex.funders.funders_api s ON s.id=f.funder_id
JOIN openalex.funders.funder_resolver_family g ON g.funder_id=f.funder_id LEFT JOIN ror r ON r.rk=lower(regexp_extract(trim(f.ror_id),r'(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$',1)) AND r.rk<>''
WHERE f.merge_into_id IS NULL

-- COMMAND ----------

-- Every listed name of each funder (a merged record's names go to its survivor).
-- Our records' names; funder_resolver_names adds ROR's names for each funder's own ROR record below (round 5).
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_own_names AS
WITH n AS (SELECT coalesce(merge_into_id,funder_id) funder_id, nm, (merge_into_id IS NULL AND nm=display_name) is_display FROM openalex.funders.funders
 LATERAL VIEW explode(array_union(array(display_name),coalesce(from_json(alternate_titles,'array<string>'),array()))) x AS nm),
d AS (SELECT DISTINCT funder_id, nm, is_display FROM n WHERE nm IS NOT NULL AND trim(nm)<>''),
k AS (SELECT openalex.funders.funder_name_key(nm) name_key, lower(trim(nm)) raw_key, funder_id, is_display FROM d)
SELECT k.name_key, k.raw_key, k.funder_id, max(k.is_display) is_display FROM k JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id=k.funder_id
WHERE k.name_key<>'' GROUP BY 1,2,3

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_ror_names AS
WITH n AS (SELECT DISTINCT trim(e.value) nm, lower(regexp_extract(trim(x.id),r'(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$',1)) ror_key, x.locations[0].geonames_details.country_code country_code
 FROM openalex.institutions.ror x LATERAL VIEW explode(x.names) a AS e WHERE trim(e.value)<>'')
SELECT openalex.funders.funder_name_key(nm) name_key, lower(nm) raw_key, ror_key, max(country_code) country_code FROM n GROUP BY 1,2,3 HAVING name_key<>''

-- COMMAND ----------

-- ROR's renames: a record's successor, from either side (ROR lists some on one side only).
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_ror_renames AS
SELECT DISTINCT lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1)) old_rk, lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)) new_rk
FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'successor'
UNION
SELECT DISTINCT lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)), lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1))
FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'predecessor'

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_names AS
WITH rc AS (SELECT ror_key, count(*) n FROM openalex.funders.funder_resolver_catalogue WHERE ror_key IS NOT NULL GROUP BY ror_key),
dn AS (SELECT DISTINCT c.funder_id, c.ror_key FROM openalex.funders.funder_resolver_catalogue c
       JOIN openalex.funders.funder_resolver_ror_names r ON r.ror_key = c.ror_key AND r.name_key = c.display_key),
dnc AS (SELECT ror_key, count(*) n FROM dn GROUP BY ror_key),
own AS (SELECT c.funder_id, c.ror_key FROM openalex.funders.funder_resolver_catalogue c JOIN rc ON rc.ror_key = c.ror_key WHERE rc.n = 1
        UNION
        SELECT dn.funder_id, dn.ror_key FROM dn JOIN dnc ON dnc.ror_key = dn.ror_key JOIN rc ON rc.ror_key = dn.ror_key
        WHERE dnc.n = 1 AND rc.n > 1),
rn AS (SELECT o.funder_id, x.new_rk rk FROM own o JOIN openalex.funders.funder_resolver_ror_renames x ON x.old_rk = o.ror_key
       UNION
       SELECT o.funder_id, x.old_rk FROM own o JOIN openalex.funders.funder_resolver_ror_renames x ON x.new_rk = o.ror_key),
rn_free AS (SELECT rn.funder_id, rn.rk FROM rn LEFT JOIN rc ON rc.ror_key = rn.rk WHERE rc.ror_key IS NULL),
extra AS (SELECT r.name_key, r.raw_key, o.funder_id FROM own o JOIN openalex.funders.funder_resolver_ror_names r ON r.ror_key = o.ror_key
          UNION
          SELECT r.name_key, r.raw_key, f.funder_id FROM rn_free f JOIN openalex.funders.funder_resolver_ror_names r ON r.ror_key = f.rk),
own_cnt AS (SELECT name_key, count(DISTINCT funder_id) n, max(funder_id) funder_id FROM openalex.funders.funder_resolver_own_names GROUP BY name_key),
ext_cnt AS (SELECT name_key, count(DISTINCT funder_id) n FROM extra GROUP BY name_key)
SELECT name_key, raw_key, funder_id, is_display FROM openalex.funders.funder_resolver_own_names
UNION ALL
SELECT e.name_key, e.raw_key, e.funder_id, false is_display FROM extra e
JOIN ext_cnt x ON x.name_key = e.name_key AND x.n = 1
LEFT JOIN own_cnt o ON o.name_key = e.name_key
WHERE e.name_key <> '' AND o.name_key IS NULL

-- COMMAND ----------

-- funder_resolver_holds: exact SQL mirror of notebooks/funders/name_match_holds.csv, in key form
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_holds AS
SELECT openalex.funders.funder_name_key(cast(unhex(k) AS STRING)) name_key, min(reason) reason FROM VALUES
 ('3937332070726f6772616d','predecessor_programme_scope'),
 ('6162626f7474','reviewed_generic_ambiguity'),
 ('617263','reviewed_generic_ambiguity'),
 ('62617366','reviewed_generic_ambiguity'),
 ('62696a7a6f6e646572206f6e6465727a6f656b73666f6e6473','reviewed_generic_ambiguity'),
 ('627261696e20666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('63616e6f6e20666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('636173','reviewed_generic_ambiguity'),
 ('636561','reviewed_generic_ambiguity'),
 ('6368696e6120756e6976657273697479206f662067656f736369656e636573','reviewed_generic_ambiguity'),
 ('63736963','reviewed_generic_ambiguity'),
 ('63736972','reviewed_generic_ambiguity'),
 ('6465616e73686970206f6620736369656e7469666963207265736561726368','reviewed_generic_ambiguity'),
 ('64656c7461','reviewed_generic_ambiguity'),
 ('6465706172746d656e74206f662062696f746563686e6f6c6f6779','reviewed_generic_ambiguity'),
 ('6465706172746d656e74206f66206865616c7468','reviewed_generic_ambiguity'),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','reviewed_generic_ambiguity'),
 ('656d657267656e6379206d65646963696e6520666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('656e7669726f6e6d656e74616c2070726f74656374696f6e206167656e6379','reviewed_generic_ambiguity'),
 ('657361','reviewed_generic_ambiguity'),
 ('65736f','reviewed_generic_ambiguity'),
 ('6575','reviewed_generic_ambiguity'),
 ('6665646572','reviewed_generic_ambiguity'),
 ('666967687420666f72207369676874','reviewed_generic_ambiguity'),
 ('666f6e6465637974','reviewed_generic_ambiguity'),
 ('666f6f6420616e6420647275672061646d696e697374726174696f6e','reviewed_generic_ambiguity'),
 ('666f756e646174696f6e206669676874696e6720626c696e646e657373','reviewed_generic_ambiguity'),
 ('666f756e646174696f6e20666f7220736369656e636520616e6420746563686e6f6c6f6779','reviewed_generic_ambiguity'),
 ('66756e6420666f7220736369656e7469666963207265736561726368','reviewed_generic_ambiguity'),
 ('676f7665726e6d656e74206f6620737061696e206d696e6973747279206f662065636f6e6f6d7920616e6420636f6d70657469746976656e657373','reviewed_generic_ambiguity'),
 ('67736b','reviewed_generic_ambiguity'),
 ('6865616c746820666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('686561727420666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('68657263756c657320666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('696e6166','reviewed_generic_ambiguity'),
 ('696e666e','reviewed_generic_ambiguity'),
 ('696e6e6f766174696f6e2066756e64','reviewed_generic_ambiguity'),
 ('696e7374697475746520666f7220616476616e636564207374756479','reviewed_generic_ambiguity'),
 ('696e73746974757465206f662063616e636572207265736561726368','reviewed_generic_ambiguity'),
 ('696e74657266616365','reviewed_generic_ambiguity'),
 ('6a647266','reviewed_generic_ambiguity'),
 ('6a7576656e696c6520646961626574657320726573656172636820666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6b6e6f776c6564676520666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6b6f72656120676f7665726e6d656e74','reviewed_generic_ambiguity'),
 ('6b6f7265616e20676f7665726e6d656e74','reviewed_generic_ambiguity'),
 ('6d65646963616c20726573656172636820666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6d6572636b','reviewed_generic_ambiguity'),
 ('6d657374','reviewed_generic_ambiguity'),
 ('6d696e65636f','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f66206167726963756c74757265','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f66206167726963756c7475726520616e6420727572616c20646576656c6f706d656e74','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620646566656e6365','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f662065636f6e6f6d69632061666661697273','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620656475636174696f6e','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620656475636174696f6e206d616c6179736961','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620656475636174696f6e2c20796f75746820616e642073706f727473','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620656e7669726f6e6d656e74616c2070726f74656374696f6e','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f662066696e616e6365','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f66206865616c7468','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f66206865616c746820616e642077656c66617265','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f662068696768657220656475636174696f6e','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f66206e61747572616c207265736f7572636573','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620726573656172636820616e6420696e6e6f766174696f6e','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620736369656e636520616e642068696768657220656475636174696f6e','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','reviewed_generic_ambiguity'),
 ('6d696e6973747279206f662074686520656e7669726f6e6d656e74','reviewed_generic_ambiguity'),
 ('6d6f7374','reviewed_generic_ambiguity'),
 ('6d7364','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c206167656e637920666f7220726573656172636820616e6420646576656c6f706d656e74','country_ambiguous_alias'),
 ('6e6174696f6e616c2062617369632072657365617263682070726f6772616d','predecessor_programme_scope'),
 ('6e6174696f6e616c2062617369632072657365617263682070726f6772616d206f66206368696e61','predecessor_programme_scope'),
 ('6e6174696f6e616c2062617369632072657365617263682070726f6772616d206f66206368696e6120283937332070726f6772616d29','predecessor_programme_scope'),
 ('6e6174696f6e616c2063616e6365722063656e746572','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c20696e73746974757465206f66206865616c7468','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c2070726f6772616d206f6e206b65792062617369632072657365617263682070726f6a65637420283937332070726f6772616d29','predecessor_programme_scope'),
 ('6e6174696f6e616c20726573656172636820636f756e63696c','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c20726573656172636820666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6e6174696f6e616c20726573656172636820666f756e646174696f6e20286e726629','reviewed_generic_ambiguity'),
 ('6e61747572616c20736369656e636520666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6e617475726520657420746563686e6f6c6f67696573','reviewed_generic_ambiguity'),
 ('6e6970706f6e20666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('6e6f7274686561737465726e20756e6976657273697479','reviewed_generic_ambiguity'),
 ('6e6f7661','reviewed_generic_ambiguity'),
 ('6e7263','reviewed_generic_ambiguity'),
 ('6e7266','reviewed_generic_ambiguity'),
 ('6f6666696365206f6620746865206469726563746f72','reviewed_generic_ambiguity'),
 ('70617468','reviewed_generic_ambiguity'),
 ('726573656172636820616e6420646576656c6f706d656e74','reviewed_generic_ambiguity'),
 ('726f636b6574','reviewed_generic_ambiguity'),
 ('73616e74c3a9','reviewed_generic_ambiguity'),
 ('7363686f6f6c206f66206d65646963696e65','reviewed_generic_ambiguity'),
 ('736369656e636520616e6420746563686e6f6c6f677920646576656c6f706d656e742066756e64','reviewed_generic_ambiguity'),
 ('7368656c6c','reviewed_generic_ambiguity'),
 ('7374726f6b65206173736f63696174696f6e','reviewed_generic_ambiguity'),
 ('746563686e6f6c6f677920646576656c6f706d656e74','reviewed_generic_ambiguity'),
 ('746865206e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e','reviewed_generic_ambiguity'),
 ('74686520726573656172636820636f756e63696c','reviewed_generic_ambiguity'),
 ('756362','reviewed_generic_ambiguity'),
 ('756763','reviewed_generic_ambiguity'),
 ('756e616d','reviewed_generic_ambiguity'),
 ('756e697665727369646164206465206c6f7320616e646573','reviewed_generic_ambiguity'),
 ('756e6976657273697479206f66206b757264697374616e','reviewed_generic_ambiguity')
 h(k,reason) GROUP BY 1

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_grant_doi_prefixes AS SELECT * FROM VALUES ('10.55776',4320321181),('10.35802',4320311904),('10.46540',4320322928),('10.46936',4320306084),('10.47379',4320321003),('10.54224',4320327239),('10.55762',4320308306),('10.61686',4320321800) g(prefix,funder_id)

-- COMMAND ----------

-- Today's signed name lookup, bound to the live catalogue as the readers bind it.
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_lookup AS
SELECT rule, name_key raw_key, openalex.funders.funder_name_key(name_key) name_key, funder_id FROM openalex.funders.funder_name_lookup
WHERE catalogue_signature = (SELECT concat(count(*), char(58), cast(sum(cast(xxhash64(funder_id,display_name,alternate_titles,ror_id,doi,crossref_id,merge_into_id) AS DECIMAL(38,0))) AS STRING)) FROM openalex.funders.funders)

-- COMMAND ----------

SELECT assert_true(count(*)>0,'Funder resolver: the signed name lookup does not match the live catalogue') FROM openalex.funders.funder_resolver_lookup

-- COMMAND ----------

-- Numbers in funders' own records, keyed as the Nightly keys them.
CREATE OR REPLACE TABLE openalex.funders.funder_registry_keys AS
SELECT DISTINCT funder_id, openalex.awards.award_norm_key(funder_id, funder_award_id, 'registry') award_key
FROM openalex.awards.awards_api WHERE provenance NOT IN ('crossref_work_funders','europepmc_work_funders','crossref_work.grants','crossref_work','datacite_work_funders') AND funder_award_id IS NOT NULL AND funder_id IS NOT NULL

-- COMMAND ----------

-- What each funder's own numbers look like (name-matcher-2, 19 Nov 2026), for the cross-listed-number rule. Its numbers:
-- those a Crossref deposit lists under it alone (its written name has one owner in the signed lookup and is not a reviewed
-- hold), and those in its own records. Shapes: 'L' every digit written 9, letters kept; 'G' letters written A too; 'T' all.
CREATE OR REPLACE TABLE openalex.funders.funder_number_shapes AS
WITH dep AS (SELECT lower(lm.native_id) record_id, lower(trim(f.name)) k, upper(trim(aid)) num FROM openalex.works.locations_mapped lm
 LATERAL VIEW explode(lm.funders) e AS f LATERAL VIEW explode(f.awards) a AS aid
 WHERE lm.provenance='crossref' AND openalex.common.is_usable_award_id(aid)),
one AS (SELECT l.raw_key, max(l.funder_id) funder_id FROM openalex.funders.funder_resolver_lookup l LEFT ANTI JOIN openalex.funders.funder_resolver_holds h ON h.name_key=l.name_key
 GROUP BY l.raw_key HAVING count(DISTINCT l.funder_id)=1),
named AS (SELECT d.record_id, d.k, d.num, o.funder_id FROM dep d LEFT JOIN one o ON o.raw_key=d.k),
rec AS (SELECT record_id, num, count(DISTINCT coalesce(CAST(funder_id AS STRING), k)) listers, max(funder_id) funder_id, count_if(funder_id IS NULL) unresolved
 FROM named GROUP BY record_id, num),
nums AS (SELECT funder_id, num FROM rec WHERE listers=1 AND unresolved=0
 UNION SELECT funder_id, upper(trim(funder_award_id)) FROM openalex.awards.awards_api
 WHERE provenance NOT IN ('crossref_work_funders','europepmc_work_funders','crossref_work.grants','crossref_work','datacite_work_funders') AND funder_award_id IS NOT NULL AND funder_id IS NOT NULL AND openalex.common.is_usable_award_id(funder_award_id)),
d AS (SELECT DISTINCT funder_id, num, translate(num, '0123456789', '9999999999') l FROM nums),
s AS (SELECT funder_id, 'L' kind, l shape, count(*) n FROM d GROUP BY funder_id, l
 UNION ALL SELECT funder_id, 'G', translate(l, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA'), count(*) FROM d
 GROUP BY funder_id, translate(l, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA'))
SELECT funder_id, kind, shape, n, rank() OVER (PARTITION BY funder_id, kind ORDER BY n DESC) rk FROM s
UNION ALL SELECT funder_id, 'T', '', count(*), 1 FROM d GROUP BY funder_id

-- COMMAND ----------

-- The countries of the authors' institutions, for the papers that have a staged mention.
CREATE OR REPLACE TABLE openalex.funders.funder_mention_author_countries AS
SELECT DISTINCT w.work_id, c country_code FROM openalex.works.work_authorships w
LATERAL VIEW explode(flatten(transform(w.authorships, a -> coalesce(a.countries, array())))) x AS c
WHERE c IS NOT NULL AND w.work_id IN (SELECT DISTINCT work_id FROM openalex.funders.funder_mentions)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_settings AS SELECT false acronym_and_country

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_name_owners AS
SELECT name_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id,
 count(DISTINCT CASE WHEN is_display THEN funder_id END) display_owners
FROM openalex.funders.funder_resolver_names WHERE name_key <> '' GROUP BY name_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_raw_owners AS
SELECT raw_key, count(DISTINCT funder_id) owners FROM openalex.funders.funder_resolver_names WHERE raw_key <> '' GROUP BY raw_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_exact_keys AS
SELECT name_key, max(funder_id) funder_id FROM openalex.funders.funder_resolver_lookup WHERE rule = 'exact' AND name_key <> ''
GROUP BY name_key HAVING count(DISTINCT funder_id) = 1

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_ror_owners AS
SELECT ror_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id
FROM openalex.funders.funder_resolver_catalogue WHERE ror_key IS NOT NULL AND ror_key <> '' GROUP BY ror_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_keys AS
SELECT k, max(nk) nk, max(lk) lk,
 length(max(nk)) - length(replace(max(nk), ' ', '')) + 1 ntok,
 split_part(max(nk), ' ', 1) first_tok,
 reverse(split_part(reverse(max(nk)), ' ', 1)) last_tok
FROM (SELECT lower(trim(funder_name)) k, name_key nk, leaf_key lk FROM openalex.funders.funder_mentions
      WHERE funder_name IS NOT NULL AND name_key IS NOT NULL AND name_key <> '') m
GROUP BY k

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_name_answers AS
SELECT x.k, x.nk, x.lk, x.ntok, x.first_tok, x.last_tok, y.funder_id, y.name_rule
FROM openalex.funders.funder_resolver_step_fr_keys x
JOIN (
 SELECT x.k,
  coalesce(e.funder_id, h.funder_id, hk.funder_id, a.funder_id, t.funder_id, p.funder_id, v.funder_id,
   CASE WHEN afn.funder_id IS NOT NULL THEN af.funder_id END, CASE WHEN aln.funder_id IS NOT NULL THEN al.funder_id END) funder_id,
  CASE WHEN e.funder_id IS NOT NULL THEN 'exact' WHEN coalesce(h.funder_id, hk.funder_id) IS NOT NULL THEN 'hierarchy'
       WHEN a.funder_id IS NOT NULL THEN 'reviewed' WHEN t.funder_id IS NOT NULL THEN 'twin' WHEN p.funder_id IS NOT NULL THEN 'programme'
       WHEN v.funder_id IS NOT NULL OR afn.funder_id IS NOT NULL OR aln.funder_id IS NOT NULL THEN 'variant' END name_rule
 FROM openalex.funders.funder_resolver_step_fr_keys x
 LEFT JOIN openalex.funders.funder_resolver_lookup e ON e.rule = 'exact' AND e.raw_key = x.k
 LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners h ON x.lk IS NOT NULL AND h.name_key = x.lk AND h.owners = 1
 LEFT JOIN openalex.funders.funder_resolver_step_fr_exact_keys hk ON x.lk IS NOT NULL AND hk.name_key = x.lk
 LEFT JOIN openalex.funders.funder_resolver_lookup a ON a.rule = 'reviewed' AND a.raw_key = x.k
 LEFT JOIN openalex.funders.funder_resolver_lookup t ON t.rule = 'twin' AND t.raw_key = x.k
 LEFT JOIN openalex.funders.funder_resolver_lookup p ON p.rule = 'programme' AND p.raw_key = x.k
 LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners v ON v.name_key = x.nk AND v.owners = 1
 LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners af ON x.ntok >= 3 AND length(x.first_tok) BETWEEN 2 AND 8 AND af.owners = 1
   AND af.name_key = substring(x.nk, length(x.first_tok) + 2)
 LEFT JOIN (SELECT DISTINCT funder_id, name_key FROM openalex.funders.funder_resolver_names) afn ON afn.funder_id = af.funder_id AND afn.name_key = x.first_tok
 LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners al ON x.ntok >= 3 AND length(x.last_tok) BETWEEN 2 AND 8 AND al.owners = 1
   AND al.name_key = substring(x.nk, 1, length(x.nk) - length(x.last_tok) - 1)
 LEFT JOIN (SELECT DISTINCT funder_id, name_key FROM openalex.funders.funder_resolver_names) aln ON aln.funder_id = al.funder_id AND aln.name_key = x.last_tok
) y ON y.k = x.k

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_name_holds AS
SELECT a.k, a.funder_id,
 CASE WHEN hd.reason IS NOT NULL THEN hd.reason
  WHEN a.name_rule IN ('exact', 'variant') AND regexp_like(a.nk, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects))*$') THEN 'generic_activity_name'
  WHEN (a.name_rule = 'exact' AND grr.owners > 1) OR (a.name_rule = 'variant' AND gr.owners > 1) THEN 'global_name_ambiguity'
  WHEN a.name_rule IN ('exact', 'variant') AND (c.ror_key IS NULL OR c.ror_key = '') AND a.ntok = 1 THEN 'undocumented_short_name'
  WHEN a.name_rule IN ('exact', 'variant') AND a.nk <> c.display_key AND ro.owners > 1 THEN 'target_ror_alias_scope'
  WHEN (a.name_rule <> 'variant' AND orr.owners > 1) OR (a.name_rule = 'variant' AND o.owners > 1) OR d.display_owners > 1 THEN 'duplicate_name_identity' END hold_reason
FROM openalex.funders.funder_resolver_step_fr_name_answers a
JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = a.funder_id
LEFT JOIN openalex.funders.funder_resolver_holds hd ON hd.name_key = a.nk
LEFT JOIN (SELECT name_key, count(DISTINCT ror_key) owners FROM openalex.funders.funder_resolver_ror_names GROUP BY name_key) gr ON gr.name_key = a.nk
LEFT JOIN (SELECT raw_key, count(DISTINCT ror_key) owners FROM openalex.funders.funder_resolver_ror_names GROUP BY raw_key) grr ON grr.raw_key = a.k
LEFT JOIN openalex.funders.funder_resolver_step_fr_ror_owners ro ON ro.ror_key = c.ror_key
LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners o ON o.name_key = a.nk
LEFT JOIN openalex.funders.funder_resolver_step_fr_raw_owners orr ON orr.raw_key = a.k
LEFT JOIN openalex.funders.funder_resolver_step_fr_name_owners d ON d.name_key = c.display_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_start_hits AS
SELECT x.k, x.nk, o.funder_id, o.name_key prefix, n.n stop, 0 acronym, substring(x.nk, length(o.name_key) + 2) rest
FROM openalex.funders.funder_resolver_step_fr_name_answers x
JOIN (SELECT 3 n UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
      UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 1
JOIN openalex.funders.funder_resolver_step_fr_name_owners o ON o.owners = 1 AND o.name_key = substring_index(x.nk, ' ', n.n)
WHERE x.funder_id IS NULL AND x.ntok BETWEEN 4 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2
UNION ALL
SELECT x.k, x.nk, o.funder_id, o.name_key, n.n + 1, 0, substring(x.nk, length(x.first_tok) + length(o.name_key) + 3)
FROM openalex.funders.funder_resolver_step_fr_name_answers x
JOIN (SELECT 3 n UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
      UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 2
JOIN openalex.funders.funder_resolver_step_fr_name_owners o ON o.owners = 1 AND o.name_key = substring_index(substring(x.nk, length(x.first_tok) + 2), ' ', n.n)
JOIN openalex.funders.funder_resolver_names a ON a.funder_id = o.funder_id AND a.name_key = x.first_tok
WHERE x.funder_id IS NULL AND x.ntok BETWEEN 5 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2
UNION ALL
SELECT x.k, x.nk, a.funder_id, x.first_tok, 1, 1, substring(x.nk, length(x.first_tok) + 2)
FROM openalex.funders.funder_resolver_step_fr_name_answers x
JOIN openalex.funders.funder_resolver_step_fr_name_owners ao ON ao.name_key = x.first_tok AND ao.owners >= 2
JOIN openalex.funders.funder_resolver_names a ON a.name_key = x.first_tok
WHERE x.funder_id IS NULL AND x.ntok >= 2 AND regexp_like(x.first_tok, '^[a-z][a-z0-9]{2,7}$')
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_names b JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = b.funder_id
                 WHERE b.name_key = x.first_tok AND (c.country_code IS NULL OR trim(c.country_code) = ''))

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_starts AS
SELECT x.k, x.funder_id, x.acronym
FROM (SELECT h.*, dense_rank() OVER (PARTITION BY h.k ORDER BY h.stop DESC, length(h.prefix) DESC) r FROM openalex.funders.funder_resolver_step_fr_start_hits h) x
JOIN openalex.funders.funder_resolver_catalogue xc ON xc.funder_id = x.funder_id
WHERE x.r = 1
 AND split_part(x.rest, ' ', 1) NOT IN ('of', 'for', 'and', 'und', 'et', 'y', 'e', 'or', 'de', 'del', 'des', 'der', 'di', 'do', 'da', 'du', 'van',
   'von', 'in', 'at', 'to', 'from', 'with', 'on', 'by', 'fur', 'pour', 'para', 'per', 'zur', 'zum', 'al', 'la', 'le', 'el')
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_names f JOIN openalex.funders.funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
                 WHERE f.name_key = x.rest AND (fc.country_code IS NULL OR xc.country_code IS NULL OR fc.country_code = xc.country_code))
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds hp WHERE hp.name_key = x.prefix)
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds hn WHERE hn.name_key = x.nk)
 AND NOT regexp_like(x.prefix, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department))*$')

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_ends AS
WITH e AS (
 SELECT x.k, x.nk, o.funder_id, o.name_key tail, n.n, substring(x.nk, 1, length(x.nk) - length(o.name_key) - 1) head
 FROM openalex.funders.funder_resolver_step_fr_name_answers x
 JOIN (SELECT 2 n UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8
       UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 2
 JOIN openalex.funders.funder_resolver_step_fr_name_owners o ON o.owners = 1 AND o.name_key = reverse(substring_index(reverse(x.nk), ' ', n.n))
 WHERE x.funder_id IS NULL AND x.ntok BETWEEN 4 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2),
l AS (SELECT e.*, dense_rank() OVER (PARTITION BY e.k ORDER BY e.n DESC) r FROM e),
s AS (
 SELECT l.k, l.nk, l.funder_id, l.tail, reverse(split_part(reverse(l.head), ' ', 1)) conn,
  substring(l.head, 1, length(l.head) - length(reverse(split_part(reverse(l.head), ' ', 1))) - 1) body
 FROM l WHERE l.r = 1)
SELECT s.k, s.funder_id, 2 acronym
FROM s JOIN openalex.funders.funder_resolver_catalogue sc ON sc.funder_id = s.funder_id
WHERE s.conn IN ('of', 'at', 'in', 'from', 'within', 'under')
 AND sc.country_code IS NOT NULL AND trim(sc.country_code) <> ''
 AND EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_names f JOIN openalex.funders.funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
             WHERE f.name_key = s.body AND fc.country_code IS NOT NULL AND trim(fc.country_code) <> '' AND fc.country_code <> sc.country_code)
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_names f JOIN openalex.funders.funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
                 WHERE f.name_key = s.body AND (fc.country_code IS NULL OR trim(fc.country_code) = '' OR fc.country_code = sc.country_code))
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds hp WHERE hp.name_key = s.tail)
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds hn WHERE hn.name_key = s.nk)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_start_refs AS
SELECT m.mention_id, max(s.funder_id) funder_id, max(s.acronym) acronym
FROM openalex.funders.funder_mentions m
JOIN (SELECT k, funder_id, acronym FROM openalex.funders.funder_resolver_step_fr_starts UNION ALL SELECT k, funder_id, acronym FROM openalex.funders.funder_resolver_step_fr_ends) s ON s.k = lower(trim(m.funder_name))
JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = s.funder_id
JOIN (SELECT DISTINCT work_id, country_code FROM openalex.funders.funder_mention_author_countries) w ON w.work_id = m.work_id AND w.country_code = c.country_code
CROSS JOIN openalex.funders.funder_resolver_step_fr_settings st
WHERE s.acronym <> 1 OR (st.acronym_and_country AND regexp_like(trim(m.funder_name), '^[A-Z][A-Z0-9]{2,7}([^A-Za-z0-9]|$)'))
GROUP BY m.mention_id
HAVING count(DISTINCT s.funder_id) = 1

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fr_grant_doi AS
SELECT n.mention_id, count(DISTINCT g.funder_id) owners, max(g.funder_id) funder_id
FROM openalex.funders.funder_mention_numbers n
JOIN openalex.funders.funder_grant_doi_prefixes g ON g.prefix = regexp_extract(lower(n.award_id), '(^|[^0-9.])(10[.][0-9]{4,9})/[a-z0-9]', 2)
GROUP BY n.mention_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_funder_name_candidates AS
WITH held AS (SELECT a.k, a.nk, a.funder_id FROM openalex.funders.funder_resolver_step_fr_name_answers a JOIN openalex.funders.funder_resolver_step_fr_name_holds h ON h.k = a.k WHERE h.hold_reason IS NOT NULL),
carriers AS (
 SELECT k, funder_id, bool_or(is_display) owns_name
 FROM (SELECT h.k, n.funder_id, n.is_display FROM held h JOIN openalex.funders.funder_resolver_names n ON n.name_key = h.nk
       UNION ALL SELECT k, funder_id, false FROM held) u
 GROUP BY k, funder_id),
ror_side AS (
 SELECT h.k, r.ror_key, max(r.country_code) country_code
 FROM held h JOIN openalex.funders.funder_resolver_ror_names r ON r.name_key = h.nk GROUP BY h.k, r.ror_key),
ror_funders AS (
 SELECT s.k, s.ror_key, s.country_code, c.funder_id, cr.funder_id IS NOT NULL carries
 FROM ror_side s
 LEFT JOIN openalex.funders.funder_resolver_catalogue c ON c.ror_key = s.ror_key
 LEFT JOIN carriers cr ON cr.k = s.k AND cr.funder_id = c.funder_id),
ror_flag AS (SELECT k, ror_key, bool_or(carries) any_carrier, bool_or(funder_id IS NOT NULL) any_funder FROM ror_funders GROUP BY k, ror_key),
cand AS (
 SELECT cr.k, cr.funder_id, cr.owns_name, CAST(NULL AS STRING) rival, CAST(NULL AS STRING) rival_country FROM carriers cr
 UNION ALL
 SELECT f.k, f.funder_id, false, CAST(NULL AS STRING), CAST(NULL AS STRING)
 FROM ror_funders f JOIN ror_flag g ON g.k = f.k AND g.ror_key = f.ror_key
 WHERE f.funder_id IS NOT NULL AND NOT f.carries AND NOT g.any_carrier
 UNION ALL
 SELECT f.k, CAST(NULL AS BIGINT), false, f.ror_key, f.country_code
 FROM ror_funders f JOIN ror_flag g ON g.k = f.k AND g.ror_key = f.ror_key WHERE NOT g.any_funder)
SELECT x.k name_key, coalesce(concat('F', CAST(x.funder_id AS STRING)), concat('R', x.rival)) cand_id, x.funder_id,
 coalesce(max(c.family_id), concat('R', x.rival)) family_id, coalesce(max(c.country_code), max(x.rival_country)) country_code,
 bool_or(x.owns_name) owns_name
FROM cand x LEFT JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = x.funder_id
WHERE x.funder_id IS NULL OR c.funder_id IS NOT NULL
GROUP BY x.k, x.funder_id, x.rival

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_tiebreak_references AS
SELECT m.mention_id reference_key, m.work_id, lower(trim(m.funder_name)) name_key
FROM openalex.funders.funder_mentions m JOIN openalex.funders.funder_resolver_step_fr_name_holds h ON h.k = lower(trim(m.funder_name)) WHERE h.hold_reason IS NOT NULL

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_tiebreak_reference_numbers AS
SELECT n.mention_id reference_key, r.work_id, n.award_id
FROM openalex.funders.funder_mention_numbers n JOIN openalex.funders.funder_resolver_step_tiebreak_references r ON r.reference_key = n.mention_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_funder_tiebreak_number_evidence AS
SELECT x.reference_key, x.work_id, x.cand_id, bool_or(k.funder_id IS NOT NULL) in_registry, bool_or(x.fits_format) fits_format
FROM (SELECT r.reference_key, r.work_id, c.cand_id, c.funder_id,
       openalex.awards.award_norm_key(c.funder_id, n.award_id, 'paper') award_key,
       coalesce(openalex.awards.award_fits_format(c.funder_id, n.award_id), false) fits_format
      FROM openalex.funders.funder_resolver_step_tiebreak_references r
      JOIN openalex.funders.funder_resolver_step_funder_name_candidates c ON c.name_key = r.name_key AND c.funder_id IS NOT NULL
      JOIN openalex.funders.funder_resolver_step_tiebreak_reference_numbers n ON n.reference_key = r.reference_key AND n.work_id = r.work_id) x
LEFT JOIN (SELECT DISTINCT funder_id, award_key FROM openalex.funders.funder_registry_keys) k ON k.funder_id = x.funder_id AND k.award_key = x.award_key
GROUP BY x.reference_key, x.work_id, x.cand_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_funder_tiebreak AS
WITH wc AS (SELECT DISTINCT work_id, country_code FROM openalex.funders.funder_mention_author_countries WHERE country_code IS NOT NULL),
has_wc AS (SELECT DISTINCT work_id FROM wc),
rc AS (
 SELECT r.reference_key, r.work_id, c.cand_id, c.funder_id, c.family_id, coalesce(c.owns_name, false) owns_name,
  (c.country_code IS NULL OR trim(c.country_code) = '') no_country,
  w.work_id IS NOT NULL in_country,
  coalesce(e.in_registry, false) in_registry, coalesce(e.fits_format, false) fits_format
 FROM openalex.funders.funder_resolver_step_tiebreak_references r
 JOIN openalex.funders.funder_resolver_step_funder_name_candidates c ON c.name_key = r.name_key
 LEFT JOIN wc w ON w.work_id = r.work_id AND w.country_code = c.country_code
 LEFT JOIN openalex.funders.funder_resolver_step_funder_tiebreak_number_evidence e ON e.reference_key = r.reference_key AND e.work_id = r.work_id AND e.cand_id = c.cand_id
),
fam AS (
 SELECT reference_key, work_id, family_id,
  bool_and(funder_id IS NULL) rival, count(*) members,
  bool_or(in_country) in_paper, bool_and(no_country) no_country,
  bool_or(in_registry) in_registry, bool_or(fits_format) fits_format, bool_or(owns_name) owns_name,
  count_if(owns_name) n_own, max(CASE WHEN owns_name THEN funder_id END) f_own,
  count_if(in_registry) n_reg, max(CASE WHEN in_registry THEN funder_id END) f_reg,
  count_if(fits_format) n_fmt, max(CASE WHEN fits_format THEN funder_id END) f_fmt,
  count_if(in_country) n_in, max(CASE WHEN in_country THEN funder_id END) f_in,
  max(funder_id) f_any
 FROM rc GROUP BY reference_key, work_id, family_id
),
ref AS (
 SELECT reference_key, work_id,
  count_if(in_paper OR no_country) n_live, count_if(in_paper) n_in, bool_or(owns_name) any_owner,
  max(CASE WHEN in_paper THEN family_id END) p_in, bool_or(in_paper AND owns_name) in_owns,
  count_if((in_paper OR no_country) AND in_registry) t_reg, max(CASE WHEN (in_paper OR no_country) AND in_registry THEN family_id END) p_t_reg,
  count_if((in_paper OR no_country) AND fits_format) t_fmt, max(CASE WHEN (in_paper OR no_country) AND fits_format THEN family_id END) p_t_fmt,
  count_if(in_paper AND owns_name) t_own, max(CASE WHEN in_paper AND owns_name THEN family_id END) p_t_own,
  count_if(in_registry) a_reg, max(CASE WHEN in_registry THEN family_id END) p_a_reg,
  count_if(fits_format) a_fmt, max(CASE WHEN fits_format THEN family_id END) p_a_fmt
 FROM fam GROUP BY reference_key, work_id
),
pick AS (
 SELECT ref.*,
  CASE
   WHEN n_live = 1 AND n_in = 1 AND (in_owns OR NOT any_owner) THEN p_in
   WHEN n_live > 1 AND t_reg = 1 THEN p_t_reg
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 1 THEN p_t_fmt
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 0 AND t_own = 1 THEN p_t_own
  END family_id,
  CASE
   WHEN n_live = 1 AND n_in = 1 AND (in_owns OR NOT any_owner) THEN 'country'
   WHEN n_live > 1 AND t_reg = 1 THEN 'country_tie_registry'
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 1 THEN 'country_tie_format'
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 0 AND t_own = 1 THEN 'country_tie_own_name'
  END path
 FROM ref
)
SELECT p.reference_key, p.work_id,
 CASE WHEN p.family_id IS NULL OR f.rival
        OR (p.a_reg = 1 AND p.p_a_reg <> p.family_id) OR (p.a_reg = 0 AND p.a_fmt = 1 AND p.p_a_fmt <> p.family_id) THEN NULL
      WHEN f.members = 1 THEN f.f_any WHEN f.n_own = 1 THEN f.f_own WHEN f.n_reg = 1 THEN f.f_reg WHEN f.n_fmt = 1 THEN f.f_fmt WHEN f.n_in = 1 THEN f.f_in END funder_id,
 p.path resolution_path,
 CASE WHEN p.family_id IS NOT NULL AND ((p.a_reg = 1 AND p.p_a_reg <> p.family_id) OR (p.a_reg = 0 AND p.a_fmt = 1 AND p.p_a_fmt <> p.family_id)) THEN 'number_points_to_another_candidate'
      WHEN p.family_id IS NOT NULL AND f.rival THEN 'match_has_no_funder_record'
      WHEN p.family_id IS NOT NULL AND NOT (f.members = 1 OR f.n_own = 1 OR f.n_reg = 1 OR f.n_fmt = 1 OR f.n_in = 1) THEN 'several_records_of_one_family'
      WHEN p.family_id IS NOT NULL THEN NULL
      WHEN h.work_id IS NULL THEN 'paper_has_no_author_country'
      WHEN p.n_live = 0 THEN 'no_candidate_in_author_countries'
      WHEN p.n_live = 1 AND p.n_in = 1 THEN 'name_is_another_funders_own_name'
      WHEN p.n_live = 1 THEN 'only_candidate_has_no_country'
      ELSE 'several_candidates_in_author_countries' END hold_reason
FROM pick p
LEFT JOIN fam f ON f.reference_key = p.reference_key AND f.work_id = p.work_id AND f.family_id = p.family_id
LEFT JOIN has_wc h ON h.work_id = p.work_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_first_pass AS
WITH base AS (
 SELECT m.mention_id, m.source, m.record_id, m.work_id,
  a.funder_id name_funder_id, a.name_rule, h.hold_reason name_hold,
  g.funder_id grant_prefix_funder_id, t.funder_id tiebreak_funder_id, t.resolution_path tiebreak_path,
  s.funder_id starts_funder_id, s.acronym starts_acronym,
  CASE WHEN m.source = 'datacite' THEN r.funder_id END ror_funder_id
 FROM openalex.funders.funder_mentions m
 LEFT JOIN (SELECT a.* FROM openalex.funders.funder_resolver_step_fr_name_answers a JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = a.funder_id) a ON a.k = lower(trim(m.funder_name))
 LEFT JOIN openalex.funders.funder_resolver_step_fr_name_holds h ON h.k = a.k
 LEFT JOIN openalex.funders.funder_resolver_step_fr_grant_doi g ON g.mention_id = m.mention_id AND g.owners = 1
 LEFT JOIN openalex.funders.funder_resolver_step_funder_tiebreak t ON t.reference_key = m.mention_id
 LEFT JOIN openalex.funders.funder_resolver_step_fr_start_refs s ON s.mention_id = m.mention_id
 LEFT JOIN openalex.funders.funder_resolver_step_fr_ror_owners r ON r.ror_key = m.deposit_ror AND r.owners = 1
),
named AS (
 SELECT b.*,
  coalesce(name_funder_id, grant_prefix_funder_id, starts_funder_id) nf,
  CASE WHEN name_funder_id IS NOT NULL THEN name_rule WHEN grant_prefix_funder_id IS NOT NULL THEN 'grant DOI'
       WHEN starts_funder_id IS NOT NULL AND starts_acronym = 1 THEN 'acronym and country'
       WHEN starts_funder_id IS NOT NULL AND starts_acronym = 2 THEN 'ends with its parent'
       WHEN starts_funder_id IS NOT NULL THEN 'starts with' END np,
  CASE WHEN name_funder_id IS NULL OR name_hold IS NULL THEN NULL
       WHEN grant_prefix_funder_id = name_funder_id THEN 'grant DOI'
       WHEN tiebreak_funder_id = name_funder_id AND name_hold IN ('global_name_ambiguity', 'duplicate_name_identity', 'target_ror_alias_scope', 'undocumented_short_name') THEN tiebreak_path
  END confirmed_by
 FROM base b
)
SELECT mention_id, source, record_id, work_id,
 CASE WHEN ror_funder_id IS NOT NULL AND NOT (nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id) THEN ror_funder_id ELSE nf END funder_id,
 CASE WHEN ror_funder_id IS NOT NULL AND NOT (nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id) THEN 'ROR' ELSE np END resolution_path,
 CASE WHEN ror_funder_id IS NOT NULL AND nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id THEN 'ror_and_name_disagree'
      WHEN ror_funder_id IS NOT NULL THEN NULL
      WHEN name_funder_id IS NOT NULL AND name_hold IS NOT NULL AND confirmed_by IS NULL THEN name_hold END hold_reason,
 confirmed_by, name_funder_id, name_rule, name_hold, grant_prefix_funder_id, tiebreak_funder_id, starts_funder_id, ror_funder_id
FROM named

-- COMMAND ----------

SELECT assert_true(count(*)=count(DISTINCT mention_id),'Funder resolver: more than one first-pass answer for a mention') FROM openalex.funders.funder_resolver_first_pass

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.funders.funder_loose_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$
"""The one normal form of a written funder name (oxjob #2373, the shared funder name matcher).

Every reader (Crossref, DataCite, Europe PMC, PDF and landing-page text, funders' own lists) and the funder catalogue pass a
name through funder_name_key before comparing, so "Austrian Science Fund (FWF)" with its brackets as HTML character references,
"AUSTRIAN SCIENCE FUND (FWF)" and "Austrian Science Fund (FWF)" are one key. Pure Python with no dependencies: the same text is
the body of the Unity Catalog function openalex.funders.funder_name_key (FunderResolverFunctions publishes it) and is imported
by the tests. So it holds no semicolon, not even in a comment: the SQL warehouse's statement splitter cuts a dollar-quoted
function body at one (30 Nov 2026).

What it does, in order:
  1. HTML character references are decoded, up to three times (an escaped "&amp" before "#x28" is a double escape), and
     markup tags dropped.
  2. Unicode is folded: compatibility forms (full-width letters, ligatures), accents, and the letters NFKD leaves alone.
  3. Lower case. "&" becomes "and", dotted initials join ("U.S." -> "us"), apostrophes are dropped ("People's" -> "peoples").
  4. Every other run of punctuation or space becomes one space, and the word "the" is dropped.
It never drops a bracketed acronym or a programme: those are rules of the resolver, not of the key.
"""
import html
import re
import unicodedata

_FOLD = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'đ': 'd', 'Đ': 'D', 'ð': 'd', 'Ð': 'D', 'ß': 'ss', 'æ': 'ae', 'Æ': 'AE',
                       'œ': 'oe', 'Œ': 'OE', 'ı': 'i', 'þ': 'th', 'Þ': 'TH', 'ħ': 'h', 'Ħ': 'H', 'ŧ': 't', 'Ŧ': 'T'})
_TAG = re.compile(r'</?[A-Za-z][A-Za-z0-9:-]{0,15}(?:\s[^<>]{0,60})?/?>')
_INITIALS = re.compile(r'(?<![a-z0-9])((?:[a-z]\.\s?){2,})')
_APOSTROPHE = re.compile("['‘’ʼ`´]")
_NOT_WORD = re.compile(r'[\W_]+', re.UNICODE)
_THE = re.compile(r'(?:^| )the(?= |$)')


def funder_name_key(name):
    if name is None:
        return None
    s = name
    for _ in range(3):
        t = html.unescape(s)
        if t == s:
            break
        s = t
    s = _TAG.sub(' ', s)
    s = unicodedata.normalize('NFKD', s.translate(_FOLD))
    s = ''.join(c for c in s if not unicodedata.combining(c)).translate(_FOLD).lower()
    s = s.replace('&', ' and ')
    s = _INITIALS.sub(lambda m: re.sub(r'[.\s]', '', m.group(1)) + ' ', s)
    s = _APOSTROPHE.sub('', s)
    s = _NOT_WORD.sub(' ', s).strip()
    s = _THE.sub('', s).strip()
    return re.sub(' +', ' ', s)


_PIPE = re.compile('[|∣¦｜]')


def funder_leaf_key(name):
    """The key of the last part of a piped name ("HHS | NIH | National Cancer Institute", "NWO ∣ Exacte en
    Natuurwetenschappen"): the most specific body. None when the name has no pipe, or nothing after the last one."""
    if name is None or not _PIPE.search(name):
        return None
    return funder_name_key(_PIPE.split(name)[-1]) or None


# ---- v0.1 (name-matcher-mm, 21 Nov 2026): a looser key, used only by funder_resolver_loose.sql for names the resolver leaves
# unanswered. Built from the gold set v1's error classes (spelling, plural, word order and language variants), measured on the
# holdout gold set v1b.
_LOOSE_STOP = frozenset('and of for the de la le les des du der die das den und di del della da do dos das e et y en in on to a an '
                        'fur pour para per zur zum van von voor'.split())
_COUNTRY_ADJ = {
    'american': 'america', 'australian': 'australia', 'austrian': 'austria', 'belgian': 'belgium', 'brazilian': 'brazil',
    'british': 'britain', 'canadian': 'canada', 'chilean': 'chile', 'chinese': 'china', 'colombian': 'colombia', 'czech': 'czechia',
    'danish': 'denmark', 'dutch': 'netherlands', 'egyptian': 'egypt', 'estonian': 'estonia', 'european': 'europe', 'finnish': 'finland',
    'french': 'france', 'german': 'germany', 'greek': 'greece', 'hungarian': 'hungary', 'indian': 'india', 'indonesian': 'indonesia',
    'iranian': 'iran', 'irish': 'ireland', 'israeli': 'israel', 'italian': 'italy', 'japanese': 'japan', 'korean': 'korea',
    'malaysian': 'malaysia', 'mexican': 'mexico', 'norwegian': 'norway', 'pakistani': 'pakistan', 'polish': 'poland',
    'portuguese': 'portugal', 'romanian': 'romania', 'russian': 'russia', 'scottish': 'scotland', 'singaporean': 'singapore',
    'slovak': 'slovakia', 'slovenian': 'slovenia', 'spanish': 'spain', 'swedish': 'sweden', 'swiss': 'switzerland',
    'taiwanese': 'taiwan', 'thai': 'thailand', 'turkish': 'turkey', 'ukrainian': 'ukraine', 'vietnamese': 'vietnam', 'welsh': 'wales',
    'youth': 'young'}   # programme names alternate "Youth" and "Young" ("Distinguished Youth/Young Scholars")


def _singular(w):
    if len(w) > 4 and w.endswith('ies'):
        return w[:-3] + 'y'
    if len(w) > 4 and w.endswith('s') and not w.endswith(('ss', 'us', 'is', 'os')):
        return w[:-1]
    return w


def funder_loose_key(name):
    """funder_name_key, then: connector words dropped ("and", "of", "de", ...), plurals made singular ("Sciences" ->
    "science", "Societies" -> "society"), a country adjective written as the country ("Canadian" -> "canada"). So
    "Natural Science and Engineering Research Council of Canada" and "Natural Sciences and Engineering Research Council of
    Canada" share a key, as do "Canadian Foundation for Innovation" and "Canada Foundation for Innovation"."""
    k = funder_name_key(name)
    if not k:
        return k
    toks = [_COUNTRY_ADJ.get(t, t) for t in k.split() if t not in _LOOSE_STOP]
    return ' '.join(_singular(t) for t in toks)


# ---- round 5 (name-matcher, 23 Nov 2026): a key for text whose accented letters were lost or garbled, used only by
# funder_resolver_loose.sql's encoding rule. Round 4 (OPEN-CLASSES.md): 1.1% of the Crossref-ID gold list was such text.
def funder_repair(name):
    """UTF-8 text that was read as Latin-1 and written back ("FundaÃ§Ã£o" -> "Fundação"), unchanged when that round trip fails."""
    if name is None:
        return None
    try:
        return name.encode('latin-1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return name


def funder_skeleton_key(name):
    """Lower-case ASCII letters only, after the repair above, every other character dropped. "Funda??o de Amparo ? Pesquisa"
    and "Fundação de Amparo à Pesquisa" share it, because both lose the same letters."""
    if name is None:
        return None
    return re.sub(r'[^a-z]', '', funder_repair(name).lower())

return funder_loose_key(name)
$$

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.funders.funder_skeleton_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$
"""The one normal form of a written funder name (oxjob #2373, the shared funder name matcher).

Every reader (Crossref, DataCite, Europe PMC, PDF and landing-page text, funders' own lists) and the funder catalogue pass a
name through funder_name_key before comparing, so "Austrian Science Fund (FWF)" with its brackets as HTML character references,
"AUSTRIAN SCIENCE FUND (FWF)" and "Austrian Science Fund (FWF)" are one key. Pure Python with no dependencies: the same text is
the body of the Unity Catalog function openalex.funders.funder_name_key (FunderResolverFunctions publishes it) and is imported
by the tests. So it holds no semicolon, not even in a comment: the SQL warehouse's statement splitter cuts a dollar-quoted
function body at one (30 Nov 2026).

What it does, in order:
  1. HTML character references are decoded, up to three times (an escaped "&amp" before "#x28" is a double escape), and
     markup tags dropped.
  2. Unicode is folded: compatibility forms (full-width letters, ligatures), accents, and the letters NFKD leaves alone.
  3. Lower case. "&" becomes "and", dotted initials join ("U.S." -> "us"), apostrophes are dropped ("People's" -> "peoples").
  4. Every other run of punctuation or space becomes one space, and the word "the" is dropped.
It never drops a bracketed acronym or a programme: those are rules of the resolver, not of the key.
"""
import html
import re
import unicodedata

_FOLD = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'đ': 'd', 'Đ': 'D', 'ð': 'd', 'Ð': 'D', 'ß': 'ss', 'æ': 'ae', 'Æ': 'AE',
                       'œ': 'oe', 'Œ': 'OE', 'ı': 'i', 'þ': 'th', 'Þ': 'TH', 'ħ': 'h', 'Ħ': 'H', 'ŧ': 't', 'Ŧ': 'T'})
_TAG = re.compile(r'</?[A-Za-z][A-Za-z0-9:-]{0,15}(?:\s[^<>]{0,60})?/?>')
_INITIALS = re.compile(r'(?<![a-z0-9])((?:[a-z]\.\s?){2,})')
_APOSTROPHE = re.compile("['‘’ʼ`´]")
_NOT_WORD = re.compile(r'[\W_]+', re.UNICODE)
_THE = re.compile(r'(?:^| )the(?= |$)')


def funder_name_key(name):
    if name is None:
        return None
    s = name
    for _ in range(3):
        t = html.unescape(s)
        if t == s:
            break
        s = t
    s = _TAG.sub(' ', s)
    s = unicodedata.normalize('NFKD', s.translate(_FOLD))
    s = ''.join(c for c in s if not unicodedata.combining(c)).translate(_FOLD).lower()
    s = s.replace('&', ' and ')
    s = _INITIALS.sub(lambda m: re.sub(r'[.\s]', '', m.group(1)) + ' ', s)
    s = _APOSTROPHE.sub('', s)
    s = _NOT_WORD.sub(' ', s).strip()
    s = _THE.sub('', s).strip()
    return re.sub(' +', ' ', s)


_PIPE = re.compile('[|∣¦｜]')


def funder_leaf_key(name):
    """The key of the last part of a piped name ("HHS | NIH | National Cancer Institute", "NWO ∣ Exacte en
    Natuurwetenschappen"): the most specific body. None when the name has no pipe, or nothing after the last one."""
    if name is None or not _PIPE.search(name):
        return None
    return funder_name_key(_PIPE.split(name)[-1]) or None


# ---- v0.1 (name-matcher-mm, 21 Nov 2026): a looser key, used only by funder_resolver_loose.sql for names the resolver leaves
# unanswered. Built from the gold set v1's error classes (spelling, plural, word order and language variants), measured on the
# holdout gold set v1b.
_LOOSE_STOP = frozenset('and of for the de la le les des du der die das den und di del della da do dos das e et y en in on to a an '
                        'fur pour para per zur zum van von voor'.split())
_COUNTRY_ADJ = {
    'american': 'america', 'australian': 'australia', 'austrian': 'austria', 'belgian': 'belgium', 'brazilian': 'brazil',
    'british': 'britain', 'canadian': 'canada', 'chilean': 'chile', 'chinese': 'china', 'colombian': 'colombia', 'czech': 'czechia',
    'danish': 'denmark', 'dutch': 'netherlands', 'egyptian': 'egypt', 'estonian': 'estonia', 'european': 'europe', 'finnish': 'finland',
    'french': 'france', 'german': 'germany', 'greek': 'greece', 'hungarian': 'hungary', 'indian': 'india', 'indonesian': 'indonesia',
    'iranian': 'iran', 'irish': 'ireland', 'israeli': 'israel', 'italian': 'italy', 'japanese': 'japan', 'korean': 'korea',
    'malaysian': 'malaysia', 'mexican': 'mexico', 'norwegian': 'norway', 'pakistani': 'pakistan', 'polish': 'poland',
    'portuguese': 'portugal', 'romanian': 'romania', 'russian': 'russia', 'scottish': 'scotland', 'singaporean': 'singapore',
    'slovak': 'slovakia', 'slovenian': 'slovenia', 'spanish': 'spain', 'swedish': 'sweden', 'swiss': 'switzerland',
    'taiwanese': 'taiwan', 'thai': 'thailand', 'turkish': 'turkey', 'ukrainian': 'ukraine', 'vietnamese': 'vietnam', 'welsh': 'wales',
    'youth': 'young'}   # programme names alternate "Youth" and "Young" ("Distinguished Youth/Young Scholars")


def _singular(w):
    if len(w) > 4 and w.endswith('ies'):
        return w[:-3] + 'y'
    if len(w) > 4 and w.endswith('s') and not w.endswith(('ss', 'us', 'is', 'os')):
        return w[:-1]
    return w


def funder_loose_key(name):
    """funder_name_key, then: connector words dropped ("and", "of", "de", ...), plurals made singular ("Sciences" ->
    "science", "Societies" -> "society"), a country adjective written as the country ("Canadian" -> "canada"). So
    "Natural Science and Engineering Research Council of Canada" and "Natural Sciences and Engineering Research Council of
    Canada" share a key, as do "Canadian Foundation for Innovation" and "Canada Foundation for Innovation"."""
    k = funder_name_key(name)
    if not k:
        return k
    toks = [_COUNTRY_ADJ.get(t, t) for t in k.split() if t not in _LOOSE_STOP]
    return ' '.join(_singular(t) for t in toks)


# ---- round 5 (name-matcher, 23 Nov 2026): a key for text whose accented letters were lost or garbled, used only by
# funder_resolver_loose.sql's encoding rule. Round 4 (OPEN-CLASSES.md): 1.1% of the Crossref-ID gold list was such text.
def funder_repair(name):
    """UTF-8 text that was read as Latin-1 and written back ("FundaÃ§Ã£o" -> "Fundação"), unchanged when that round trip fails."""
    if name is None:
        return None
    try:
        return name.encode('latin-1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return name


def funder_skeleton_key(name):
    """Lower-case ASCII letters only, after the repair above, every other character dropped. "Funda??o de Amparo ? Pesquisa"
    and "Fundação de Amparo à Pesquisa" share it, because both lose the same letters."""
    if name is None:
        return None
    return re.sub(r'[^a-z]', '', funder_repair(name).lower())

return funder_skeleton_key(name)
$$

-- COMMAND ----------

-- Every name of every funder, and of every ROR organisation, in loose-key form (v0.1).
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_loose_names AS SELECT DISTINCT openalex.funders.funder_loose_key(raw_key) loose_key, funder_id FROM openalex.funders.funder_resolver_names

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_ror_loose AS SELECT DISTINCT openalex.funders.funder_loose_key(raw_key) loose_key, ror_key FROM openalex.funders.funder_resolver_ror_names

-- COMMAND ----------

-- funder_resolver_name_table: exact SQL mirror of notebooks/funders/resolver/funder_name_table.csv (v0.4, model-labelled, for review)
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_name_table AS
SELECT decode(unhex(raw_key),'UTF-8') raw_key, decode(unhex(country),'UTF-8') country, funder_id FROM VALUES
 ('6e69636864206e696820686873','2a',4320337611),
 ('696e7472616d7572616c206e696820686873','2a',4320332161),
 ('6d696e6973747279206f6620656475636174696f6e','434e',4320321106),
 ('6d696e6973747279206f6620656475636174696f6e','494e',4320322724),
 ('6d696e6973747279206f6620656475636174696f6e','4a50',4320320912),
 ('6d696e6973747279206f6620656475636174696f6e','4b52',4320321408),
 ('6d696e6973747279206f6620656475636174696f6e','5457',4320311687),
 ('70687320686873','2a',4320332505),
 ('7573646f652c2077617368696e67746f6e2c2064632028756e697465642073746174657329','2a',4320306084),
 ('666963206e696820686873','2a',4320337356),
 ('6a737073206b616b656e6869','2a',4320334764),
 ('6e696164646b206e696820686873','2a',4320337357),
 ('6d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','434e',4320321540),
 ('6d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','4b52',4320322108),
 ('6d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','5457',4320322795),
 ('6d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','564e',4320309618),
 ('626c7264207661','2a',4320309842),
 ('6d696e6973747279206f6620656475636174696f6e','5448',4320311649),
 ('63616e61646120666f756e646174696f6e20666f7220696e6e6f766174696f6e','2a',4320319952),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f67792c206d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320320719),
 ('696e7472616d7572616c2063646320686873','2a',4320332162),
 ('74656c6574686f6e','2a',4320321179),
 ('6d696e6973747279206f66206865616c746820616e642077656c66617265','4a50',4320321945),
 ('6d696e6973747279206f66206865616c746820616e642077656c66617265','4b52',4320322034),
 ('6d696e6973747279206f66206865616c746820616e642077656c66617265','5457',4320310848),
 ('6575726f7065616e20636f6d6d697373696f6e20667037','2a',4320320300),
 ('7369636875616e20736369656e636520616e6420746563686e6f6c6f67792070726f6772616d','2a',4320322922),
 ('6e6174696f6e616c20696e73746974757465206f66206865616c7468','5553',4320332161),
 ('6e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320321001),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','494e',4320320719),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','5048',4320326716),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','5a41',4320320691),
 ('6e6f766172746973','2a',4320307778),
 ('657263','2a',4320338335),
 ('636869656620736369656e74697374206f6666696365','2a',4320333685),
 ('63737264207661','2a',4320333868),
 ('726573656172636820636f756e63696c206f662066696e6c616e64','2a',4320321108),
 ('626f656872696e67657220696e67656c6865696d','2a',4320310441),
 ('7461697368616e207363686f6c61722070726f6a656374206f66207368616e646f6e672070726f76696e6365','2a',4320326185),
 ('7368656e7a68656e20736369656e636520616e6420746563686e6f6c6f67792070726f6772616d','2a',4320326705),
 ('6d6572636b','4341',4320307776),
 ('6d6572636b','5553',4320307776),
 ('6e6174696f6e616c20736369656e636520666f756e646174696f6e20286e736629','2a',4320306076),
 ('6665646572','2a',4320335322),
 ('6e6174696f6e616c206869676820746563686e6f6c6f677920726573656172636820616e6420646576656c6f706d656e742070726f6772616d206f66206368696e61','2a',4320321540),
 ('6d656474726f6e6963','2a',4320307813),
 ('6368696e61206167726963756c747572652072657365617263682073797374656d','2a',4320335447),
 ('68737264207661','2a',4320309610),
 ('706f73746772616475617465207265736561726368202620707261637469636520696e6e6f766174696f6e2070726f6772616d206f66206a69616e6773752070726f76696e6365','2a',4320335769),
 ('66756e6461c3a7c3a36f20706172612061206369c3aa6e6369612065207465636e6f6c6f676961','2a',4320334779),
 ('6165726f6e6175746963616c20736369656e636520666f756e646174696f6e206f66206368696e61','2a',4320322857),
 ('666f756e646174696f6e20666f7220736369656e636520616e6420746563686e6f6c6f6779','5054',4320334779),
 ('6e6174696f6e616c20736369656e636520666f756e646174696f6e20286e736629','5553',4320306076),
 ('64616e6d61726b73206672696520666f72736b6e696e6773666f6e64','2a',4320322928),
 ('7368616e67686169207361696c696e672070726f6772616d','2a',4320321885),
 ('616262766965','2a',4320309117),
 ('727264207661','2a',4320332403),
 ('6a69616e6778692070726f76696e6369616c206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320322665),
 ('6e6174696f6e616c206b65792062617369632072657365617263682070726f6772616d206f66206368696e61','2a',4320335777),
 ('6e7266','4b52',4320322120),
 ('6e7266','5a41',4320320671),
 ('6368616e672067756e67206d656d6f7269616c20686f73706974616c','2a',4320322767),
 ('63736972','494e',4320320721),
 ('63736972','5a41',4320320682),
 ('666f6e6465637974','434c',4320338073),
 ('6d696e6973747279206f66206865616c7468','4252',4320323916),
 ('6d696e6973747279206f66206865616c7468','435a',4320321798),
 ('6d696e6973747279206f66206865616c7468','4954',4320321781),
 ('6d696e6973747279206f66206865616c7468','4a50',4320321945),
 ('6d696e6973747279206f66206865616c7468','4b52',4320322034),
 ('6d696e6973747279206f66206865616c7468','5347',4320320697),
 ('706f6c697368206d696e6973747279206f6620736369656e636520616e642068696768657220656475636174696f6e','2a',4320322733),
 ('736369656e636520616e6420746563686e6f6c6f677920646576656c6f706d656e742066756e64','4547',4320321655),
 ('736369656e636520616e6420746563686e6f6c6f677920646576656c6f706d656e742066756e64','4d4f',4320323893),
 ('6d696e65636f','2a',4320321837),
 ('63616d7320696e6e6f766174696f6e2066756e6420666f72206d65646963616c20736369656e636573','2a',4320323137),
 ('696e7472616d7572616c20657061','2a',4320306107),
 ('6d696e6973747279206f662068696768657220656475636174696f6e','4547',4320321147),
 ('6d696e6973747279206f662068696768657220656475636174696f6e','4951',4320324334),
 ('6d696e6973747279206f662068696768657220656475636174696f6e','4d59',4320321709),
 ('6e61747572616c20736369656e63657320616e6420656e67696e656572696e6720726573656172636820636f756e63696c','2a',4320334593),
 ('6261796572','2a',4320307771),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','414d',4320310936),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','4247',4320323573),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','504c',4320322733),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','5255',4320321912),
 ('6575','2a',4320320300),
 ('6d696e6973747279206f6620736369656e636520616e642068696768657220656475636174696f6e','504c',4320322733),
 ('6d696e6973747279206f6620736369656e636520616e642068696768657220656475636174696f6e','5255',4320327494),
 ('63616d7320696e6e6f766174696f6e2066756e6420666f72206d65646963616c20736369656e636573','2a',4320336738),
 ('696e7472616d7572616c206e69737420646f63','2a',4320332178),
 ('6e736620286e6174696f6e616c20736369656e636520666f756e646174696f6e29','2a',4320306076),
 ('756763','494e',4320320767),
 ('6775616e67646f6e672070726f76696e6369616c206465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320324202),
 ('6e6174696f6e616c206b657920726573656172636820616e6420646576656c6f706d656e7420706c616e','2a',4320335777),
 ('7368616e67686169206d756e69636970616c20736369656e636520616e6420746563686e6f6c6f6779206d616a6f722070726f6a656374','2a',4320321885),
 ('6d696e6973747279206f66206865616c7468','4553',4320322131),
 ('6d696e6973747279206f66206865616c7468','4652',4320322734),
 ('706f7374646f63746f72616c2066656c6c6f77736869702070726f6772616d206f662063707366','2a',4320321543),
 ('7573646f65206f6666696365206f6620656e7669726f6e6d656e74616c20726573746f726174696f6e20616e64207761737465206d616e6167656d656e742c2077617368696e67746f6e2c2064632028756e697465642073746174657329','2a',4320332361),
 ('6f646364632063646320686873','2a',4320332162),
 ('686f6e67206b6f6e67207265736561726368206772616e747320636f756e63696c','2a',4320321592),
 ('756e6976657273697479206f662063616c69666f726e6961','2a',4320308590),
 ('6e6174696f6e616c206b657920726573656172636820616e6420646576656c6f706d656e742070726f6a656374206f66206368696e61','2a',4320335777),
 ('6e6174696f6e616c20736369656e63652063656e746572','504c',4320322511),
 ('7368616e676861692070756a69616e672070726f6772616d','2a',4320321885),
 ('62756e6465736d696e697374657269756d2066c3bc7220666f72736368756e672c20746563686e6f6c6f67696520756e64207261756d6661687274','2a',4320321114),
 ('706f727475677565736520666f756e646174696f6e20666f7220736369656e636520616e6420746563686e6f6c6f6779','2a',4320334779),
 ('6e6174696f6e616c20726573656172636820666f756e646174696f6e206f6620736f75746820616672696361','2a',4320320671),
 ('6e61747572616c20736369656e636520666f756e646174696f6e2070726f6a656374206f662063686f6e6771696e67','2a',4320323172),
 ('636372206e696820686873','2a',2860323509),
 ('63686f6e6771696e67206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320323172),
 ('696e6e6f766174696f6e2066756e64','444b',4320313796),
 ('6e6174696f6e616c206d756c7469706c652073636c65726f73697320736f6369657479','2a',4320306161),
 ('6775616e67646f6e672070726f76696e6365','2a',4320321586),
 ('7265736561726368206772616e747320636f756e63696c206f6620686f6e67206b6f6e67','2a',4320321592),
 ('7374617465206167656e6379206f66207265736561726368','2a',4320335598),
 ('63656e7472616c207075626c69632d696e74657265737420736369656e746966696320696e737469747574696f6e20626173616c2072657365617263682066756e64','2a',4320329696),
 ('696e6e6f766174696f6e2070726f6772616d20666f72207175616e74756d20736369656e636520616e6420746563686e6f6c6f6779','2a',4320321540),
 ('6a7374','2a',4320334789),
 ('6e61747572616c20736369656e63652062617369632072657365617263682070726f6772616d206f6620736861616e7869','2a',4320336567),
 ('6e6174696f6e616c206869676820746563686e6f6c6f677920726573656172636820616e6420646576656c6f706d656e742070726f6772616d206f66206368696e61','2a',4320335773),
 ('6368696e61206167726963756c747572652072657365617263682073797374656d206f66206d6f6620616e64206d617261','2a',4320335447),
 ('6465706172746d656e74206f662062696f746563686e6f6c6f6779','494e',4320320717),
 ('66756e64616d656e74616c2072657365617263682066756e6473','2a',4320335787),
 ('6974616c69616e206d696e6973747279206f6620756e697665727369747920616e64207265736561726368','2a',4320331528),
 ('6d696e6973746572696f2064652065636f6e6f6d3f61207920636f6d7065746974697669646164','2a',4320321837),
 ('736369656e636520616e6420746563686e6f6c6f67792070726f6772616d206f66206775616e677a686f75','2a',4320335480),
 ('7368616e646f6e672070726f76696e6365','2a',4320338074),
 ('696e646570656e64656e742072657365617263682066756e642064656e6d61726b','2a',4320322928),
 ('6d6f7374','434e',4320321540),
 ('6d6f7374','5457',4320322795),
 ('706f7374646f63746f72616c20736369656e636520666f756e646174696f6e206f66206368696e61','2a',4320321543),
 ('706f7374677261647561746520726573656172636820616e6420707261637469636520696e6e6f766174696f6e2070726f6772616d206f66206a69616e6773752070726f76696e6365','2a',4320335769),
 ('6465706172746d656e74206f662062696f746563686e6f6c6f67792c206d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320320717),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f67792c20676f7665726e6d656e74206f6620696e646961','2a',4320320719),
 ('696e73746974757465206f6620696e666f726d6174696f6e202620636f6d6d756e69636174696f6e7320746563686e6f6c6f677920706c616e6e696e672026206576616c756174696f6e','2a',4320335489),
 ('6a6f686e7320686f706b696e7320756e6976657273697479','2a',4320310145),
 ('74616977616e206d696e6973747279206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320322795),
 ('6462742f77656c6c636f6d6520747275737420696e64696120616c6c69616e6365','2a',4320325580),
 ('636f6e73656a6f206e6163696f6e616c2064652068756d616e6964616465732c206369656e636961732079207465636e6f6c6f67c3ad6173','2a',4320321739),
 ('6e61747572616c20736369656e636520666f756e646174696f6e206f6620746865206a69616e6773752068696768657220656475636174696f6e20696e737469747574696f6e73206f66206368696e61','2a',4320335440),
 ('63656e7472616c20756e69766572736974696573','2a',4320335787),
 ('66756e64616d656e74616c2072657365617263682070726f6772616d206f66207368616e78692070726f76696e6365','2a',4320327913),
 ('6e6174696f6e616c206b657920726573656172636820616e6420646576656c6f706d656e7420706c616e206f66206368696e61','2a',4320335777),
 ('736369656e74696669632072657365617263682066756e64206f662068756e616e2070726f76696e6369616c20656475636174696f6e206465706172746d656e74','2a',4320333642),
 ('617263','4155',4320334704),
 ('6d696e6973747279206f6620656475636174696f6e2c2074616977616e','2a',4320311687),
 ('6e6174696f6e616c206b657920726573656172636820616e6420646576656c6f706d656e742070726f6a656374','2a',4320335777),
 ('6e6174696f6e616c206e61747572616c20736369656e63652066756e64206f66206368696e61','2a',4320321001),
 ('7265736561726368206772616e747320636f756e63696c206f662074686520686f6e67206b6f6e67207370656369616c2061646d696e69737472617469766520726567696f6e2c206368696e61','2a',4320321592),
 ('79756e6e616e2066756e64616d656e74616c2072657365617263682070726f6a65637473','2a',4320325440),
 ('626173696320736369656e63652072657365617263682070726f6772616d','4b52',4320322120),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779206f662068756265692070726f76696e6365','2a',4320330031),
 ('656e7669726f6e6d656e74616c2070726f74656374696f6e206167656e6379','4945',4320320835),
 ('656e7669726f6e6d656e74616c2070726f74656374696f6e206167656e6379','5553',4320306107),
 ('6575726f7065616e20636f6d6d756e697479277320736576656e7468206672616d65776f726b2070726f6772616d6d65','2a',4320334960),
 ('6861696e616e2070726f76696e6369616c206e61747572616c20736369656e636520666f756e646174696f6e206f66206368696e61','2a',4320322866),
 ('6e69636864','2a',4320337611),
 ('6368696e657365206e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320321001),
 ('6575726f7065616e20756e696f6e277320686f72697a6f6e203230323020726573656172636820616e6420696e6e6f766174696f6e2070726f6772616d6d65','2a',4320320300),
 ('6865626569206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320322163),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','445a',4320321424),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','4547',4320317084),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','4951',4320324334),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','544e',4320313948),
 ('6e6174696f6e616c2063616e6365722063656e746572','4a50',4320315717),
 ('6e6174696f6e616c2063616e6365722063656e746572','4b52',4320322052),
 ('6e65746865726c616e6473206f7267616e697a6174696f6e20666f7220736369656e7469666963207265736561726368','2a',4320321800),
 ('6d6f7374207c206e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e206f66206368696e6120286e73666329','2a',4320321001),
 ('766976656e736120666f756e646174696f6e','2a',4320320080),
 ('6175737472616c69616e20676f7665726e6d656e7420726573656172636820747261696e696e672070726f6772616d207363686f6c617273686970','2a',4320321981),
 ('63686f6e6771696e67206d756e69636970616c20736369656e636520616e6420746563686e6f6c6f677920627572656175','2a',4320321550),
 ('6d616e6970616c2061636164656d79206f662068696768657220656475636174696f6e2c206d616e6970616c','2a',4320318872),
 ('6e6174696f6e616c206b657920746563686e6f6c6f6779207226642070726f6772616d','2a',4320321540),
 ('796f756e6720656c69746520736369656e74697374732073706f6e736f72736869702070726f6772616d2062792063617374','2a',4320311778),
 ('696e7374697475742070617374657572','2a',4320322141),
 ('736369656e636520616e6420746563686e6f6c6f677920696e6e6f766174696f6e2070726f6772616d206f662068756e616e2070726f76696e6365','2a',4320330206),
 ('7473696e6768756120756e697665727369747920696e697469617469766520736369656e74696669632072657365617263682070726f6772616d','2a',4320330357),
 ('626870206872736120686873','2a',4320332175),
 ('6a7374206372657374','2a',4320338075),
 ('6b6f726561206d696e6973747279206f6620656e7669726f6e6d656e74','2a',4320322007),
 ('6d696e6973747279206f66206865616c746820262077656c666172652c2072657075626c6963206f66206b6f726561','2a',4320322034),
 ('63616e616469616e20666f756e646174696f6e20666f7220696e6e6f766174696f6e','2a',4320319952),
 ('636f6e6168637974','2a',4320321739),
 ('6465706172746d656e74206f662062696f746563686e6f6c6f67792c20676f7665726e6d656e74206f6620696e646961','2a',4320320717),
 ('696e6469616e6120756e6976657273697479','2a',4320309291),
 ('6b657920726573656172636820616e6420646576656c6f706d656e742070726f6772616d206f66206a69616e6773752070726f76696e6365','2a',4320327777),
 ('6d696e6973747279206f6620656475636174696f6e2c20796f75746820616e642073706f727473206f662074686520637a6563682072657075626c6963','2a',4320321005),
 ('6e6174696f6e616c206b6579207226642070726f6772616d','2a',4320335777),
 ('6e6174696f6e616c206b657920746563686e6f6c6f6779207226642070726f6772616d206f66206368696e61','2a',4320335774),
 ('6e6174696f6e616c20726573656172636820636f756e63696c','4152',4320321594),
 ('6e6174696f6e616c20726573656172636820636f756e63696c','4341',4320334601),
 ('6e6174696f6e616c20726573656172636820636f756e63696c','4954',4320322651),
 ('6e6174696f6e616c20726573656172636820636f756e63696c','5553',4320314062),
 ('6e61747572616c20736369656e63657320616e6420656e67696e656572696e6720726573656172636820636f756e63696c20286e7365726329206f662063616e616461','2a',4320334593),
 ('7365637265746172c3ad61206465206369656e6369612c2068756d616e6964616465732c207465636e6f6c6f67c3ad61206520696e6e6f76616369c3b36e','2a',4320321739),
 ('756362','4245',4320337846),
 ('756362','4553',4320337846),
 ('756362','4445',4320337846),
 ('756362','4742',4320337846),
 ('756362','444b',4320337846),
 ('756362','4652',4320337846),
 ('756362','4341',4320337846),
 ('6e636264642063646320686873','2a',4320337467),
 ('62617366','2a',4320307790),
 ('66756e64616d656e74616c207265736561726368206772616e7420736368656d65','2a',4320321709),
 ('67656e6572616c2072657365617263682066756e64','484b',4320321592),
 ('68656265692070726f76696e6369616c206465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320324965),
 ('6a69616e6773752068696768657220656475636174696f6e20696e737469747574696f6e73','2a',4320324207),
 ('7573646f65206f6666696365206f6620656e657267792072657365617263682c2077617368696e67746f6e2c2064632028756e697465642073746174657329','2a',4320306084),
 ('752e732e206465706172746d656e74206f66206865616c746820262068756d616e207365727669636573207c206e6968207c206e6174696f6e616c2063616e63657220696e7374697475746520286e636929','2a',4320337351),
 ('6361732070726f6a65637420666f7220796f756e6720736369656e746973747320696e206261736963207265736561726368','2a',4320321133),
 ('696e73746974757465206f6620696e666f726d6174696f6e20616e6420636f6d6d756e69636174696f6e7320746563686e6f6c6f677920706c616e6e696e6720616e64206576616c756174696f6e','2a',4320335489),
 ('6d6963726f736f6674','2a',4320307764),
 ('6e6174696f6e616c206e61747572616c20736369656e63652066756e6473206f66206368696e61','2a',4320321001),
 ('6e6f7274686561737465726e20756e6976657273697479','434e',4320322429),
 ('6e6f7274686561737465726e20756e6976657273697479','5553',4320315682),
 ('737573616e20672e206b6f6d656e','2a',4320311413),
 ('626173696320736369656e63652072657365617263682070726f6772616d','2a',4320322120),
 ('6d65646963616c20726573656172636820666f756e646174696f6e','2a',4320338126),
 ('706f737467726164756174652072657365617263682026616d703b20707261637469636520696e6e6f766174696f6e2070726f6772616d206f66206a69616e6773752070726f76696e6365','2a',4320335769),
 ('7374726f6b65206173736f63696174696f6e','2a',4320320068),
 ('63616e616469616e2063616e63657220736f6369657479','2a',4320319928),
 ('6663742f6d63746573','2a',4320334779),
 ('6765726d616e206d696e6973747279206f6620656475636174696f6e20616e64207265736561726368','2a',4320321114),
 ('6765726d616e20726573656172636820636f756e63696c','2a',4320320879),
 ('6775616e677a686f7520736369656e636520616e6420746563686e6f6c6f67792070726f6a656374','2a',4320335480),
 ('6d616e6970616c2061636164656d79206f662068696768657220656475636174696f6e','2a',4320318872),
 ('6d696e6973747279206f6620736369656e63652c20746563686e6f6c6f676963616c20646576656c6f706d656e7420616e6420696e6e6f766174696f6e206f66207468652072657075626c6963206f6620736572626961','2a',4320322729),
 ('756e6976657273697479206f66206e6f727468206361726f6c696e61','2a',4320332600),
 ('636173','434e',4320321133),
 ('6473742d73657262','2a',4320334771),
 ('686f6e67206b6f6e67207265736561726368206772616e7420636f756e63696c','2a',4320321592),
 ('696e6e6f766174696f6e2070726f6a656374206f66206775616e67786920677261647561746520656475636174696f6e','2a',4320327297),
 ('696e7465726e6174696f6e616c20736369656e6365202620746563686e6f6c6f677920636f6f7065726174696f6e2070726f6772616d206f66206368696e61','2a',4320335830),
 ('6d63696e2f6165692f31302e31333033392f353031313030303131303333','2a',4320322930),
 ('6e6174696f6e616c206e61747572616c20736369656e63652066756e64','2a',4320321001),
 ('6e61747572616c20736369656e636520666f756e646174696f6e206f66206775616e677869','2a',4320322768),
 ('6e65772063656e7475727920657863656c6c656e742074616c656e747320696e20756e6976657273697479','2a',4320334924),
 ('6e69682f6e6369','2a',4320337351),
 ('6f6e746172696f206772616475617465207363686f6c617273686970','2a',4320331473),
 ('7265736561726368206772616e747320636f756e63696c206f662074686520686f6e67206b6f6e67207370656369616c2061646d696e69737472617469766520726567696f6e','2a',4320321592),
 ('756e6976657273697479206f6620636f6c6f7261646f','2a',4320311855),
 ('756e69766572736974792073796e6572677920696e6e6f766174696f6e2070726f6772616d206f6620616e6875692070726f76696e6365','2a',4320326664),
 ('756e69766572736974c3a0206465676c6920737475646920646920726f6d61206c612073617069656e7a61','2a',4320322510),
 ('63656e7472616c207075626c69632d696e74657265737420736369656e746966696320696e737469747574696f6e20626173616c2072657365617263682066756e64','2a',4320329833),
 ('657061','2a',4320306107),
 ('6d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','4a50',4320320912),
 ('6d696e6973747279206f662068696768657220656475636174696f6e','4d41',4320323966),
 ('3131312070726f6a656374206f66206368696e61','2a',4320327912),
 ('6368696e6120756e6976657273697479206f662067656f736369656e6365732c20777568616e','2a',4320328899),
 ('63736963','4553',4320334857),
 ('6465706172746d656e74206f6620736369656e636520616e6420746563686e6f6c6f67792c20696e646961','2a',4320320719),
 ('646f63746f72616c2070726f6772616d206f662068696768657220656475636174696f6e206f66206368696e61','2a',4320336024),
 ('647574636820686561727420666f756e646174696f6e','2a',4320321642),
 ('6765726d616e20736369656e636520666f756e646174696f6e','2a',4320320879),
 ('677261647561746520736369656e746966696320726573656172636820616e6420696e6e6f766174696f6e20666f756e646174696f6e206f662063686f6e6771696e67','2a',4320335872),
 ('696e7465726e6174696f6e616c20736369656e636520616e6420746563686e6f6c6f677920636f6f7065726174696f6e2070726f6772616d206f66206368696e61','2a',4320321540),
 ('6a69616e6773752066756e64696e672070726f6772616d20666f7220657863656c6c656e7420706f7374646f63746f72616c2074616c656e74','2a',4320326694),
 ('6a737420737072696e67','2a',259686030),
 ('6d657874206b616b656e6869','2a',4320320912),
 ('6d696e6973747279206f6620736369656e6365','4b52',4320328359),
 ('71696e6764616f206e6174696f6e616c206c61626f7261746f727920666f72206d6172696e6520736369656e636520616e6420746563686e6f6c6f6779','2a',4320326721),
 ('7368616e6768616920636f6d6d6974746565206f6620736369656e636520616e6420746563686e6f6c6f6779','2a',4320321885),
 ('7370616e697368206d696e65636f','2a',4320321837),
 ('7469616e6a696e2072657365617263682070726f6772616d206f66206170706c69636174696f6e20666f756e646174696f6e20616e6420616476616e63656420746563686e6f6c6f6779','2a',4320338149),
 ('7573646f6520617373697374616e742073656372657461727920666f7220666f7373696c20656e657267792c2077617368696e67746f6e2c2064632028756e697465642073746174657329','2a',4320332353),
 ('6d696e6973747279206f66206865616c74682026616d703b2077656c666172652c2072657075626c6963206f66206b6f726561','2a',4320322034),
 ('7469616e6a696e206b6579206d65646963616c206469736369706c696e6520287370656369616c74792920636f6e737472756374696f6e2070726f6a656374','2a',4320317804),
 ('646566656e736520696e647573747269616c20746563686e6f6c6f677920646576656c6f706d656e742070726f6772616d','2a',4320335563),
 ('66656465722066756e6473','2a',4320335322),
 ('666f6f6420616e6420647275672061646d696e697374726174696f6e','5553',4320332163),
 ('67736b','2a',4320307773),
 ('6861696e616e2070726f76696e636520736369656e636520616e6420746563686e6f6c6f6779207370656369616c2066756e64','2a',4320324882),
 ('6865616c746820636f6d6d697373696f6e206f66207a68656a69616e672070726f76696e6365','2a',4320335338),
 ('6865616c746820666f756e646174696f6e','444b',4320323462),
 ('6865616c746820666f756e646174696f6e','4742',4320320265),
 ('6963656c616e6469632063656e74726520666f72207265736561726368','2a',4320321020),
 ('696e7465726e6174696f6e616c2073267420636f6f7065726174696f6e2070726f6772616d206f66206368696e61','2a',4320321540),
 ('6d6564696d6d756e65','2a',4320322783),
 ('6d696e6973747279206f662065636f6e6f6d69632061666661697273','4e4c',4320321780),
 ('6d696e6973747279206f662065636f6e6f6d69632061666661697273','5457',4320322835),
 ('6d696e6973747279206f66206e61747572616c207265736f7572636573','4341',4320310282),
 ('6d696e6973747279206f66206e61747572616c207265736f7572636573','434e',4320316090),
 ('6e6174696f6e616c20736369656e6365202620746563686e6f6c6f67792070696c6c61722070726f6772616d','2a',4320321540),
 ('706f6c697368206d696e6973747279206f6620656475636174696f6e20616e6420736369656e6365','2a',4320322733),
 ('706f7374677261647561746520736369656e746966696320726573656172636820696e6e6f766174696f6e2070726f6a656374206f662068756e616e2070726f76696e6365','2a',4320311213),
 ('736369656e636520616e6420746563686e6f6c6f67792070726f6a6563747320696e206775616e677a686f75','2a',4320335480),
 ('7368656e7a68656e2062617369632072657365617263682070726f6772616d','2a',4320326705),
 ('736f757468206166726963616e206e6174696f6e616c20726573656172636820666f756e646174696f6e','2a',4320320671),
 ('7370616e697368206d696e6973747279206f6620736369656e6365','2a',4320322930),
 ('746563686e6f6c6f677920696e6e6f766174696f6e2070726f6772616d','4b52',4320321681),
 ('74686520776f726c642061636164656d79206f6620736369656e636573','2a',4320324112),
 ('756e6976657273697479206f662074656e6e6573736565','2a',4320309541),
 ('6563207c20686f72697a6f6e2032303230206672616d65776f726b2070726f6772616d6d6520286575206672616d65776f726b2070726f6772616d6d6520666f7220726573656172636820616e6420696e6e6f766174696f6e20683230323029','2a',4320332999),
 ('6d72665f','2a',4320338126),
 ('6173736f63696174696f6e206672616ec3a76169736520636f6e747265206c6573206d796f70617468696573','2a',4320309751),
 ('62617369632072657365617263682070726f6772616d206f66206a69616e677375','2a',4320334982),
 ('6265696a696e67206d756e69636970616c20736369656e636520616e6420746563686e6f6c6f67792070726f6a656374','2a',4320325902),
 ('6368696e61206e6174696f6e616c206e61747572616c20736369656e636520666f756e646174696f6e','2a',4320321001),
 ('636c696e6963616c20726573656172636820706c616e206f662073686463','2a',4320325338),
 ('636f6e73656a6f206e6163696f6e616c206465206369656e6369612079207465636e6f6c6f673f61','4d58',4320321739),
 ('6575726f7065616e20636f6d6d756e697479','2a',4320320300),
 ('6c69616f6e696e672070726f76696e6365','2a',4320317386),
 ('6d696e6973747279206f6620656475636174696f6e206d616c6179736961','2a',4320329006),
 ('6d697461637320696e63','2a',4320322675),
 ('6e6174696f6e616c20736369656e636520616e6420746563686e6f6c6f677920737570706f72742070726f6772616d','2a',4320335774),
 ('6e6174696f6e616c20736369656e636520666f756e646174696f6e2067726164756174652072657365617263682066656c6c6f7773686970','2a',4562087700),
 ('6e6174696f6e616c20747261696e696e672070726f6772616d206f6620696e6e6f766174696f6e20616e6420656e7472657072656e6575727368697020666f7220756e646572677261647561746573','2a',4320336008),
 ('6e617475726520736369656e636520666f756e646174696f6e206f66206368696e61','2a',4320321001),
 ('6e7365726320646973636f76657279','2a',4320334593),
 ('6e736620636172656572','2a',4320306076),
 ('7275737369616e20736369656e746966696320666f756e646174696f6e','2a',4320324099),
 ('7326742070726f6772616d206f66206865626569','2a',4320324965),
 ('736369656e636520616e6420746563686e6f6c6f677920706c616e6e696e672070726f6a656374206f66206775616e677a686f75','2a',4320335480),
 ('736369656e636520616e6420746563686e6f6c6f67792070726f6772616d206f66206775616e677a686f752c206368696e61','2a',4320335480),
 ('73656369687469','2a',4320321739),
 ('7368656c6c','2a',4320307816),
 ('7369656d656e73','2a',4320322923),
 ('756e6974656420737461746573206e6174696f6e616c20736369656e636520666f756e646174696f6e','2a',4320306076),
 ('7573206465706172746d656e74206f6620656e657267792028757329','2a',4320306084),
 ('6575726f7065616e20756e696f6e277320686f72697a6f6e203230323020726573656172636820616e6420696e6e6f766174696f6e2070726f6772616d6d65','2a',4320332999),
 ('696e7472616d7572616c2066646120686873','2a',4320332163),
 ('6d696e6973747279206f662068696768657220656475636174696f6e20616e6420736369656e7469666963207265736561726368','4547',4320321147),
 ('726e6964','2a',4320330762),
 ('706f6c697368206e6174696f6e616c20736369656e63652063656e746572','2a',4320322511)
AS t(raw_key, country, funder_id)

-- COMMAND ----------

-- funder_programme_parents: exact SQL mirror of notebooks/funders/resolver/funder_programme_parents.csv (v0.5)
CREATE OR REPLACE TABLE openalex.funders.funder_programme_parents AS
SELECT funder_id, decode(unhex(parent_ror),'UTF-8') parent_ror FROM VALUES
 (13639301,'30306b346e36633332'),
 (17521132,'3031626a3361773237'),
 (33954902,'3035326b777a733330'),
 (210858579,'303270326267703237'),
 (259686030,'30303039376d623139'),
 (290809990,'303271736b76683738'),
 (328363578,'3032736d6668773836'),
 (439001488,'303034353361323038'),
 (1022615913,'303577637374673830'),
 (1061916764,'303134676562303934'),
 (1447731213,'303561726a61653432'),
 (1831464670,'30357465776a343537'),
 (2279571099,'30307a613533683935'),
 (2299661159,'303532676730313130'),
 (2535517162,'30343079656a763930'),
 (2608186204,'303463743464373732'),
 (2666706692,'303567786a79623339'),
 (2726011503,'303438726a327a3133'),
 (2790896598,'30326d333838733034'),
 (2800296827,'3032323071766b3034'),
 (2966678676,'303066353470303534'),
 (3230804744,'303363766534353439'),
 (3361004668,'3032323071766b3034'),
 (3516509085,'303064663579633532'),
 (3762797730,'303238777033793538'),
 (4027316045,'303338663779393339'),
 (4115737846,'303063767862313435'),
 (4149206886,'3033347433306a3335'),
 (4152001309,'30316377717a653838'),
 (4169737581,'30346a737a36653637'),
 (4303882338,'30327a7762366e3938'),
 (4320308812,'3033776a6637703335'),
 (4320308937,'303571783366763439'),
 (4320309254,'303376656b36733532'),
 (4320309623,'303376656b36733532'),
 (4320309634,'3031616e3771323338'),
 (4320309654,'303376656b36733532'),
 (4320309673,'303376656b36733532'),
 (4320309674,'303376656b36733532'),
 (4320310178,'303179326a74643431'),
 (4320310703,'303262356438353039'),
 (4320311978,'303532676730313130'),
 (4320311980,'303532676730313130'),
 (4320311981,'303532676730313130'),
 (4320311983,'303532676730313130'),
 (4320311999,'303532676730313130'),
 (4320312000,'303532676730313130'),
 (4320312002,'303532676730313130'),
 (4320312063,'3031336d6568373232'),
 (4320312908,'30306a6d6672323931'),
 (4320313151,'3030686a3873313732'),
 (4320313319,'3034677a7661743733'),
 (4320313320,'303033366a62383538'),
 (4320313332,'3033726d7263713230'),
 (4320313397,'303279727130393233'),
 (4320313474,'30317a637463733930'),
 (4320313612,'303577396572633631'),
 (4320313616,'303439783338323732'),
 (4320313623,'303034737678383134'),
 (4320313691,'30346866356b713537'),
 (4320313859,'303230326376323431'),
 (4320313880,'303278766335723035'),
 (4320314110,'303038676a67623139'),
 (4320314200,'303072627a707a3137'),
 (4320314262,'303470343931323331'),
 (4320314327,'303374617a376d3630'),
 (4320314483,'303261346632733638'),
 (4320314499,'303376656b36733532'),
 (4320314581,'303376656b36733532'),
 (4320314745,'30306b346e36633332'),
 (4320314783,'303336397076703932'),
 (4320314849,'303570743164313134'),
 (4320315126,'303068783537333631'),
 (4320315215,'303476727861793334'),
 (4320315254,'303168307a70643934'),
 (4320315317,'3030706a647a613234'),
 (4320315321,'3030706a647a613234'),
 (4320315750,'303367647336633339'),
 (4320315764,'3032316e7868723632'),
 (4320315781,'303135743535623935'),
 (4320315789,'3031616a3834663434'),
 (4320315804,'303371727978383233'),
 (4320315820,'3033797474376b3136'),
 (4320315853,'303376373678313332'),
 (4320316071,'3034763778676d3235'),
 (4320316102,'30327a6e66666d3534'),
 (4320316176,'30343874626d333936'),
 (4320316234,'3031636d7374373237'),
 (4320316314,'303165373067793539'),
 (4320316325,'303276706b34373435'),
 (4320316335,'30336b7436366a3631'),
 (4320316343,'3035396d6439343034'),
 (4320316344,'303471677237783936'),
 (4320316442,'303374617a376d3630'),
 (4320316481,'30303161716e663731'),
 (4320316509,'30306b346e36633332'),
 (4320316523,'3032316e7868723632'),
 (4320316527,'3033796a3839683833'),
 (4320316538,'3032677a3667673037'),
 (4320316556,'30346d76346e303131'),
 (4320316639,'303376656b36733532'),
 (4320316673,'303330736133383139'),
 (4320316707,'303470343931323331'),
 (4320316710,'303264716568623935'),
 (4320316712,'30306a6d6672323931'),
 (4320316755,'30316377717a653838'),
 (4320316787,'303270747462773334'),
 (4320316820,'303062773478343035'),
 (4320316862,'303072627a707a3137'),
 (4320316863,'30316e3665366a3632'),
 (4320316895,'3032376b6131783830'),
 (4320316902,'303467796631373731'),
 (4320316958,'30306e716231763730'),
 (4320317082,'303279727130393233'),
 (4320317083,'30346a376232763631'),
 (4320317138,'303072627a707a3137'),
 (4320317142,'3032377336386a3235'),
 (4320317154,'30306b346e36633332'),
 (4320317182,'303339646a64683330'),
 (4320317236,'30307a613533683935'),
 (4320317283,'3032316e7868723632'),
 (4320317312,'303464387877683631'),
 (4320317314,'303072677a70763038'),
 (4320317315,'303371646362393933'),
 (4320317316,'30336a6a7438343430'),
 (4320317324,'303163327378373238'),
 (4320317325,'30343332336d383734'),
 (4320317327,'303536306474703038'),
 (4320317330,'3035396d6439343034'),
 (4320317336,'30313365307a6d3938'),
 (4320317338,'30336a6a7438343430'),
 (4320317391,'3034373432366d3238'),
 (4320317425,'303264716568623935'),
 (4320317583,'30306b346e36633332'),
 (4320317661,'303536353436623033'),
 (4320317722,'30316377717a653838'),
 (4320317807,'30316377717a653838'),
 (4320317849,'3032316e7868723632'),
 (4320317967,'303168686e38333239'),
 (4320318076,'30316377717a653838'),
 (4320318095,'303138376b777a3038'),
 (4320318202,'303174343636633134'),
 (4320318255,'30316377717a653838'),
 (4320318329,'30303472746b303339'),
 (4320318356,'303531736d62393437'),
 (4320318377,'30306b346e36633332'),
 (4320318400,'303072627a707a3137'),
 (4320318442,'303266397a72723039'),
 (4320318536,'303072627a707a3137'),
 (4320318606,'303168637836393932'),
 (4320318623,'303072627a707a3137'),
 (4320318773,'303373777a36793439'),
 (4320318788,'303234666738743239'),
 (4320318794,'30316e613832733631'),
 (4320318803,'303466773534613433'),
 (4320318898,'30307a646b65773034'),
 (4320318915,'30317a6e6b72393234'),
 (4320319094,'303033346d65393134'),
 (4320319118,'303565713431343731'),
 (4320319124,'303363737271353836'),
 (4320319155,'30346839706e353432'),
 (4320319233,'3032316e7868723632'),
 (4320319285,'30347271356d743634'),
 (4320319314,'303276636b38673634'),
 (4320319601,'3030366d7478613538'),
 (4320319612,'30303472746b303339'),
 (4320319701,'303168307a70643934'),
 (4320319816,'3031717073776b3937'),
 (4320319859,'303072627a707a3137'),
 (4320320272,'303532676730313130'),
 (4320320396,'303077716462633633'),
 (4320321769,'30316d763974393334'),
 (4320321838,'3035723076797a3132'),
 (4320322271,'303168307a70643934'),
 (4320322703,'303168307a70643934'),
 (4320323096,'303034737678383134'),
 (4320323159,'303168307a70643934'),
 (4320324613,'30306d763673763731'),
 (4320325568,'303361777a62633837'),
 (4320325697,'3034373237326b3739'),
 (4320325705,'303064687064783534'),
 (4320325706,'30346261616b713535'),
 (4320325724,'303370767232673537'),
 (4320325923,'303231356778663832'),
 (4320325925,'303234376179343735'),
 (4320326154,'303376676b31373135'),
 (4320326161,'303577396572633631'),
 (4320326178,'3035776e39776a3530'),
 (4320326179,'3035767034616e3332'),
 (4320326180,'30326b763077763039'),
 (4320326182,'303034737678383134'),
 (4320326183,'303266303963783533'),
 (4320326185,'30336a6a7438343430'),
 (4320326189,'30336a6a7438343430'),
 (4320326217,'3035636b6733773131'),
 (4320326218,'303032327632343534'),
 (4320326219,'303339767170703637'),
 (4320326291,'303431716634723132'),
 (4320326319,'30346a773231373933'),
 (4320326427,'303476663974723039'),
 (4320326491,'30313831786e773036'),
 (4320326563,'303373777a36793439'),
 (4320326609,'303071703567723036'),
 (4320326657,'3035373579637a3834'),
 (4320326669,'303136386676683131'),
 (4320326737,'303234376179343735'),
 (4320326739,'30346d7a3572613338'),
 (4320326761,'303465727332793335'),
 (4320326784,'30343734316d633334'),
 (4320326836,'30306467336a373435'),
 (4320326876,'3033347433306a3335'),
 (4320326898,'303473767268323636'),
 (4320326934,'303072627a707a3137'),
 (4320326961,'303579377665683137'),
 (4320326989,'303072627a707a3137'),
 (4320327033,'303363766534353439'),
 (4320327039,'3031377a686d6d3232'),
 (4320327052,'303474313468683933'),
 (4320327170,'3033786a7762353033'),
 (4320327181,'303033307a61733938'),
 (4320327186,'30326a343671733435'),
 (4320327189,'30326b733871713637'),
 (4320327208,'30356b37337a6d3337'),
 (4320327218,'303366786633773635'),
 (4320327449,'3032366e7930653137'),
 (4320327514,'3031736b7434773734'),
 (4320327517,'303173356779773931'),
 (4320327518,'303034737678383134'),
 (4320327539,'303363766534353439'),
 (4320327562,'3033316e6d35373133'),
 (4320327563,'3032377336386a3235'),
 (4320327582,'3031736b7434773734'),
 (4320327584,'30316d763974393334'),
 (4320327599,'30316d763974393334'),
 (4320327601,'303577396572633631'),
 (4320327602,'30306b783438733235'),
 (4320327613,'303032327632343534'),
 (4320327616,'303577396572633631'),
 (4320327618,'30326d6b7174613533'),
 (4320327629,'3032326b34776b3335'),
 (4320327638,'30306b346e36633332'),
 (4320327654,'303074626830743131'),
 (4320327660,'30326339716e313637'),
 (4320327679,'30326d6b7174613533'),
 (4320327720,'303168307a70643934'),
 (4320327726,'303577396572633631'),
 (4320327765,'30316e337334363932'),
 (4320327772,'3030746a7a676e3932'),
 (4320327777,'30326d6b7174613533'),
 (4320327780,'3030743330797a3230'),
 (4320327785,'30346d306d73393132'),
 (4320327794,'3035396d6439343034'),
 (4320327796,'303474727865373238'),
 (4320327797,'30347131366b633334'),
 (4320327799,'303032327632343534'),
 (4320327803,'30336b7436366a3631'),
 (4320327808,'303377687164663730'),
 (4320327809,'303076613336663135'),
 (4320327827,'303372627732773235'),
 (4320327829,'3035796a3379393737'),
 (4320327831,'303163327378373238'),
 (4320327834,'30336a6a7438343430'),
 (4320327861,'303033716568393735'),
 (4320327865,'303577396572633631'),
 (4320327891,'3035396d6439343034'),
 (4320327893,'3032377336386a3235'),
 (4320327912,'30316d763974393334'),
 (4320327926,'3032377336386a3235'),
 (4320327927,'3032377336386a3235'),
 (4320327928,'303074626830743131'),
 (4320327933,'3032377336386a3235'),
 (4320327993,'303166766b62723933'),
 (4320328015,'3033347433306a3335'),
 (4320328043,'303138376b777a3038'),
 (4320328083,'303370723038733736'),
 (4320328108,'303164727130383335'),
 (4320328122,'303333766a666b3137'),
 (4320328233,'30346a737a36653637'),
 (4320328327,'30306b346e36633332'),
 (4320328535,'303273633372393133'),
 (4320328601,'3033643167786d3239'),
 (4320328756,'303072357136793036'),
 (4320328776,'303072627a707a3137'),
 (4320328837,'30316b6a347a313137'),
 (4320328843,'3031723471396e3835'),
 (4320328875,'303267347963353235'),
 (4320328876,'303561376737663234'),
 (4320328885,'30306a623778793436'),
 (4320328921,'3034796d6777713636'),
 (4320328925,'303179716732683038'),
 (4320328940,'30336e733661713537'),
 (4320329039,'30316b736b346b3138'),
 (4320329045,'303363363264673539'),
 (4320329052,'30336a6a7438343430'),
 (4320329053,'3030776b326d703536'),
 (4320329080,'30303177376a6e3235'),
 (4320329087,'30316e727877663930'),
 (4320329108,'30306b776e68343035'),
 (4320329120,'3031396d73666a3337'),
 (4320329136,'303333766a666b3137'),
 (4320329138,'3033347433306a3335'),
 (4320329140,'3033347433306a3335'),
 (4320329173,'303073313362723238'),
 (4320329218,'303036746561733331'),
 (4320329228,'303578736a6b623633'),
 (4320329246,'303265676d6b393933'),
 (4320329247,'303335793761373136'),
 (4320329293,'303276353166373137'),
 (4320329352,'3030616b6879793730'),
 (4320329359,'30336a6a7438343430'),
 (4320329374,'30306b346e36633332'),
 (4320329376,'30306b346e36633332'),
 (4320329448,'303136737433703738'),
 (4320329531,'30317a387472313535'),
 (4320329537,'303467746a68773938'),
 (4320329624,'303062793171323137'),
 (4320329646,'303539646b64783338'),
 (4320329656,'30316a6b796a643936'),
 (4320329696,'3032377336386a3235'),
 (4320329747,'30313163316a6a3531'),
 (4320329791,'3031376e3864663735'),
 (4320329792,'3031376e3864663735'),
 (4320329793,'3031376e3864663735'),
 (4320329801,'3031376e3864663735'),
 (4320329838,'30316a6b796a643936'),
 (4320329845,'303131737174663139'),
 (4320329853,'30326d6b7174613533'),
 (4320329857,'303162396676643834'),
 (4320329858,'30306b776e68343035'),
 (4320329860,'3032377336386a3235'),
 (4320329863,'303162396676643834'),
 (4320329870,'3035733163347a3237'),
 (4320329872,'3035373230626e3538'),
 (4320329874,'30316b736b346b3138'),
 (4320329877,'303565357063703230'),
 (4320329878,'30316d763974393334'),
 (4320329889,'3035387032306e3039'),
 (4320329890,'3035767034616e3332'),
 (4320329891,'303034737678383134'),
 (4320329893,'3035396d6439343034'),
 (4320329895,'30317a703678643433'),
 (4320329900,'30326d723361723133'),
 (4320329937,'30306b346e36633332'),
 (4320329951,'30306e7434317a3933'),
 (4320329998,'303179316b6a723735'),
 (4320330042,'30326e343135713133'),
 (4320330080,'303072627a707a3137'),
 (4320330081,'303072627a707a3137'),
 (4320330092,'303535663774353136'),
 (4320330113,'303079376d61673533'),
 (4320330119,'3034796d6777713636'),
 (4320330168,'303265616166633138'),
 (4320330175,'30337a333931333937'),
 (4320330181,'3034327636787a3233'),
 (4320330182,'303468797a71363038'),
 (4320330185,'30316378716d773839'),
 (4320330192,'30306d636a68373835'),
 (4320330195,'303577396572633631'),
 (4320330198,'303276743362333539'),
 (4320330201,'3035796161396a3135'),
 (4320330205,'3035796161396a3135'),
 (4320330206,'303471677237783936'),
 (4320330210,'3033316e6d35373133'),
 (4320330214,'303471677237783936'),
 (4320330215,'303471677237783936'),
 (4320330235,'303262356438353039'),
 (4320330264,'3034326e6232733434'),
 (4320330271,'303230713972303135'),
 (4320330281,'30336a6334316a3330'),
 (4320330282,'303464387877683631'),
 (4320330321,'303437647163673430'),
 (4320330334,'30336d71666e323338'),
 (4320330343,'303562716163683935'),
 (4320330350,'303562643277613135'),
 (4320330356,'303471677237783936'),
 (4320330357,'303363766534353439'),
 (4320330372,'30346d687a67783439'),
 (4320330383,'3035733163347a3237'),
 (4320330390,'303279727864703932'),
 (4320330401,'303577396572633631'),
 (4320330403,'303433666d70643436'),
 (4320330404,'3035767034616e3332'),
 (4320330412,'3031396d73666a3337'),
 (4320330419,'303361363262763630'),
 (4320330448,'303368636d78773733'),
 (4320330470,'30336136306d323830'),
 (4320330471,'30333630646b763731'),
 (4320330501,'3033733767746b3430'),
 (4320330553,'303339767170703637'),
 (4320330601,'303464393936343734'),
 (4320330646,'303138376b777a3038'),
 (4320330725,'30343532337a6a3139'),
 (4320330882,'30306b346e36633332'),
 (4320331034,'303072627a707a3137'),
 (4320331038,'303134357832633332'),
 (4320331070,'303164723262373536'),
 (4320331075,'3035767034616e3332'),
 (4320331080,'3032377336386a3235'),
 (4320331106,'303276346733763830'),
 (4320331107,'303034737678383134'),
 (4320331171,'303072627a707a3137'),
 (4320331249,'3030743330797a3230'),
 (4320331385,'3035316573636a3732'),
 (4320331406,'303278616e6b683839'),
 (4320331505,'30316b3479726d3239'),
 (4320331575,'303267726b797a3134'),
 (4320331603,'3034316b6d77653130'),
 (4320331614,'303072627a707a3137'),
 (4320331639,'30336e74657a653237'),
 (4320331642,'3033346d3262333236'),
 (4320331686,'303072627a707a3137'),
 (4320331736,'30337774617a643637'),
 (4320331737,'30356a336867643032'),
 (4320332064,'303168686e38333239'),
 (4320332086,'303238316470373439'),
 (4320332228,'303376656b36733532'),
 (4320332229,'30306a6d6672323931'),
 (4320332244,'303070793831343135'),
 (4320332257,'303376656b36733532'),
 (4320332293,'303376656b36733532'),
 (4320332312,'303179326a74643431'),
 (4320332321,'303376656b36733532'),
 (4320332339,'303376656b36733532'),
 (4320332349,'303376656b36733532'),
 (4320332388,'303376656b36733532'),
 (4320332425,'303070793831343135'),
 (4320332466,'303070793831343135'),
 (4320332488,'303072733676673233'),
 (4320332566,'303532676730313130'),
 (4320332597,'3032383061336e3332'),
 (4320332598,'303376656b36733532'),
 (4320332630,'3030686a3873313732'),
 (4320332655,'303376656b36733532'),
 (4320332708,'3035626e6836723837'),
 (4320332734,'303072733676673233'),
 (4320332748,'303367727679303738'),
 (4320333016,'303066353470303534'),
 (4320333018,'303066353470303534'),
 (4320333019,'303066353470303534'),
 (4320333021,'303066353470303534'),
 (4320333029,'30336b3167706a3137'),
 (4320333034,'303376656b36733532'),
 (4320333035,'303376656b36733532'),
 (4320333052,'303433326a71383732'),
 (4320333053,'303176336673633535'),
 (4320333058,'303133306672633333'),
 (4320333064,'303066353470303534'),
 (4320333074,'303074653374373032'),
 (4320333076,'30307a613533683935'),
 (4320333078,'3032326b7468773232'),
 (4320333084,'30356673366a703931'),
 (4320333098,'303434773761333431'),
 (4320333101,'303038733833323035'),
 (4320333102,'30306a6d6672323931'),
 (4320333109,'303332646235783832'),
 (4320333117,'30336b3167706a3137'),
 (4320333122,'303037327a7a353231'),
 (4320333126,'303367727679303738'),
 (4320333132,'303262367177393033'),
 (4320333133,'303262367177393033'),
 (4320333137,'30313037306d713435'),
 (4320333158,'3034746a3633643036'),
 (4320333161,'303376373678313332'),
 (4320333166,'3032736d6668773836'),
 (4320333170,'303367727679303738'),
 (4320333174,'303271703374623033'),
 (4320333182,'303470343931323331'),
 (4320333195,'303470343931323331'),
 (4320333198,'303470343931323331'),
 (4320333199,'303470343931323331'),
 (4320333209,'3033796a6232783339'),
 (4320333235,'303030653062653437'),
 (4320333240,'303264787836383234'),
 (4320333246,'303264716568623935'),
 (4320333250,'303179633774323638'),
 (4320333254,'3031616e3771323338'),
 (4320333280,'303567713032393837'),
 (4320333282,'30307a613533683935'),
 (4320333287,'303276383066633335'),
 (4320333292,'3032376d3962733237'),
 (4320333294,'303063767862313435'),
 (4320333302,'303363346d6d763136'),
 (4320333305,'30336b3167706a3137'),
 (4320333308,'303565637434653537'),
 (4320333319,'3035367462376a3830'),
 (4320333323,'303063767862313435'),
 (4320333324,'303068367365743736'),
 (4320333326,'303362656e73733335'),
 (4320333328,'303066353470303534'),
 (4320333331,'3031616a3834663434'),
 (4320333334,'3035306d3062303535'),
 (4320333335,'30343332336d383734'),
 (4320333337,'30343332336d383734'),
 (4320333339,'303433326a71383732'),
 (4320333346,'303279336164363437'),
 (4320333354,'3033366a716d793934'),
 (4320333359,'303271743078733834'),
 (4320333360,'303367647336633339'),
 (4320333367,'303039307a73313737'),
 (4320333377,'303179326a74643431'),
 (4320333379,'303467723474653738'),
 (4320333392,'3033796a6232783339'),
 (4320333405,'303370373467703739'),
 (4320333414,'303338346a38763132'),
 (4320333418,'3032677a3667673037'),
 (4320333424,'3033637a66707a3433'),
 (4320333425,'3030686a3534683034'),
 (4320333430,'303363643032713530'),
 (4320333438,'303376656b36733532'),
 (4320333441,'303061793776613133'),
 (4320333455,'303278667732653930'),
 (4320333456,'303038733833323035'),
 (4320333460,'303063767862313435'),
 (4320333462,'303234773067653639'),
 (4320333474,'303139773466383231'),
 (4320333477,'30306b346e36633332'),
 (4320333478,'30306b346e36633332'),
 (4320333481,'303139773466383231'),
 (4320333495,'303571776767343933'),
 (4320333496,'303232306d7a623333'),
 (4320333498,'303173733130363438'),
 (4320333502,'30326b33736d683230'),
 (4320333505,'3033637a66707a3433'),
 (4320333506,'303279336164363437'),
 (4320333507,'3034326e6232733434'),
 (4320333514,'303277307472783834'),
 (4320333538,'30356a6274396d3135'),
 (4320333541,'303068707a377a3433'),
 (4320333542,'303068367365743736'),
 (4320333545,'303264716568623935'),
 (4320333551,'303166357974713531'),
 (4320333554,'303166357974713531'),
 (4320333555,'303264716568623935'),
 (4320333558,'3030686a3534683034'),
 (4320333565,'3030686a3873313732'),
 (4320333566,'303434376665363331'),
 (4320333568,'303076393761643032'),
 (4320333569,'303030653062653437'),
 (4320333570,'303261717378733833'),
 (4320333573,'303279336164363437'),
 (4320333574,'30326b33736d683230'),
 (4320333578,'303071347378383236'),
 (4320333583,'30306b346e36633332'),
 (4320333587,'303237766a34783932'),
 (4320333588,'303072733676673233'),
 (4320333589,'303434376665363331'),
 (4320333591,'303434376665363331'),
 (4320333594,'30337a366365713137'),
 (4320333596,'303162396676643834'),
 (4320333606,'303063767862313435'),
 (4320333609,'3031616e3771323338'),
 (4320333614,'30316e727877663930'),
 (4320333615,'303066353470303534'),
 (4320333616,'303066353470303534'),
 (4320333618,'3030353273766a3136'),
 (4320333622,'303230377968333938'),
 (4320333630,'3031667a3934713832'),
 (4320333632,'303379377139743339'),
 (4320333633,'303138347677763137'),
 (4320333635,'303179633774323638'),
 (4320333636,'303165336d37303739'),
 (4320333642,'3035636b6733773131'),
 (4320333643,'30336a6a7438343430'),
 (4320333650,'303066353470303534'),
 (4320333652,'303066353470303534'),
 (4320333654,'303261717378733833'),
 (4320333655,'3032736d6668773836'),
 (4320333662,'303166357974713531'),
 (4320333666,'303564787073303535'),
 (4320333678,'3034326e6232733434'),
 (4320333680,'30307a613533683935'),
 (4320333681,'303065706d76313439'),
 (4320333688,'303168307a70643934'),
 (4320333700,'303539647162303537'),
 (4320333724,'303539647162303537'),
 (4320333731,'303430616632733032'),
 (4320333733,'303364627237303837'),
 (4320333734,'3034736a6368723033'),
 (4320333736,'303362716d637a3730'),
 (4320333741,'303166357974713531'),
 (4320333750,'3032637a736e6a3037'),
 (4320333754,'303376373678313332'),
 (4320333798,'303078637279743731'),
 (4320333803,'30306a6d6672323931'),
 (4320333807,'303376656b36733532'),
 (4320333810,'3035626e6836723837'),
 (4320333811,'303564787073303535'),
 (4320333826,'30347433656e343739'),
 (4320333827,'303079347a7a683637'),
 (4320333829,'303570316a38373538'),
 (4320333832,'3033366a716d793934'),
 (4320333834,'303572667176343933'),
 (4320333849,'303071627079703733'),
 (4320333850,'3031326a62616e3738'),
 (4320333851,'303264716568623935'),
 (4320333854,'303270326267703237'),
 (4320333857,'303072733676673233'),
 (4320333858,'30306a6d6672323931'),
 (4320333859,'303372306861363236'),
 (4320333866,'303271703374623033'),
 (4320333879,'3031326d376b303333'),
 (4320333882,'30347433656e343739'),
 (4320333887,'3031616e3372333035'),
 (4320333898,'303568733668393933'),
 (4320333900,'303568733668393933'),
 (4320333901,'30306d6b6878623433'),
 (4320333905,'30307a613533683935'),
 (4320333910,'30313930616b353732'),
 (4320333911,'303562797670363930'),
 (4320333919,'30326b377634643035'),
 (4320333921,'3031626a3361773237'),
 (4320333924,'303030653062653437'),
 (4320333925,'3031326d6566383335'),
 (4320333928,'3030686a3534683034'),
 (4320333929,'30306a6d6672323931'),
 (4320333934,'3031616e3372333035'),
 (4320333939,'3034316b6d77653130'),
 (4320333943,'3032376b6131783830'),
 (4320333947,'303376656b36733532'),
 (4320333951,'303365666d71633430'),
 (4320333962,'3032376b6131783830'),
 (4320333967,'303063767862313435'),
 (4320333970,'303134383574713936'),
 (4320333972,'303264676a79793932'),
 (4320333974,'303264716568623935'),
 (4320333986,'303030653062653437'),
 (4320333987,'303576743971643537'),
 (4320333992,'30347866746b313934'),
 (4320334001,'303130783867633633'),
 (4320334006,'3030793671396e3739'),
 (4320334008,'303472737772643738'),
 (4320334009,'3035306d3062303535'),
 (4320334010,'303430656272703234'),
 (4320334012,'303162396676643834'),
 (4320334013,'303168307a70643934'),
 (4320334014,'30316b736b346b3138'),
 (4320334015,'303168307a70643934'),
 (4320334016,'303168307a70643934'),
 (4320334022,'303376656b36733532'),
 (4320334023,'30356a6274396d3135'),
 (4320334027,'303437733263323538'),
 (4320334040,'3030337134716b3232'),
 (4320334042,'3034336d6572343536'),
 (4320334049,'303363706537633532'),
 (4320334053,'3035656a7071723438'),
 (4320334058,'303072733676673233'),
 (4320334060,'30347271356d743634'),
 (4320334061,'30346839706e353432'),
 (4320334062,'303168307a70643934'),
 (4320334063,'303168307a70643934'),
 (4320334064,'303168307a70643934'),
 (4320334065,'303168307a70643934'),
 (4320334067,'30306a6d6672323931'),
 (4320334070,'30313533746b383333'),
 (4320334071,'303372306861363236'),
 (4320334073,'3031616e3372333035'),
 (4320334074,'303074653374373032'),
 (4320334076,'303367727679303738'),
 (4320334078,'303061347836373737'),
 (4320334088,'303072733676673233'),
 (4320334089,'303365666d71633430'),
 (4320334090,'30306a6d6672323931'),
 (4320334091,'303168307a70643934'),
 (4320334100,'3034307677706d3133'),
 (4320334103,'303166357974713531'),
 (4320334111,'30306b346e36633332'),
 (4320334115,'303371397372383138'),
 (4320334117,'303168307a70643934'),
 (4320334120,'3035373230626e3538'),
 (4320334121,'303162396676643834'),
 (4320334123,'30327a687167713836'),
 (4320334128,'303062333078763130'),
 (4320334134,'3031616e3372333035'),
 (4320334136,'303463653566673133'),
 (4320334138,'303072733676673233'),
 (4320334148,'30326b377634643035'),
 (4320334150,'30306d6b6878623433'),
 (4320334152,'303267667973393338'),
 (4320334153,'303038733833323035'),
 (4320334155,'303279727130393233'),
 (4320334164,'3031616e3771323338'),
 (4320334165,'303367727679303738'),
 (4320334166,'303276657273733331'),
 (4320334168,'3032346d7735683238'),
 (4320334183,'303030653062653437'),
 (4320334189,'303235723571653032'),
 (4320334213,'303576743971643537'),
 (4320334214,'303038733833323035'),
 (4320334218,'303463646774743938'),
 (4320334224,'303564787073303535'),
 (4320334227,'303376656b36733532'),
 (4320334228,'3033786a6163643833'),
 (4320334233,'3030686a3873313732'),
 (4320334234,'303374617a376d3630'),
 (4320334235,'30346d303165323933'),
 (4320334236,'30313533746b383333'),
 (4320334239,'30356673366a703931'),
 (4320334243,'30316e3665366a3632'),
 (4320334246,'303367727679303738'),
 (4320334247,'3030686a3534683034'),
 (4320334251,'3031616e3372333035'),
 (4320334252,'303131767867643234'),
 (4320334254,'303470343931323331'),
 (4320334256,'3031616e3771323338'),
 (4320334260,'303568733668393933'),
 (4320334263,'30317062647a683139'),
 (4320334265,'30326e6b64786b3739'),
 (4320334270,'303439733072683232'),
 (4320334273,'30316b673873623938'),
 (4320334277,'303467337363793339'),
 (4320334278,'303262367177393033'),
 (4320334280,'303167353361743137'),
 (4320334282,'303564713267733734'),
 (4320334283,'303170787765343338'),
 (4320334288,'30336d327831713435'),
 (4320334294,'303133306a6b383339'),
 (4320334296,'303571776767343933'),
 (4320334300,'303135357a74613131'),
 (4320334320,'303571776767343933'),
 (4320334322,'30306b346e36633332'),
 (4320334323,'30306b346e36633332'),
 (4320334327,'3032796d77387a3036'),
 (4320334334,'303074653374373032'),
 (4320334335,'3034326e6232733434'),
 (4320334344,'3031666637346d3336'),
 (4320334345,'30313533746b383333'),
 (4320334348,'30307a613533683935'),
 (4320334349,'30326a716a37313536'),
 (4320334350,'303166357974713531'),
 (4320334355,'303376656b36733532'),
 (4320334359,'30336e663336703032'),
 (4320334368,'303166357974713531'),
 (4320334374,'30323464366a733032'),
 (4320334377,'303373767771363835'),
 (4320334379,'3031616e3372333035'),
 (4320334384,'303031746d6a673537'),
 (4320334390,'3031636b646e343738'),
 (4320334393,'3035626e6836723837'),
 (4320334394,'3032787a7974743336'),
 (4320334397,'303068783537333631'),
 (4320334400,'303230716d31353338'),
 (4320334401,'303264676a79793932'),
 (4320334404,'303179633774323638'),
 (4320334409,'303532347370323537'),
 (4320334411,'3031616e3372333035'),
 (4320334417,'30303961766a353832'),
 (4320334424,'3032766d3572743334'),
 (4320334426,'303376656b36733532'),
 (4320334429,'303379377139743339'),
 (4320334431,'3034707a6e73643231'),
 (4320334432,'303066353470303534'),
 (4320334435,'303038733833323035'),
 (4320334444,'303079347a7a683637'),
 (4320334450,'30307a613533683935'),
 (4320334452,'3035767a6166643630'),
 (4320334453,'303365666d71633430'),
 (4320334454,'303037366b6e6e3836'),
 (4320334456,'303264716568623935'),
 (4320334458,'303365797134793937'),
 (4320334459,'303430396467623337'),
 (4320334464,'30346a743436643336'),
 (4320334470,'303172306331703838'),
 (4320334473,'3034326e6232733434'),
 (4320334476,'30307a613533683935'),
 (4320334478,'303472737772643738'),
 (4320334480,'303166383067313835'),
 (4320334481,'303264716568623935'),
 (4320334488,'303079736671793630'),
 (4320334490,'303167746374783838'),
 (4320334491,'30326b33736d683230'),
 (4320334494,'303578673732783237'),
 (4320334495,'303063767862313435'),
 (4320334499,'30356673366a703931'),
 (4320334507,'3033637a66707a3433'),
 (4320334511,'3032376b6131783830'),
 (4320334514,'3032376b6131783830'),
 (4320334515,'3032376b6131783830'),
 (4320334518,'303063767862313435'),
 (4320334519,'303376373678313332'),
 (4320334528,'303376656b36733532'),
 (4320334532,'303564713267733734'),
 (4320334534,'303170613632763730'),
 (4320334535,'30336d327831713435'),
 (4320334536,'303163357768613731'),
 (4320334539,'30306e6b3770353037'),
 (4320334543,'3032766d3572743334'),
 (4320334555,'303470343931323331'),
 (4320334558,'3035736e7432743136'),
 (4320334570,'303179633774323638'),
 (4320334573,'3030686a3873313732'),
 (4320334581,'30336e663336703032'),
 (4320334587,'3034746a3633643036'),
 (4320334588,'303564713267733734'),
 (4320334589,'303032383668733436'),
 (4320334591,'3032717a3862373634'),
 (4320334635,'3031336d6568373232'),
 (4320334638,'3031336d6568373232'),
 (4320334639,'3031336d6568373232'),
 (4320334654,'303532676730313130'),
 (4320334662,'303532676730313130'),
 (4320334668,'303532676730313130'),
 (4320334669,'303532676730313130'),
 (4320334670,'3031336d6568373232'),
 (4320334676,'303532676730313130'),
 (4320334692,'30306b346e36633332'),
 (4320334697,'30306b346e36633332'),
 (4320334784,'303138376b777a3038'),
 (4320334842,'303364627237303837'),
 (4320334902,'303532676730313130'),
 (4320334903,'3031336d6568373232'),
 (4320334943,'303532676730313130'),
 (4320334958,'303038643178703639'),
 (4320334963,'30306b346e36633332'),
 (4320334982,'30326d6b7174613533'),
 (4320334984,'303377687164663730'),
 (4320334993,'3033787a3268783938'),
 (4320334997,'30316d763974393334'),
 (4320335004,'303237786176323438'),
 (4320335052,'3031336d6568373232'),
 (4320335112,'30333574387a633332'),
 (4320335131,'3031336d6568373232'),
 (4320335160,'3035723076797a3132'),
 (4320335172,'303532676730313130'),
 (4320335173,'303532676730313130'),
 (4320335204,'3035723076797a3132'),
 (4320335283,'303132613737763739'),
 (4320335314,'3031336d6568373232'),
 (4320335335,'303474736b32363434'),
 (4320335355,'303535393174653535'),
 (4320335359,'3034686d6e38673733'),
 (4320335360,'303138376b777a3038'),
 (4320335361,'303138376b777a3038'),
 (4320335362,'303138376b777a3038'),
 (4320335363,'303138376b777a3038'),
 (4320335369,'303474616a62353837'),
 (4320335372,'303364627237303837'),
 (4320335374,'303138376b777a3038'),
 (4320335375,'3033366d7170313937'),
 (4320335377,'303574346e62343632'),
 (4320335379,'30326e397a30763632'),
 (4320335380,'30326b6b7670703632'),
 (4320335384,'30326b6b7670703632'),
 (4320335385,'303361316b777a3438'),
 (4320335386,'303478667130663334'),
 (4320335387,'3032347a3272713832'),
 (4320335388,'303535393174653535'),
 (4320335406,'3031326d376b303333'),
 (4320335409,'303178747468623536'),
 (4320335414,'303337623570763036'),
 (4320335423,'303072637868373734'),
 (4320335428,'3033686b6e79623530'),
 (4320335429,'3035636b7438623936'),
 (4320335433,'303131617368703139'),
 (4320335436,'303573626777743535'),
 (4320335437,'30336d393670313635'),
 (4320335438,'303479707838633231'),
 (4320335439,'303066317a66713434'),
 (4320335440,'3035396d6439343034'),
 (4320335442,'303462706e36733636'),
 (4320335448,'3035636b7438623936'),
 (4320335456,'303230377968333938'),
 (4320335460,'30316b6d3670383632'),
 (4320335463,'30346b727078363435'),
 (4320335465,'303168307a70643934'),
 (4320335466,'303036376877783737'),
 (4320335467,'30306a623778793436'),
 (4320335470,'303372703530783732'),
 (4320335471,'30326b763077763039'),
 (4320335474,'303238683935743332'),
 (4320335475,'303331343470763932'),
 (4320335476,'30343332336d383734'),
 (4320335480,'303574346e62343632'),
 (4320335482,'303337346135733638'),
 (4320335484,'303537656376613732'),
 (4320335493,'303338743336793330'),
 (4320335495,'303338743336793330'),
 (4320335500,'30316a616a386e3635'),
 (4320335509,'30336b6b3774643431'),
 (4320335515,'303170377165373339'),
 (4320335527,'303565657238673032'),
 (4320335528,'30356a3666766e3837'),
 (4320335530,'303434673664373331'),
 (4320335533,'303363377331663634'),
 (4320335535,'30356d3266716e3235'),
 (4320335542,'303563376a37723235'),
 (4320335548,'303132327035663634'),
 (4320335549,'30326a7a34616a3839'),
 (4320335552,'30356b623868343539'),
 (4320335553,'3031647136306b3833'),
 (4320335557,'303574656237623633'),
 (4320335561,'3033347433306a3335'),
 (4320335564,'303461747034703438'),
 (4320335567,'3033347433306a3335'),
 (4320335569,'303168307a70643934'),
 (4320335574,'303168307a70643934'),
 (4320335576,'303168307a70643934'),
 (4320335578,'303168307a70643934'),
 (4320335581,'303168307a70643934'),
 (4320335595,'303168307a70643934'),
 (4320335600,'3031656a39646b3938'),
 (4320335606,'303038393274773538'),
 (4320335607,'303371786666303137'),
 (4320335644,'3033347433306a3335'),
 (4320335647,'3033347433306a3335'),
 (4320335666,'30316d763974393334'),
 (4320335676,'3033347433306a3335'),
 (4320335681,'30316d763974393334'),
 (4320335709,'303533307074733530'),
 (4320335719,'303271796635313532'),
 (4320335722,'303173666d32373138'),
 (4320335726,'303266383167343137'),
 (4320335727,'303262667774323836'),
 (4320335728,'303062773864323236'),
 (4320335736,'303265376235333032'),
 (4320335752,'303338346a38763132'),
 (4320335754,'303268716b72353134'),
 (4320335755,'303062773864323236'),
 (4320335766,'30357465776a343537'),
 (4320335767,'303572636663373339'),
 (4320335768,'303432367a68323535'),
 (4320335769,'3035396d6439343034'),
 (4320335770,'303572636663373339'),
 (4320335771,'30357465776a343537'),
 (4320335773,'3032377336386a3235'),
 (4320335774,'3032377336386a3235'),
 (4320335775,'3033347433306a3335'),
 (4320335776,'303233726862353439'),
 (4320335777,'3032377336386a3235'),
 (4320335778,'3032377336386a3235'),
 (4320335779,'3032377336386a3235'),
 (4320335780,'3032377336386a3235'),
 (4320335782,'30316d763974393334'),
 (4320335785,'30316d763974393334'),
 (4320335787,'30316d763974393334'),
 (4320335789,'30346264656e773431'),
 (4320335790,'303572636663373339'),
 (4320335791,'3031736b7434773734'),
 (4320335792,'303074626830743131'),
 (4320335793,'3030776b326d703536'),
 (4320335795,'3030746a7a676e3932'),
 (4320335796,'30336b7436366a3631'),
 (4320335797,'30336a793332713833'),
 (4320335801,'3035636b6733773131'),
 (4320335803,'3031376e3864663735'),
 (4320335804,'3031376e3864663735'),
 (4320335810,'303576737066373431'),
 (4320335817,'30346d306d73393132'),
 (4320335820,'30326339716e313637'),
 (4320335823,'30357465776a343537'),
 (4320335831,'30316d763974393334'),
 (4320335832,'30346334646b6e3039'),
 (4320335833,'303167376a616a3437'),
 (4320335834,'303139307832613636'),
 (4320335837,'3033706e7634373532'),
 (4320335843,'3033346b3134663931'),
 (4320335848,'303331336a62373530'),
 (4320335853,'3033347433306a3335'),
 (4320335855,'303462706e36733636'),
 (4320335856,'3033347433306a3335'),
 (4320335858,'30337035656b793736'),
 (4320335863,'30336b677376343935'),
 (4320335871,'303577396572633631'),
 (4320335872,'3033316e6d35373133'),
 (4320335876,'303330656263363534'),
 (4320335877,'3031643677726b3837'),
 (4320335879,'30357465776a343537'),
 (4320335880,'303066317a66713434'),
 (4320335881,'303473393979343736'),
 (4320335882,'30316378716d773839'),
 (4320335884,'3035786a6576723131'),
 (4320335885,'30336a6334316a3330'),
 (4320335888,'303066317a66713434'),
 (4320335889,'303276353166373137'),
 (4320335893,'3030667272316e3834'),
 (4320335895,'3032377336386a3235'),
 (4320335896,'303131617368703139'),
 (4320335902,'30307930786e703533'),
 (4320335907,'303364766579723937'),
 (4320335908,'30336732616d323736'),
 (4320335911,'303078766639643239'),
 (4320335912,'3033787a3268783938'),
 (4320335919,'303173356779773931'),
 (4320335920,'303261666376773937'),
 (4320335923,'303361623061743734'),
 (4320335925,'303066317a66713434'),
 (4320335927,'30356a736366353833'),
 (4320335928,'303463743464373732'),
 (4320335930,'30303531726d653332'),
 (4320335931,'303061327876383834'),
 (4320335932,'303479707838633231'),
 (4320335933,'30326339716e313637'),
 (4320335937,'303464383336713632'),
 (4320335938,'303531356e64333836'),
 (4320335942,'3032793072786b3139'),
 (4320335944,'3032766a34726e3036'),
 (4320335946,'303036346b74793731'),
 (4320335949,'303279727864703932'),
 (4320335950,'303377687164663730'),
 (4320335951,'303577396572633631'),
 (4320335952,'303268716b61343033'),
 (4320335953,'303537383265353132'),
 (4320335955,'303078766639643239'),
 (4320335956,'303536306474703038'),
 (4320335957,'303372627732773235'),
 (4320335958,'30316d763974393334'),
 (4320335960,'3032377336386a3235'),
 (4320335961,'3032377336386a3235'),
 (4320335962,'303268716b61343033'),
 (4320335965,'303064687064783534'),
 (4320335966,'3031376e3864663735'),
 (4320335967,'303574777768733730'),
 (4320335968,'30336b7436366a3631'),
 (4320335970,'30306a623778793436'),
 (4320335973,'30326d6b7174613533'),
 (4320335981,'303173356779773931'),
 (4320335982,'30316d763974393334'),
 (4320335983,'303168307a70643934'),
 (4320335984,'303574777768733730'),
 (4320335986,'30326b706571763835'),
 (4320335987,'30316d763974393334'),
 (4320335989,'303136317136643734'),
 (4320335990,'3032793072786b3139'),
 (4320335991,'303578353130723330'),
 (4320335992,'30316b6a7771793131'),
 (4320335993,'303330656263363534'),
 (4320335996,'30306b346e36633332'),
 (4320335997,'30306b346e36633332'),
 (4320336003,'303377357371353131'),
 (4320336007,'3032636a737a663033'),
 (4320336008,'30316d763974393334'),
 (4320336012,'30356e387474733932'),
 (4320336015,'30326a783378383935'),
 (4320336018,'30346264656e773431'),
 (4320336019,'3032377336386a3235'),
 (4320336020,'3032377336386a3235'),
 (4320336022,'30306a733361773739'),
 (4320336023,'30357465776a343537'),
 (4320336024,'30316d763974393334'),
 (4320336026,'3032377336386a3235'),
 (4320336027,'303070393931633533'),
 (4320336033,'30316d763974393334'),
 (4320336038,'303462706e36733636'),
 (4320336043,'303434336377613132'),
 (4320336049,'3032377336386a3235'),
 (4320336051,'303532676730313130'),
 (4320336066,'303363766534353439'),
 (4320336069,'303561726a61653432'),
 (4320336073,'3033733767746b3430'),
 (4320336077,'30337972726a793136'),
 (4320336091,'303331336a62373530'),
 (4320336102,'3032687061646e3938'),
 (4320336120,'3031656a39646b3938'),
 (4320336125,'303168307a70643934'),
 (4320336126,'303168307a70643934'),
 (4320336140,'30356a3666766e3837'),
 (4320336141,'303263726666383132'),
 (4320336144,'3035746b7966393832'),
 (4320336158,'30346d78786b623131'),
 (4320336159,'3034316b6d77653130'),
 (4320336180,'30327a687167713836'),
 (4320336183,'303532676730313130'),
 (4320336213,'303168307a70643934'),
 (4320336225,'303330626868373836'),
 (4320336244,'303574387932723132'),
 (4320336270,'303463743464373732'),
 (4320336275,'3032656b6662703438'),
 (4320336277,'303370327a37383237'),
 (4320336281,'303233726862353439'),
 (4320336285,'303278616e6b683839'),
 (4320336291,'3033386379386a3739'),
 (4320336309,'303076613336663135'),
 (4320336321,'303238777033793538'),
 (4320336332,'303435656a70323232'),
 (4320336333,'30337035656b793736'),
 (4320336335,'303465367931323832'),
 (4320336350,'303163327378373238'),
 (4320336354,'303032343071393830'),
 (4320336360,'303379336533733137'),
 (4320336365,'303132746232673332'),
 (4320336375,'3031647136306b3833'),
 (4320336381,'30326e343135713133'),
 (4320336385,'3035377a6833793936'),
 (4320336388,'303266726b71303231'),
 (4320336389,'3035713630767a3639'),
 (4320336391,'30303968356b733835'),
 (4320336394,'303574677878373035'),
 (4320336405,'3030746a7a676e3932'),
 (4320336410,'303534707636363539'),
 (4320336420,'30316e6a6472313638'),
 (4320336424,'3035326b777a733330'),
 (4320336428,'303168307a70643934'),
 (4320336437,'3032387174626b3534'),
 (4320336440,'303238777033793538'),
 (4320336447,'303364627237303837'),
 (4320336449,'30347a3663326e3137'),
 (4320336451,'3034376738766b3139'),
 (4320336459,'3031723471396e3835'),
 (4320336463,'3034707a6e73643231'),
 (4320336465,'3031686a7a65713538'),
 (4320336476,'303133713165713038'),
 (4320336480,'303435737a61393239'),
 (4320336488,'3034316e6173333232'),
 (4320336496,'303563726263723435'),
 (4320336497,'303168686e38333239'),
 (4320336500,'303276353166373137'),
 (4320336503,'3032637a736e6a3037'),
 (4320336520,'3030727a73706e3632'),
 (4320336523,'30347761717a7a3536'),
 (4320336530,'3033347433306a3335'),
 (4320336534,'30356a303073723438'),
 (4320336537,'303367617435743630'),
 (4320336540,'3033346d3262333236'),
 (4320336544,'303235726173323036'),
 (4320336547,'303067736b796a3935'),
 (4320336548,'303034737678383134'),
 (4320336551,'3033347433306a3335'),
 (4320336552,'303067736b796a3935'),
 (4320336553,'30347131366b633334'),
 (4320336554,'3030796a64336e3133'),
 (4320336556,'303264646b706e3738'),
 (4320336561,'3032796a3070383535'),
 (4320336565,'303163327378373238'),
 (4320336566,'30316d763974393334'),
 (4320336567,'303163327378373238'),
 (4320336568,'30346b783273793834'),
 (4320336569,'3031376e3864663735'),
 (4320336571,'303163327378373238'),
 (4320336572,'3031376e3864663735'),
 (4320336573,'30316d763974393334'),
 (4320336576,'3035723076797a3132'),
 (4320336578,'303165373067793539'),
 (4320336579,'3033347433306a3335'),
 (4320336581,'30316d763974393334'),
 (4320336582,'3031326d376b303333'),
 (4320336584,'3034763778676d3235'),
 (4320336586,'3033347433306a3335'),
 (4320336589,'303064687064783534'),
 (4320336591,'30316a6b796a643936'),
 (4320336592,'303561376737663234'),
 (4320336593,'3035387032306e3039'),
 (4320336594,'30326d6b7174613533'),
 (4320336596,'30343332336d383734'),
 (4320336599,'30316b736b346b3138'),
 (4320336600,'3035396d6439343034'),
 (4320336601,'303165373067793539'),
 (4320336602,'303377687164663730'),
 (4320336603,'303133366d63393239'),
 (4320336604,'3032377336386a3235'),
 (4320336606,'3032377336386a3235'),
 (4320336607,'3030746a7a676e3932'),
 (4320336608,'30326d6b7174613533'),
 (4320336609,'303067736b796a3935'),
 (4320336610,'30343332336d383734'),
 (4320336612,'303371646362393933'),
 (4320336613,'303078766639643239'),
 (4320336614,'303431667a65713038'),
 (4320336615,'303266723073343832'),
 (4320336616,'3033787a3268783938'),
 (4320336617,'30306b776e68343035'),
 (4320336618,'303276706b34373435'),
 (4320336619,'3032747833346d3834'),
 (4320336620,'30357465776a343537'),
 (4320336621,'3030376d65647a3632'),
 (4320336625,'3030746a7a676e3932'),
 (4320336628,'3033787a3268783938'),
 (4320336629,'303074626830743131'),
 (4320336630,'303064687064783534'),
 (4320336633,'303276706b34373435'),
 (4320336634,'303532776a6b643236'),
 (4320336636,'303136733734353037'),
 (4320336639,'303561656436323533'),
 (4320336641,'30316d763974393334'),
 (4320336642,'3035306d3062303535'),
 (4320336643,'303064687064783534'),
 (4320336644,'303535676b61343533'),
 (4320336645,'3034356b7067773435'),
 (4320336646,'303574663972393736'),
 (4320336650,'30316a6b796a643936'),
 (4320336651,'30346633306b323237'),
 (4320336652,'30336b7436366a3631'),
 (4320336653,'30316b736b346b3138'),
 (4320336657,'303235666665613333'),
 (4320336664,'30356d3266716e3235'),
 (4320336665,'303238777033793538'),
 (4320336666,'303574683679783334'),
 (4320336668,'303572346e6d343130'),
 (4320336674,'30356e716b61793635'),
 (4320336676,'3033743532646b3335'),
 (4320336677,'303234356367323233'),
 (4320336680,'30316b6a32626d3730'),
 (4320336683,'30343568677a6d3735'),
 (4320336686,'3033706e7634373532'),
 (4320336688,'3033796a3839683833'),
 (4320336689,'303072627a707a3137'),
 (4320336690,'303130317872713731'),
 (4320336693,'3033706e7634373532'),
 (4320336696,'303236737637743131'),
 (4320336698,'303533307074733530'),
 (4320336699,'30307a6e7976363931'),
 (4320336703,'30346e6a6a79343439'),
 (4320336711,'303371683332393132'),
 (4320336716,'3035377a6833793936'),
 (4320336723,'303264307479743738'),
 (4320336724,'303361793536313730'),
 (4320336727,'303379386d74623539'),
 (4320336730,'30347a796871393735'),
 (4320336733,'30316d763974393334'),
 (4320336735,'30356b7a676e703834'),
 (4320336736,'303078666561303638'),
 (4320336737,'30317a387472313535'),
 (4320336738,'303363766534353439'),
 (4320336742,'303266303963783533'),
 (4320336743,'303074626830743131'),
 (4320336744,'303074626830743131'),
 (4320336746,'303464387877683631'),
 (4320336751,'30316d763974393334'),
 (4320336752,'30336b7436366a3631'),
 (4320336753,'303532776a6b643236'),
 (4320336754,'30317a377933723339'),
 (4320336756,'303377623178683232'),
 (4320336757,'303162706138353439'),
 (4320336758,'3033347433306a3335'),
 (4320336771,'303072717939343232'),
 (4320336772,'303332303030743032'),
 (4320336776,'303131326d78393630'),
 (4320336777,'303373643335783931'),
 (4320336781,'30316d763974393334'),
 (4320336784,'30346679366a623937'),
 (4320336785,'303363713467723530'),
 (4320336789,'303576676868723235'),
 (4320336790,'30326a7a34616a3839'),
 (4320336794,'303470383030353436'),
 (4320336797,'3035766e3363613738'),
 (4320336805,'303168307a70643934'),
 (4320336806,'303168307a70643934'),
 (4320336807,'303168307a70643934'),
 (4320336808,'303168307a70643934'),
 (4320336810,'3033787a3268783938'),
 (4320336811,'303577396572633631'),
 (4320336812,'3034763778676d3235'),
 (4320336815,'303072677a70763038'),
 (4320336816,'303064687064783534'),
 (4320336817,'303561376737663234'),
 (4320336818,'3033317461746a3438'),
 (4320336819,'303074626830743131'),
 (4320336820,'30343332336d383734'),
 (4320336823,'303377623178683232'),
 (4320336824,'3034646b7039343633'),
 (4320336829,'303136306370773237'),
 (4320336846,'30326d613477763734'),
 (4320336848,'303539363336353836'),
 (4320336854,'30346839706e353432'),
 (4320336855,'303067366b61373532'),
 (4320336862,'303136306370773237'),
 (4320336866,'3031336d6568373232'),
 (4320336870,'30317467797a773439'),
 (4320336874,'303533307074733530'),
 (4320336880,'3034317a6b676d3134'),
 (4320336885,'303366306636303431'),
 (4320336887,'3031746d7038663235'),
 (4320336889,'30326b746135313339'),
 (4320336896,'3033347433306a3335'),
 (4320336900,'30337a676132623332'),
 (4320336901,'303176323971623034'),
 (4320336904,'3033796a3839683833'),
 (4320336907,'3030626e6b32653530'),
 (4320336912,'303062633662773835'),
 (4320336913,'303078633164393438'),
 (4320336930,'3031336d6568373232'),
 (4320336932,'303178747468623536'),
 (4320336936,'30333136656a333036'),
 (4320336937,'30316a6b327a633839'),
 (4320336938,'3033347433306a3335'),
 (4320336939,'3030663274787a3235'),
 (4320336942,'303171337462733338'),
 (4320336944,'3035736e3877663831'),
 (4320336946,'3034316e6173333232'),
 (4320336948,'3035377a6833793936'),
 (4320336949,'30346d7a3572613338'),
 (4320336952,'3032376d3962733237'),
 (4320336954,'303071347676353937'),
 (4320336955,'303072717939343232'),
 (4320336956,'303379657a33313633'),
 (4320336963,'303336727031373438'),
 (4320336966,'303373396873313339'),
 (4320336972,'30346d687a67783439'),
 (4320336974,'30317467797a773439'),
 (4320336981,'3031776a656a713936'),
 (4320336983,'303238777033793538'),
 (4320336984,'3031336d6568373232'),
 (4320336986,'303378733979673530'),
 (4320336987,'303361363462683537'),
 (4320336988,'303066626e79623234'),
 (4320336991,'303433707763363132'),
 (4320336993,'303236773331763735'),
 (4320336995,'3031776a656a713936'),
 (4320336997,'3034307767376b3539'),
 (4320336998,'30326b786271633234'),
 (4320336999,'303374746831653033'),
 (4320337007,'303262667774323836'),
 (4320337008,'30346839706e353432'),
 (4320337010,'30337a6d6634733737'),
 (4320337013,'303463687270343530'),
 (4320337015,'303365743835643335'),
 (4320337016,'303363766534353439'),
 (4320337017,'30306a733361773739'),
 (4320337018,'303237333835723434'),
 (4320337025,'303171337462733338'),
 (4320337028,'303335623035383139'),
 (4320337029,'303437313868783432'),
 (4320337030,'30317467797a773439'),
 (4320337032,'303262667774323836'),
 (4320337036,'30336276766e743439'),
 (4320337040,'3031796e6634383931'),
 (4320337041,'303437647163673430'),
 (4320337044,'303171337462733338'),
 (4320337049,'303061306e39653732'),
 (4320337050,'303568666672333630'),
 (4320337051,'30317a6e6b72393234'),
 (4320337053,'303566637435683331'),
 (4320337061,'30316334707a343531'),
 (4320337062,'303136306370773237'),
 (4320337067,'303364627237303837'),
 (4320337068,'30316b6d3670383632'),
 (4320337074,'303132747167623537'),
 (4320337075,'303238777033793538'),
 (4320337076,'3031396d73666a3337'),
 (4320337078,'303173777a73663034'),
 (4320337081,'3031746d36636e3831'),
 (4320337083,'303338346a38763132'),
 (4320337087,'303136306370773237'),
 (4320337089,'3031336d6568373232'),
 (4320337090,'30326b786271633234'),
 (4320337101,'303072627a707a3137'),
 (4320337114,'3033347433306a3335'),
 (4320337118,'30316d763974393334'),
 (4320337119,'303368636d78773733'),
 (4320337124,'303533673677653439'),
 (4320337135,'303074333368683438'),
 (4320337138,'30346839706e353432'),
 (4320337148,'303138376b777a3038'),
 (4320337149,'303437647163673430'),
 (4320337156,'303266383167343137'),
 (4320337158,'303061663373613433'),
 (4320337165,'303165377637773437'),
 (4320337167,'303131367a6a343530'),
 (4320337168,'303234356367323233'),
 (4320337172,'3030796a64336e3133'),
 (4320337173,'30346b727078363435'),
 (4320337174,'30356b383965773438'),
 (4320337178,'303363713467723530'),
 (4320337180,'3034316e6173333232'),
 (4320337186,'30356d3266716e3235'),
 (4320337187,'303471746a39683934'),
 (4320337188,'3030796e6372333234'),
 (4320337192,'303265376235333032'),
 (4320337195,'3031336d6568373232'),
 (4320337198,'303131367a6a343530'),
 (4320337201,'303131367a6a343530'),
 (4320337213,'303033307a61733938'),
 (4320337220,'303562306379683032'),
 (4320337222,'30346d356a316b3637'),
 (4320337223,'303366306636303431'),
 (4320337228,'303030743066303632'),
 (4320337230,'303273366b33663635'),
 (4320337234,'303165653961723538'),
 (4320337235,'3035677a6365673231'),
 (4320337240,'3034657a6736643833'),
 (4320337242,'303265313667373032'),
 (4320337243,'3035373579637a3834'),
 (4320337244,'3035303331716b3934'),
 (4320337245,'303361363462683537'),
 (4320337247,'30317a627939673931'),
 (4320337248,'303338346a38763132'),
 (4320337254,'30346a723173373633'),
 (4320337255,'303234373466303734'),
 (4320337260,'303170393368323130'),
 (4320337261,'3035677a6365673231'),
 (4320337263,'3030796e6372333234'),
 (4320337265,'30306832766d353930'),
 (4320337267,'3034646b7039343633'),
 (4320337270,'303032343071393830'),
 (4320337271,'3031336d6568373232'),
 (4320337275,'3030796e6372333234'),
 (4320337278,'3035373579637a3834'),
 (4320337281,'3035716b7137783338'),
 (4320337284,'3034707a3762313830'),
 (4320337289,'30316330306b6a3437'),
 (4320337292,'3031723471396e3835'),
 (4320337294,'303032326e64303739'),
 (4320337296,'303532676730313130'),
 (4320337309,'303138376b777a3038'),
 (4320337319,'303166706e6a303633'),
 (4320337320,'30343261716b793330'),
 (4320337321,'3031706e656a353332'),
 (4320337322,'303234373466303734'),
 (4320337325,'3031746a7336393239'),
 (4320337328,'3032367a7a6e383436'),
 (4320337331,'303032683867313835'),
 (4320337339,'3031776b3364393239'),
 (4320337340,'303438637776663439'),
 (4320337385,'30316377717a653838'),
 (4320337517,'3034373432366d3238'),
 (4320337519,'3034373432366d3238'),
 (4320337526,'303436726d376a3630'),
 (4320337536,'30306738686d733532'),
 (4320337568,'3032376b6131783830'),
 (4320337612,'303376373678313332'),
 (4320337662,'30306b346e36633332'),
 (4320337663,'30306b346e36633332'),
 (4320337664,'30306b346e36633332'),
 (4320337665,'30306b346e36633332'),
 (4320337666,'303436726d376a3630'),
 (4320337668,'30306b346e36633332'),
 (4320337670,'30306b346e36633332'),
 (4320337671,'30306b346e36633332'),
 (4320337672,'3034336d7a356a3534'),
 (4320337676,'3031616e3771323338'),
 (4320337682,'3035727263656d3639'),
 (4320337683,'303133306672633333'),
 (4320337684,'303133306672633333'),
 (4320337688,'303436726d376a3630'),
 (4320337691,'30326d707136783431'),
 (4320337701,'303133306672633333'),
 (4320337723,'303136387233773438'),
 (4320337731,'303436726d376a3630'),
 (4320337732,'30316377717a653838'),
 (4320337736,'30307a613533683935'),
 (4320337738,'303376373678313332'),
 (4320337739,'303133306672633333'),
 (4320337744,'3031626a3361773237'),
 (4320337759,'303133306672633333'),
 (4320337761,'30306b346e36633332'),
 (4320337764,'30306b346e36633332'),
 (4320337765,'30306b346e36633332'),
 (4320337766,'30306b346e36633332'),
 (4320337776,'30317936346d793433'),
 (4320337778,'3034373432366d3238'),
 (4320337781,'3035727263656d3639'),
 (4320337792,'303036676d6d653137'),
 (4320337794,'303061667370343833'),
 (4320337796,'3032316e7868723632'),
 (4320337806,'303066353470303534'),
 (4320337808,'30306b346e36633332'),
 (4320337813,'3035727263656d3639'),
 (4320337833,'303571676878683333'),
 (4320337841,'3030686a3873313732'),
 (4320337854,'30306b346e36633332'),
 (4320337867,'30356d357432623633'),
 (4320337871,'303074727176373139'),
 (4320337873,'3035727263656d3639'),
 (4320337885,'3035727263656d3639'),
 (4320337890,'303467796631373731'),
 (4320337895,'303133306672633333'),
 (4320337896,'3035727263656d3639'),
 (4320337897,'303062333078763130'),
 (4320337899,'303436726d376a3630'),
 (4320337907,'303038726d62743737'),
 (4320337919,'3031626a3361773237'),
 (4320337926,'303433397937383432'),
 (4320337939,'303436726d376a3630'),
 (4320337956,'303436726d376a3630'),
 (4320337958,'303062333078763130'),
 (4320337959,'30306a6d6672323931'),
 (4320337961,'303136387233773438'),
 (4320337963,'303467796631373731'),
 (4320337968,'303578326263663333'),
 (4320337969,'303436726d376a3630'),
 (4320337989,'303467796631373731'),
 (4320337990,'30326d707136783431'),
 (4320337993,'303436726d376a3630'),
 (4320337994,'30306b346e36633332'),
 (4320337995,'30306b346e36633332'),
 (4320337996,'30306b346e36633332'),
 (4320337998,'30306b346e36633332'),
 (4320338000,'303272313039353137'),
 (4320338003,'303436726d376a3630'),
 (4320338005,'303230376164373234'),
 (4320338006,'3031726d68396e3738'),
 (4320338007,'3032316e7868723632'),
 (4320338008,'3032766d3572743334'),
 (4320338015,'30306b346e36633332'),
 (4320338018,'30306b346e36633332'),
 (4320338019,'30306b346e36633332'),
 (4320338021,'303472737772643738'),
 (4320338027,'303376656b36733532'),
 (4320338031,'303337636a78703133'),
 (4320338040,'3032376b6131783830'),
 (4320338044,'303136387233773438'),
 (4320338045,'3031626a3361773237'),
 (4320338047,'3034373432366d3238'),
 (4320338049,'303135357a74613131'),
 (4320338051,'303272313039353137'),
 (4320338053,'303179633774323638'),
 (4320338058,'30303273686e613037'),
 (4320338059,'303062333078763130'),
 (4320338106,'303261703377303738'),
 (4320338108,'303573356161673336'),
 (4320338111,'30303039376d623139'),
 (4320338112,'30303039376d623139'),
 (4320338113,'30303039376d623139'),
 (4320338114,'30303039376d623139'),
 (4320338115,'30303039376d623139'),
 (4320338117,'30303039376d623139'),
 (4320338118,'30303039376d623139'),
 (4320338119,'30303039376d623139'),
 (4320338120,'30303039376d623139'),
 (4320338121,'30303039376d623139'),
 (4320338122,'30303039376d623139'),
 (4320338123,'30303039376d623139'),
 (4320338124,'30303039376d623139'),
 (4320338125,'30303039376d623139'),
 (4320338141,'303262776b396e3338'),
 (4320338142,'30316d763974393334'),
 (4320338150,'3032636a737a663033'),
 (4320338153,'303467683465723436'),
 (4320338154,'3033347433306a3335'),
 (4320338162,'30337374787a623536'),
 (4320338175,'303535393174653535'),
 (4320338182,'303267703465323739'),
 (4320338185,'30356d6d6830663836'),
 (4320338200,'3032377336386a3235'),
 (4320338202,'3033347433306a3335'),
 (4320338203,'303262776b396e3338'),
 (4320338204,'30316d763974393334'),
 (4320338206,'303261703377303738'),
 (4320338208,'30326b6b7670703632'),
 (4320338209,'303433397937383432'),
 (4320338215,'30356d6d6830663836'),
 (4320338239,'30303039376d623139'),
 (4320338243,'30303039376d623139'),
 (4320338244,'303438726a327a3133'),
 (4320338245,'30303039376d623139'),
 (4320338246,'30303039376d623139'),
 (4320338247,'30303039376d623139'),
 (4320338248,'30303039376d623139'),
 (4320338251,'30356d6d6830663836'),
 (4320338255,'30356d6d6830663836'),
 (4320338257,'303471773234713535'),
 (4320338264,'303035746130343731'),
 (4320338268,'30326a783378383935'),
 (4320338269,'303063767862313435'),
 (4320338332,'303061667370343833'),
 (4320338336,'30306b346e36633332'),
 (4320338337,'30306b346e36633332'),
 (4320338338,'30306b346e36633332'),
 (4320338339,'30306b346e36633332'),
 (4320338342,'30306b346e36633332'),
 (4320338343,'30306b346e36633332'),
 (4320338344,'30306b346e36633332'),
 (4320338345,'30306b346e36633332'),
 (4320338348,'30306b346e36633332'),
 (4320338349,'30306b346e36633332'),
 (4320338351,'30306b346e36633332'),
 (4320338357,'30306b346e36633332'),
 (4320338358,'30306b346e36633332'),
 (4320338359,'30306b346e36633332'),
 (4320338360,'30306b346e36633332'),
 (4320338361,'30306b346e36633332'),
 (4320338362,'30306b346e36633332'),
 (4320338364,'30306b346e36633332'),
 (4320338365,'30306b346e36633332'),
 (4320338366,'30306b346e36633332'),
 (4320338367,'30306b346e36633332'),
 (4320338370,'30306b346e36633332'),
 (4320338372,'30306b346e36633332'),
 (4320338373,'30306b346e36633332'),
 (4320338374,'30306b346e36633332'),
 (4320338375,'30306b346e36633332'),
 (4320338376,'30306b346e36633332'),
 (4320338377,'30306b346e36633332'),
 (4320338387,'303336647874733337'),
 (4320338388,'303534383731343232'),
 (4320338389,'303133306672633333'),
 (4320338401,'303436726d376a3630'),
 (4320338404,'30316377717a653838'),
 (4320338408,'303372306861363236'),
 (4320338410,'3030667135636d3138'),
 (4320338411,'30316e303239383636'),
 (4320338412,'3034337a3474763639'),
 (4320338414,'303577346538763231'),
 (4320338420,'3031626a3361773237'),
 (4320338422,'303061646839623733'),
 (4320338438,'30306b346e36633332'),
 (4320338439,'30306b346e36633332'),
 (4320338440,'30306b346e36633332'),
 (4320338441,'30306b346e36633332'),
 (4320338443,'3033776d6631793136'),
 (4320338444,'30306b346e36633332'),
 (4320338445,'30306b346e36633332'),
 (4320338446,'30306b346e36633332'),
 (4320338450,'30306b346e36633332'),
 (4320338451,'30306b346e36633332'),
 (4320338452,'30306b346e36633332'),
 (4320338453,'30306b346e36633332'),
 (4320338458,'30343067636d673831'),
 (4320338465,'3035796a3379393737'),
 (4320338466,'3035796a3379393737'),
 (4320338467,'3035796a3379393737'),
 (4320338468,'3035796a3379393737'),
 (4320338469,'3035796a3379393737'),
 (4320338471,'303461716174343633'),
 (4320338475,'30306b346e36633332'),
 (4320338476,'30306b346e36633332'),
 (4320338477,'30306b346e36633332'),
 (4320338478,'303363643032713530'),
 (4320338482,'30306b346e36633332'),
 (4320338483,'3031626a3361773237'),
 (4320338484,'303434376665363331'),
 (4320338485,'303434376665363331'),
 (4320338488,'303367327a6a703037'),
 (4320338503,'303131653962743933'),
 (4320338505,'303434376665363331'),
 (4320338508,'303470343931323331'),
 (4320338512,'303461716174343633'),
 (4397997914,'303363643032713530'),
 (4497482893,'303138376b777a3038'),
 (4562087700,'3032316e7868723632'),
 (4640374813,'3034316a797a703631'),
 (5036704850,'3035677a6365673231'),
 (5257815122,'303167617670623435'),
 (5515530138,'303034737678383134'),
 (5536997709,'303331336a62373530'),
 (5606758034,'30316377717a653838'),
 (5660121338,'30346a737a36653637'),
 (5691848030,'303131617368703139'),
 (5741372674,'303263616662723737'),
 (5748446266,'303065356b30383231'),
 (6127909145,'30346a737a36653637'),
 (6152927867,'303070793831343135'),
 (6473652654,'3034717a666e303430'),
 (6572356025,'303533307074733530'),
 (6799321791,'30317467797a773439'),
 (6928284800,'303238393173723439'),
 (6934941887,'3032376b6131783830'),
 (7008453122,'303434376665363331'),
 (7275590676,'303371633876683937'),
 (7291921329,'303077716462633633'),
 (7311471023,'30306b346e36633332'),
 (7398511964,'303032343071393830'),
 (7674623865,'3033347433306a3335'),
 (8014428144,'30336e74657a653237'),
 (8142712028,'3035796a3379393737'),
 (8176905380,'303238777033793538'),
 (8389505240,'303337727668353138'),
 (8394932145,'3030667135636d3138'),
 (8646691630,'3035786d6631683439'),
 (8970386038,'303363716432763234')
AS t(funder_id, parent_ror)

-- COMMAND ----------

-- ROR parent links: ROR's parent rows and its mirrored child rows (ROR lists some links on one side only).
CREATE OR REPLACE TABLE openalex.funders.funder_resolver_ror_parent AS
SELECT DISTINCT lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1)) child_rk, lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)) parent_rk
FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'parent'
UNION
SELECT DISTINCT lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)), lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1))
FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'child'

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_lineage AS
WITH p1 AS (SELECT child_rk rk, parent_rk ark, 1 d FROM openalex.funders.funder_resolver_ror_parent),
p2 AS (SELECT a.rk, b.parent_rk ark, 2 d FROM p1 a JOIN openalex.funders.funder_resolver_ror_parent b ON b.child_rk = a.ark),
p3 AS (SELECT a.rk, b.parent_rk ark, 3 d FROM p2 a JOIN openalex.funders.funder_resolver_ror_parent b ON b.child_rk = a.ark),
p4 AS (SELECT a.rk, b.parent_rk ark, 4 d FROM p3 a JOIN openalex.funders.funder_resolver_ror_parent b ON b.child_rk = a.ark),
rp AS (SELECT rk, ark, min(d) d FROM (SELECT * FROM p1 UNION ALL SELECT * FROM p2 UNION ALL SELECT * FROM p3 UNION ALL SELECT * FROM p4) x
       WHERE rk <> ark GROUP BY rk, ark),
c AS (SELECT funder_id, ror_key, display_key FROM openalex.funders.funder_resolver_catalogue WHERE ror_key IS NOT NULL),
own AS (SELECT DISTINCT c.funder_id, c.ror_key FROM c JOIN openalex.funders.funder_resolver_ror_names n ON n.ror_key = c.ror_key AND n.name_key = c.display_key),
pr AS (SELECT DISTINCT p.funder_id, o.funder_id ancestor_id FROM openalex.funders.funder_programme_parents p
       JOIN openalex.funders.funder_resolver_catalogue k ON k.funder_id = p.funder_id AND k.ror_key IS NULL
       JOIN own o ON o.ror_key = lower(trim(p.parent_ror)))
SELECT f.funder_id, g.funder_id ancestor_id, min(rp.d) depth, 'ror parent' via
FROM c f JOIN rp ON rp.rk = f.ror_key JOIN c g ON g.ror_key = rp.ark GROUP BY f.funder_id, g.funder_id
UNION ALL
SELECT f.funder_id, g.funder_id, 0, 'same ror' FROM c f JOIN own g ON g.ror_key = f.ror_key AND g.funder_id <> f.funder_id
WHERE f.funder_id NOT IN (SELECT funder_id FROM own)
UNION ALL
SELECT funder_id, ancestor_id, 1, 'programme' FROM pr
UNION ALL
SELECT pr.funder_id, a.funder_id, min(rp.d) + 1, 'programme' FROM pr JOIN c b ON b.funder_id = pr.ancestor_id JOIN rp ON rp.rk = b.ror_key
JOIN c a ON a.ror_key = rp.ark GROUP BY pr.funder_id, a.funder_id

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_settings AS SELECT true inside_parent_ok

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_open AS
SELECT m.mention_id, m.work_id, m.funder_name, m.name_key nk, openalex.funders.funder_loose_key(m.funder_name) lk
FROM openalex.funders.funder_mentions m JOIN openalex.funders.funder_resolver_first_pass r ON r.mention_id = m.mention_id
WHERE r.funder_id IS NULL AND r.hold_reason IS NULL AND m.name_key IS NOT NULL AND m.name_key <> ''

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_loose_owners AS
SELECT loose_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id FROM openalex.funders.funder_resolver_loose_names
WHERE loose_key IS NOT NULL AND loose_key <> '' GROUP BY loose_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_name_owners AS
SELECT name_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id,
 length(name_key) - length(replace(name_key, ' ', '')) + 1 ntok, split_part(name_key, ' ', 1) first_tok
FROM openalex.funders.funder_resolver_names WHERE name_key <> '' GROUP BY name_key

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_clean_loose AS
SELECT lo.loose_key, lo.funder_id
FROM openalex.funders.funder_resolver_step_fl_loose_owners lo JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = lo.funder_id
WHERE lo.owners = 1 AND instr(lo.loose_key, ' ') > 0
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_ror_loose r WHERE r.loose_key = lo.loose_key AND (c.ror_key IS NULL OR r.ror_key <> c.ror_key))
 AND NOT regexp_like(lo.loose_key, '^(research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural)( (research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural))*$')

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_table AS
WITH k AS (SELECT o.mention_id, o.work_id, lower(regexp_replace(trim(o.funder_name), ' +', ' ')) rk FROM openalex.funders.funder_resolver_step_fl_open o),
g AS (SELECT k.mention_id, max(t.funder_id) funder_id FROM k JOIN openalex.funders.funder_resolver_name_table t ON t.raw_key = k.rk AND t.country = '*'
      GROUP BY k.mention_id HAVING count(DISTINCT t.funder_id) = 1),
c AS (SELECT k.mention_id, max(t.funder_id) funder_id FROM k JOIN openalex.funders.funder_resolver_name_table t ON t.raw_key = k.rk AND t.country <> '*'
      JOIN openalex.funders.funder_mention_author_countries w ON w.work_id = k.work_id AND w.country_code = t.country
      GROUP BY k.mention_id HAVING count(DISTINCT t.funder_id) = 1)
SELECT coalesce(g.mention_id, c.mention_id) mention_id, coalesce(g.funder_id, c.funder_id) funder_id
FROM g FULL OUTER JOIN c ON c.mention_id = g.mention_id
JOIN openalex.funders.funder_resolver_catalogue cat ON cat.funder_id = coalesce(g.funder_id, c.funder_id)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_agency AS
SELECT o.mention_id, max(n.funder_id) funder_id
FROM openalex.funders.funder_resolver_step_fl_open o
JOIN openalex.funders.funder_resolver_names n ON n.name_key = regexp_extract(o.nk, '^([a-z][a-z0-9]{1,9})( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr))? hhs$', 1)
JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = n.funder_id AND c.country_code = 'US'
WHERE regexp_like(o.nk, '^[a-z][a-z0-9]{1,9}( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr))? hhs$')
GROUP BY o.mention_id HAVING count(DISTINCT n.funder_id) = 1

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_loose AS
SELECT o.mention_id, l.funder_id
FROM openalex.funders.funder_resolver_step_fl_open o JOIN openalex.funders.funder_resolver_step_fl_clean_loose l ON l.loose_key = o.lk
WHERE NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds h WHERE h.name_key = o.nk)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_order AS
WITH o AS (SELECT mention_id, nk, array_join(array_sort(array_distinct(split(lk, ' '))), ' ') ok FROM openalex.funders.funder_resolver_step_fl_open WHERE instr(lk, ' ') > 0),
n AS (SELECT array_join(array_sort(array_distinct(split(loose_key, ' '))), ' ') ok, count(DISTINCT funder_id) owners, max(funder_id) funder_id
      FROM openalex.funders.funder_resolver_loose_names WHERE instr(loose_key, ' ') > 0 GROUP BY 1),
r AS (SELECT DISTINCT array_join(array_sort(array_distinct(split(loose_key, ' '))), ' ') ok, ror_key FROM openalex.funders.funder_resolver_ror_loose
      WHERE instr(loose_key, ' ') > 0)
SELECT o.mention_id, n.funder_id FROM o JOIN n ON n.ok = o.ok AND n.owners = 1
JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = n.funder_id
WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.ok = o.ok AND (c.ror_key IS NULL OR r.ror_key <> c.ror_key))
 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds h WHERE h.name_key = o.nk)
 AND NOT regexp_like(o.ok, '^(research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural)( (research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural))*$')

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_skeleton AS
WITH o AS (SELECT mention_id, nk, openalex.funders.funder_skeleton_key(funder_name) sk FROM openalex.funders.funder_resolver_step_fl_open
           WHERE regexp_like(funder_name, '[A-Za-z][?]+[A-Za-z]|[?][?]|Ã.|Â|â€')),
s AS (SELECT sk, count(DISTINCT funder_id) owners, max(funder_id) funder_id
      FROM (SELECT openalex.funders.funder_skeleton_key(raw_key) sk, funder_id FROM openalex.funders.funder_resolver_names) x GROUP BY sk)
SELECT o.mention_id, s.funder_id FROM o JOIN s ON s.sk = o.sk AND s.owners = 1
WHERE length(o.sk) >= 12 AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds h WHERE h.name_key = o.nk)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_bracket AS
WITH b AS (
 SELECT o.mention_id, o.work_id, lower(regexp_extract(o.funder_name, '[(]([A-Za-z][A-Za-z0-9&-]{1,9})[)][^A-Za-z0-9]*$', 1)) acr,
  openalex.funders.funder_loose_key(regexp_replace(o.funder_name, '[(]([A-Za-z][A-Za-z0-9&-]{1,9})[)][^A-Za-z0-9]*$', '')) rest
 FROM openalex.funders.funder_resolver_step_fl_open o WHERE regexp_like(o.funder_name, '[(][A-Za-z][A-Za-z0-9&-]{1,9}[)][^A-Za-z0-9]*$')),
c AS (
 SELECT DISTINCT b.mention_id, b.rest, n.funder_id FROM b
 JOIN openalex.funders.funder_resolver_names n ON n.name_key = b.acr
 JOIN openalex.funders.funder_resolver_catalogue fc ON fc.funder_id = n.funder_id
 JOIN openalex.funders.funder_mention_author_countries w ON w.work_id = b.work_id AND w.country_code = fc.country_code),
u AS (SELECT mention_id, max(funder_id) funder_id, max(rest) rest FROM c GROUP BY mention_id HAVING count(DISTINCT funder_id) = 1),
ov AS (
 SELECT u.mention_id, u.funder_id, max(size(array_intersect(split(u.rest, ' '), split(l.loose_key, ' '))) / greatest(size(split(u.rest, ' ')), 1)) share
 FROM u JOIN openalex.funders.funder_resolver_loose_names l ON l.funder_id = u.funder_id GROUP BY u.mention_id, u.funder_id)
SELECT mention_id, funder_id FROM ov WHERE share >= 0.5

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_typo AS
WITH c AS (
 SELECT o.mention_id, o.work_id, o.lk, l.funder_id, l.loose_key, levenshtein(o.lk, l.loose_key) d, length(o.lk) n
 FROM openalex.funders.funder_resolver_step_fl_open o JOIN openalex.funders.funder_resolver_step_fl_clean_loose l ON split_part(l.loose_key, ' ', 1) = split_part(o.lk, ' ', 1)
  AND regexp_extract(l.loose_key, '([^ ]+)$', 1) = regexp_extract(o.lk, '([^ ]+)$', 1)
  AND abs(length(l.loose_key) - length(o.lk)) <= 2
 WHERE length(o.lk) >= 15),
k0 AS (SELECT * FROM c WHERE d = 1 OR (d = 2 AND n >= 25)),
kw AS (SELECT DISTINCT mention_id, funder_id, w FROM (SELECT mention_id, funder_id, explode(array_except(split(lk, ' '), split(loose_key, ' '))) w FROM k0) x),
k AS (SELECT k0.* FROM k0 WHERE NOT EXISTS (SELECT 1 FROM kw WHERE kw.mention_id = k0.mention_id AND kw.funder_id = k0.funder_id
  AND kw.w IN ('anhui', 'fujian', 'gansu', 'guangdong', 'guangxi', 'guizhou', 'hainan', 'hebei', 'heilongjiang', 'henan', 'hubei', 'hunan',
   'jiangsu', 'jiangxi', 'jilin', 'liaoning', 'ningxia', 'qinghai', 'shaanxi', 'shandong', 'shanxi', 'sichuan', 'yunnan', 'zhejiang',
   'xinjiang', 'tibet', 'xizang', 'mongolia', 'beijing', 'tianjin', 'shanghai', 'chongqing', 'shenzhen', 'guangzhou', 'wuhan', 'chengdu',
   'hangzhou', 'nanjing', 'xian', 'yangzhou', 'suzhou', 'wuxi', 'changzhou', 'xiamen', 'qingdao', 'dalian', 'shenyang', 'harbin',
   'changsha', 'zhengzhou', 'jinan', 'hefei', 'nanchang', 'fuzhou', 'kunming', 'guiyang', 'lanzhou', 'nanning', 'haikou', 'taiyuan',
   'ningbo', 'wenzhou', 'foshan', 'zhuhai', 'yantai', 'weifang', 'luoyang', 'xuzhou', 'nantong', 'taizhou', 'jiaxing', 'shaoxing'))),
u AS (SELECT mention_id, max(work_id) work_id, max(funder_id) funder_id FROM k GROUP BY mention_id HAVING count(DISTINCT funder_id) = 1)
SELECT u.mention_id, u.funder_id FROM u JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = u.funder_id
WHERE EXISTS (SELECT 1 FROM openalex.funders.funder_mention_author_countries w WHERE w.work_id = u.work_id AND w.country_code = c.country_code)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_step_fl_inside AS
WITH t AS (
 SELECT mention_id, work_id, nk, lk, explode(array_distinct(split(nk, ' '))) tok FROM openalex.funders.funder_resolver_step_fl_open
 WHERE size(split(nk, ' ')) >= 4 AND NOT regexp_like(funder_name, '[|∣¦｜]')),
h0 AS (
 SELECT DISTINCT t.mention_id, t.work_id, t.nk, t.lk, ow.name_key, ow.funder_id,
  regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (of|de|del|della|des|du|di|der) ')
   AND NOT regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (of|de|del|della|des|du|di|der) (china|peoples|republic|korea|japan|india|iran|taiwan|brazil|russia|russian|canada|australia|germany|france|italy|spain|poland|turkey|thailand|vietnam|malaysia|indonesia|pakistan|egypt|mexico|chile|argentina|colombia|portugal|greece|sweden|norway|finland|denmark|netherlands|belgium|switzerland|austria|czech|hungary|romania|ukraine|israel|singapore|saudi|nigeria|south|united|usa|uk|us|america|europe|european) ') of_runon,
  regexp_extract(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (?:of|de|del|della|des|du|di|der) (.*)$', 1) after_of
 FROM t JOIN openalex.funders.funder_resolver_step_fl_name_owners ow ON ow.first_tok = t.tok AND ow.owners = 1 AND ow.ntok >= 3
 WHERE regexp_count(ow.name_key, '[^ ]{3,}') >= 2 AND ow.name_key <> t.nk
  AND instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) > 0
  AND regexp_extract(trim(substring(concat(' ', t.nk, ' '), 1, instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')))), '([^ ]+)$', 1)
      NOT IN ('provincial', 'province', 'municipal', 'municipality', 'city', 'county', 'regional', 'prefectural', 'prefecture',
              'district', 'state', 'local', 'autonomous', 'to',
              'anhui', 'fujian', 'gansu', 'guangdong', 'guangxi', 'guizhou', 'hainan', 'hebei', 'heilongjiang', 'henan', 'hubei',
              'hunan', 'jiangsu', 'jiangxi', 'jilin', 'liaoning', 'ningxia', 'qinghai', 'shaanxi', 'shandong', 'shanxi', 'sichuan',
              'yunnan', 'zhejiang', 'xinjiang', 'tibet', 'xizang', 'mongolia', 'beijing', 'tianjin', 'shanghai', 'chongqing',
              'shenzhen', 'guangzhou', 'wuhan', 'chengdu', 'hangzhou', 'nanjing', 'xian')
  AND split_part(ow.name_key, ' ', 1) NOT IN ('department', 'institute', 'faculty', 'school', 'college', 'center', 'centre', 'division',
              'laboratory', 'office')
  AND NOT regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1),
              '^ et (de|du|des|la) ')
  AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_holds hd WHERE hd.name_key = ow.name_key)
  AND NOT EXISTS (SELECT 1 FROM openalex.funders.funder_resolver_catalogue hc WHERE hc.funder_id = ow.funder_id AND instr(hc.display_key, ow.name_key) > 1
              AND split_part(hc.display_key, ' ', 1) IN ('department', 'institute', 'faculty', 'school', 'college', 'center', 'centre',
                  'division', 'laboratory', 'office', 'unit', 'program', 'programme')
              AND split_part(ow.name_key, ' ', 1) IN ('university', 'universidad', 'universidade', 'universite', 'universita', 'universitat',
                  'universiteit', 'college', 'academy', 'hospital', 'school'))
  AND NOT regexp_like(ow.name_key, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department|the|key|state|natural|grant)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department|the|key|state|natural|grant))*$')),
ofp AS (SELECT DISTINCT m.mention_id, m.funder_id, m.name_key FROM h0 m JOIN h0 a ON a.mention_id = m.mention_id
  JOIN openalex.funders.funder_resolver_lineage l ON l.funder_id = m.funder_id AND l.ancestor_id = a.funder_id
  WHERE m.of_runon AND instr(concat(m.after_of, ' '), concat(a.name_key, ' ')) = 1),
h AS (SELECT h0.* FROM h0 WHERE NOT h0.of_runon
  OR EXISTS (SELECT 1 FROM ofp WHERE ofp.mention_id = h0.mention_id AND ofp.funder_id = h0.funder_id AND ofp.name_key = h0.name_key)),
mx AS (SELECT h.* FROM h WHERE NOT EXISTS (SELECT 1 FROM h h2 WHERE h2.mention_id = h.mention_id AND h2.name_key <> h.name_key
        AND instr(concat(' ', h2.name_key, ' '), concat(' ', h.name_key, ' ')) > 0)),
ok AS (
 SELECT mx.*, c.family_id FROM mx JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = mx.funder_id
 WHERE c.country_code IS NULL OR trim(c.country_code) = ''
  OR EXISTS (SELECT 1 FROM openalex.funders.funder_mention_author_countries w WHERE w.work_id = mx.work_id AND w.country_code = c.country_code)),
cand AS (SELECT * FROM ok),
gw AS (SELECT DISTINCT c.mention_id, c.funder_id FROM cand c JOIN cand d ON d.mention_id = c.mention_id
  JOIN openalex.funders.funder_resolver_lineage l ON l.funder_id = d.funder_id AND l.ancestor_id = c.funder_id
  LEFT JOIN openalex.funders.funder_resolver_lineage r ON r.funder_id = c.funder_id AND r.ancestor_id = d.funder_id
  WHERE r.funder_id IS NULL),
spec0 AS (SELECT c.* FROM cand c WHERE NOT EXISTS (SELECT 1 FROM gw WHERE gw.mention_id = c.mention_id AND gw.funder_id = c.funder_id)),
fam AS (SELECT mention_id FROM spec0 GROUP BY mention_id HAVING count(DISTINCT family_id) = 1),
spec AS (SELECT s.* FROM spec0 s JOIN fam ON fam.mention_id = s.mention_id),
pick AS (SELECT mention_id, work_id, nk, lk, funder_id, name_key FROM (
  SELECT spec.*, row_number() OVER (PARTITION BY mention_id ORDER BY length(name_key) DESC, funder_id, name_key) rn FROM spec) x
 WHERE rn = 1),
pw AS (SELECT DISTINCT mention_id, w FROM (
  SELECT p.mention_id, explode(split(concat_ws(' ', openalex.funders.funder_loose_key(p.name_key), openalex.funders.funder_loose_key(c.display_key)), ' ')) w
  FROM pick p JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = p.funder_id
  UNION ALL
  SELECT p.mention_id, n.loose_key FROM pick p JOIN openalex.funders.funder_resolver_loose_names n ON n.funder_id = p.funder_id WHERE instr(n.loose_key, ' ') = 0) x),
cn AS (SELECT p.mention_id, p.lk, l.funder_id child_id, n.loose_key ck
 FROM pick p JOIN openalex.funders.funder_resolver_lineage l ON l.ancestor_id = p.funder_id
 JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = l.funder_id
 JOIN openalex.funders.funder_resolver_loose_names n ON n.funder_id = l.funder_id
 WHERE c.country_code IS NULL OR trim(c.country_code) = ''
  OR EXISTS (SELECT 1 FROM openalex.funders.funder_mention_author_countries w WHERE w.work_id = p.work_id AND w.country_code = c.country_code)),
cwd AS (SELECT DISTINCT mention_id, lk, child_id, ck, w FROM (SELECT mention_id, lk, child_id, ck, explode(split(ck, ' ')) w FROM cn) x
 WHERE length(w) >= 3 AND NOT EXISTS (SELECT 1 FROM pw WHERE pw.mention_id = x.mention_id AND pw.w = x.w)),
cov AS (SELECT mention_id, child_id, ck, count(*) k, sum(CASE WHEN instr(concat(' ', lk, ' '), concat(' ', w, ' ')) > 0 THEN 1 ELSE 0 END) hit
 FROM cwd GROUP BY mention_id, child_id, ck),
acr AS (SELECT p.mention_id, l.funder_id child_id FROM pick p JOIN openalex.funders.funder_resolver_lineage l ON l.ancestor_id = p.funder_id
 JOIN openalex.funders.funder_resolver_step_fl_name_owners o ON o.funder_id = l.funder_id AND o.owners = 1 AND o.ntok = 1 AND length(o.name_key) >= 4
 JOIN openalex.funders.funder_resolver_catalogue c ON c.funder_id = l.funder_id
 WHERE instr(concat(' ', p.nk, ' '), concat(' ', o.name_key, ' ')) > 0
  AND (c.country_code IS NULL OR trim(c.country_code) = ''
   OR EXISTS (SELECT 1 FROM openalex.funders.funder_mention_author_countries w WHERE w.work_id = p.work_id AND w.country_code = c.country_code))),
named AS (SELECT mention_id, child_id, hit k FROM cov WHERE (k >= 2 AND hit = k) OR (hit >= 3 AND hit = k - 1)
 UNION ALL SELECT mention_id, child_id, 1 k FROM acr),
best AS (SELECT mention_id, max(k) k FROM named GROUP BY mention_id),
child AS (SELECT n.mention_id, max(n.child_id) child_id FROM named n JOIN best b ON b.mention_id = n.mention_id AND n.k = b.k
          WHERE NOT EXISTS (SELECT 1 FROM cov o WHERE o.mention_id = n.mention_id AND o.child_id <> n.child_id AND o.hit >= n.k)
          GROUP BY n.mention_id HAVING count(DISTINCT n.child_id) = 1),
lw AS (SELECT DISTINCT mention_id FROM (SELECT p.mention_id, explode(split(p.lk, ' ')) w FROM pick p) x
 WHERE w IN ('program', 'programme', 'project', 'plan', 'scheme', 'talent', 'team', 'group', 'laboratory', 'lab', 'center', 'centre',
      'institute', 'faculty', 'department', 'school', 'college', 'office', 'division', 'initiative', 'fellowship', 'scholar',
      'scholarship', 'fund', 'foundation', 'committee', 'hospital', 'unit', 'station', 'platform', 'joint', 'special')
  AND NOT EXISTS (SELECT 1 FROM pw WHERE pw.mention_id = x.mention_id AND pw.w = x.w))
SELECT p.mention_id, coalesce(ch.child_id, p.funder_id) funder_id, ch.child_id IS NOT NULL by_child, lw.mention_id IS NOT NULL leftover
FROM pick p LEFT JOIN child ch ON ch.mention_id = p.mention_id LEFT JOIN lw ON lw.mention_id = p.mention_id
CROSS JOIN openalex.funders.funder_resolver_step_fl_settings s
WHERE s.inside_parent_ok OR ch.child_id IS NOT NULL OR lw.mention_id IS NULL

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.funders.funder_resolver_rules AS
SELECT r.mention_id, r.source, r.record_id, r.work_id,
 coalesce(r.funder_id, nt.funder_id, a.funder_id, l.funder_id, wo.funder_id, sk.funder_id, b.funder_id, t.funder_id, i.funder_id) funder_id,
 CASE WHEN r.funder_id IS NOT NULL THEN r.resolution_path WHEN nt.funder_id IS NOT NULL THEN 'name table' WHEN a.funder_id IS NOT NULL THEN 'agency code'
      WHEN l.funder_id IS NOT NULL THEN 'loose name' WHEN wo.funder_id IS NOT NULL THEN 'word order'
      WHEN sk.funder_id IS NOT NULL THEN 'encoding damage' WHEN b.funder_id IS NOT NULL THEN 'bracketed acronym'
      WHEN t.funder_id IS NOT NULL THEN 'typo' WHEN i.funder_id IS NOT NULL THEN 'named inside' END resolution_path,
 r.hold_reason, r.confirmed_by,
 r.name_funder_id, r.name_rule, r.name_hold, r.grant_prefix_funder_id, r.tiebreak_funder_id, r.starts_funder_id, r.ror_funder_id
FROM openalex.funders.funder_resolver_first_pass r
LEFT JOIN openalex.funders.funder_resolver_step_fl_table nt ON nt.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_agency a ON a.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_loose l ON l.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_order wo ON wo.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_skeleton sk ON sk.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_bracket b ON b.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_typo t ON t.mention_id = r.mention_id
LEFT JOIN openalex.funders.funder_resolver_step_fl_inside i ON i.mention_id = r.mention_id

-- COMMAND ----------

SELECT assert_true(count(*)=count(DISTINCT mention_id),'Funder resolver: more than one answer for a mention') FROM openalex.funders.funder_resolver_rules

-- COMMAND ----------

SELECT assert_true((SELECT count(*) FROM openalex.funders.funder_resolver_rules)=(SELECT count(*) FROM openalex.funders.funder_resolver_first_pass),'Funder resolver: the second pass lost or added a mention') 

-- COMMAND ----------

SELECT source, coalesce(resolution_path,'unresolved') resolution_path, coalesce(hold_reason,'-') hold_reason, count(*) mentions
FROM openalex.funders.funder_resolver_rules GROUP BY 1,2,3 ORDER BY 1, mentions DESC
