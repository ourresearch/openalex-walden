-- Map_Work_Ids 1/3, match_locations_by_identifier (oxjob #764, #1668). Every record that needs a work tonight (absent from the
-- registry, or registered NULL: NULL anchors retry nightly) into __PENDING__, then its answer by identifier into __VERDICTS__,
-- the night's one answer table (AssignWorkIds adds the location matcher's answers and the new ids, then pins from it).
-- Strict tier precedence doi -> pmid -> arxiv -> version_of -> has_version -> crossref_preprint over works that already exist,
-- then `merged_winner`: a record a merge job unpinned since the previous nightly pinned (__REG_OLD__) goes to the winner its old
-- work was merged into (merged_work_ids, which every merge job writes when it runs; on 2026-11-01 all ~31K re-pinned records
-- were of this kind and 99.97% landed on the winner), then legacy adoption (a mag record's mag id, a repo record's PMH crosswalk
-- id) when nothing resolves but the record is mintable. The title rule decides nothing (Casey 2026-11-02): its pick is kept as
-- `title_pick`, an input to the location matcher, which decides the first-sight records (never pinned before) left without a
-- work. A re-pinned record with no match mints (a split job's records, as before); a nightly retry with no match stays parked.
-- doi matching is on the CLEANED form ([^a-zA-Z0-9./-] stripped) on both sides; keys are scrubbed of degenerate values here, once.
-- oxjob #2169: a notice about a work (retraction, correction, erratum, expression of concern, comment) never lands on that work's
-- id, whichever answer put it there; it mints or joins the notice's own work instead.
-- oxjob #1161: a repository record whose DOI field names another item (its book's or proceedings' DOI, a DOI it cites) binds
-- and registers without that DOI (__PENDING__.doi_withheld keeps it for the night). oxjob #1161 (Guard A): an author-less
-- repository record with no DOI / PMID / arXiv id, whose key one endpoint sends tonight with 3+ full dates, mints on its title and
-- date, so a serial's issues mint apart. oxjob #1161 (Guard O): a DOI step 4b can't judge that one endpoint sends tonight on 3+
-- titles by 3+ first authors (a batch stamped with one DOI), and a Crossref Funder Registry DOI, bind and register without it.
--
-- oxjob #2169: notice -> the work it is about, as its record declares it. The help page's "Separate works" notices (Casey
-- 2026-11-11): Crossref `update-to` / `updated-by` of those types, PubMed CommentsCorrections from the notice's side. One
-- definition for this step, the location matcher (ScoreXgboost) and MergeIdenticalKeyWorks; rebuilt here every night.
-- oxjob #3274 (2026-12-11): Crossref `withdrawal` and `removal` notices too, when the notice's DOI is not the DOI it withdraws.
-- A withdrawal notice with its own DOI is a separate work linked to its paper (#2264's pull-notice links, Jason 2026-11-22;
-- dedup: any link other than a same-work declaration blocks a merge, Jason 2026-11-16), but with no pair here the merge
-- guards let #1902 (2026-11-03) and #2120 (2026-12-10) fold 262 of them into their paper's work, which then shows the
-- notice's DOI (W2997236163: 10.2514/6.2020-2093 and its withdrawal 10.2514/6.2020-2093.c1; 250 of the 264 are AIAA .c1).
-- A self-pointing update (Elsevier's withdrawn article: 1,398 withdrawal + 981 removal DOIs) stays out, as every type's
-- does (the final SELECT drops notice_id = target_id), so a DOI's twin works still merge. Dry run 2026-12-11: +2,125 rows
-- (2,093 withdrawal, 32 removal), the other 1.94M rows unchanged.
CREATE OR REPLACE TABLE openalex.works.notice_link_pairs
COMMENT 'oxjob #2169: notice record -> the record it is about (doi: cleaned lowercase DOI, pmid: digits). Rebuilt nightly by Map_Work_Ids.'
AS
WITH cr AS (
  SELECT lower(e.native_id) AS notice, lower(u.DOI) AS target, lower(u.type) AS notice_type
  FROM openalex.crossref.crossref_exploded e LATERAL VIEW explode(e.`update-to`) x AS u
  WHERE size(e.`update-to`) > 0
  UNION ALL
  SELECT lower(u.DOI), lower(e.native_id), lower(u.type)
  FROM openalex.crossref.crossref_exploded e LATERAL VIEW explode(e.`updated-by`) x AS u
  WHERE size(e.`updated-by`) > 0
),
pm AS (
  SELECT CAST(e.pmid AS STRING) AS notice, CAST(cc.PMID._VALUE AS STRING) AS target, lower(cc._RefType) AS notice_type
  FROM openalex.pubmed.pubmed_exploded e
  LATERAL VIEW explode(e.MedlineCitation.CommentsCorrectionsList.CommentsCorrections) x AS cc
),
pairs AS (
  SELECT 'doi' AS ns, regexp_replace(notice, '[^a-zA-Z0-9\./-]', '') AS notice_id,
         regexp_replace(target, '[^a-zA-Z0-9\./-]', '') AS target_id, notice_type, 'crossref' AS src
  FROM cr
  WHERE notice_type IN ('retraction', 'partial_retraction', 'correction', 'erratum', 'corrigendum', 'expression_of_concern',
                        'withdrawal', 'removal')
  UNION ALL
  SELECT 'pmid', notice, target, notice_type, 'pubmed'
  FROM pm
  WHERE notice_type IN ('retractionof', 'partialretractionof', 'erratumfor', 'expressionofconcernfor', 'commenton')
),
-- oxjob #2169 (step S2, 2026-12-07): two-way Crossref pairs. Some articles' deposits name their own notice back as the notice
-- (EMBO's 2004 article 10.1038/sj.emboj.7600224, retitled 'Retraction Note: ...', has update-to its 2019 retraction
-- 10.15252/embj.2019102435; J Exp Med's corrections), so each side reads as the other's notice. SplitNotices then held the EMBO
-- article's work as the notice's (`notice_owns_the_work`) and left the 2019 notice's PubMed and PMC records on it. Drop the
-- direction the two Crossref records contradict: the later record is the notice when they are dated more than 31 days apart
-- (as CreateWorkPullNoticeLinks: "the later one is the notice"; a 1 January date in the same year tells nothing), else the
-- one whose title reads as a notice (SplitNotices' NOTICE_TITLE, plus Taylor & Francis's 'Statement of Retraction'). Tells
-- that disagree, or none, or PubMed's own one-way link pointing the other way (Curr Med Res Opin 10.1080/03007995.2019.1706283:
-- the article's print date is later than its notice's): both directions stay. Dry run 2026-12-07: 555 of 1.94M rows dropped,
-- two-way pairs 625 -> 70; PubMed links 195 of them, agrees on 183 and contradicts none one-way; SplitNotices then frees 5
-- records on 2 works (the EMBO notice's PubMed + PMC records); CreateWorksBase's retraction-notice list (#1500) gains 223
-- notice DOIs and loses 4 articles' (<= 187 works' is_retracted). Readers that pair DOIs either way (MergeDeclaredLinks)
-- see no change.
tw AS (
  SELECT a.notice_id AS a, a.target_id AS b
  FROM (SELECT DISTINCT notice_id, target_id FROM pairs WHERE ns = 'doi') a
  JOIN (SELECT DISTINCT notice_id, target_id FROM pairs WHERE ns = 'doi') b
    ON a.notice_id = b.target_id AND a.target_id = b.notice_id
  WHERE a.notice_id < a.target_id
),
tw_rec AS (
  SELECT d, MIN(published_date) AS dt,
         MAX(title RLIKE '(?i)^[^a-z0-9]*((author|publisher)[^ ]{0,3} +)?(correction|corrigendum|erratum|errata|retraction|notice of retraction|statement of retraction|expression of concern|comment|reply|rebuttal)([^a-z]|$)') AS titled_notice
  FROM (
    SELECT regexp_replace(lower(merge_key.doi), '[^a-zA-Z0-9\./-]', '') AS d, published_date, title
    FROM __LOCATIONS__
    WHERE provenance = 'crossref'
      AND regexp_replace(lower(merge_key.doi), '[^a-zA-Z0-9\./-]', '') IN (SELECT a FROM tw UNION SELECT b FROM tw)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1
  ) l
  GROUP BY d
),
tw_tells AS (
  SELECT tw.a, tw.b,
         CASE WHEN ra.dt IS NULL OR rb.dt IS NULL THEN NULL
              WHEN year(ra.dt) = year(rb.dt) AND (date_format(ra.dt, 'MM-dd') = '01-01' OR date_format(rb.dt, 'MM-dd') = '01-01') THEN NULL
              WHEN datediff(ra.dt, rb.dt) > 31 THEN tw.a
              WHEN datediff(rb.dt, ra.dt) > 31 THEN tw.b END AS by_date,
         CASE WHEN ra.titled_notice AND NOT rb.titled_notice THEN tw.a
              WHEN rb.titled_notice AND NOT ra.titled_notice THEN tw.b END AS by_title
  FROM tw LEFT JOIN tw_rec ra ON ra.d = tw.a LEFT JOIN tw_rec rb ON rb.d = tw.b
),
-- PubMed's direction, where both sides have a PubMed record and only one of them declares itself about the other
tw_pm AS (
  SELECT DISTINCT regexp_replace(lower(merge_key.doi), '[^a-zA-Z0-9\./-]', '') AS d, merge_key.pmid AS pmid
  FROM __LOCATIONS__
  WHERE provenance = 'pubmed' AND NULLIF(merge_key.pmid, '') IS NOT NULL
    AND regexp_replace(lower(merge_key.doi), '[^a-zA-Z0-9\./-]', '') IN (SELECT a FROM tw UNION SELECT b FROM tw)
),
tw_pubmed AS (
  SELECT tw.a, tw.b,
         CASE WHEN max(pab.notice_id IS NOT NULL) AND NOT max(pba.notice_id IS NOT NULL) THEN tw.a
              WHEN max(pba.notice_id IS NOT NULL) AND NOT max(pab.notice_id IS NOT NULL) THEN tw.b END AS by_pubmed
  FROM tw
  JOIN tw_pm ma ON ma.d = tw.a
  JOIN tw_pm mb ON mb.d = tw.b
  LEFT JOIN pairs pab ON pab.ns = 'pmid' AND pab.notice_type <> 'commenton' AND pab.notice_id = ma.pmid AND pab.target_id = mb.pmid
  LEFT JOIN pairs pba ON pba.ns = 'pmid' AND pba.notice_type <> 'commenton' AND pba.notice_id = mb.pmid AND pba.target_id = ma.pmid
  GROUP BY tw.a, tw.b
),
-- the direction dropped: the side the tells name as the article, as the notice of the side they name as the notice
tw_drop AS (
  SELECT IF(notice = a, b, a) AS notice_id, notice AS target_id
  FROM (SELECT t.a, t.b, COALESCE(t.by_date, t.by_title) AS notice, m.by_pubmed
        FROM tw_tells t LEFT JOIN tw_pubmed m ON m.a = t.a AND m.b = t.b
        WHERE t.by_date IS NULL OR t.by_title IS NULL OR t.by_date = t.by_title) x
  WHERE notice IS NOT NULL AND (by_pubmed IS NULL OR by_pubmed = notice)
)
SELECT DISTINCT p.ns AS notice_ns, p.notice_id, p.ns AS target_ns, p.target_id, p.notice_type, p.src
FROM pairs p
LEFT ANTI JOIN tw_drop x ON p.ns = 'doi' AND x.notice_id = p.notice_id AND x.target_id = p.target_id
WHERE p.notice_id <> '' AND p.target_id <> '' AND p.notice_id <> p.target_id
;
CREATE OR REPLACE TABLE __PENDING__
CLUSTER BY (provenance, native_id_namespace, native_id)
AS
WITH t AS (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY provenance, native_id_namespace, native_id
           ORDER BY updated_date DESC) AS rwcnt
  FROM __LOCATIONS__
  QUALIFY rwcnt = 1
),
-- oxjob #1099: Crossref-declared preprint <-> article pairs (`is-preprint-of` on the preprint or `has-preprint` on the article),
-- typed, from the one definition MergeDeclaredLinks also reads (it recreates the view before this task)
cr_pairs AS (
  SELECT pre, pub FROM openalex.works.preprint_link_pairs WHERE arm = 'crossref'
),
cr_partners AS (
  SELECT d, MAX(is_pre) AS is_pre, ARRAY_SORT(COLLECT_SET(p)) AS dois
  FROM (SELECT pre AS d, pub AS p, TRUE AS is_pre FROM cr_pairs UNION ALL SELECT pub, pre, FALSE FROM cr_pairs)
  GROUP BY d
),
old AS (
  SELECT provenance, native_id_namespace, native_id, MIN(work_id) AS old_work_id FROM __REG_OLD__ WHERE work_id IS NOT NULL
  GROUP BY provenance, native_id_namespace, native_id
)
SELECT t.provenance, t.native_id_namespace, t.native_id,
       (r.native_id IS NOT NULL) AS is_retry,
       (r.native_id IS NULL AND o.native_id IS NULL) AS first_sight,
       CASE WHEN r.native_id IS NULL THEN o.old_work_id END AS old_work_id,
       NULLIF(t.merge_key.doi, '')  AS doi,
       NULLIF(regexp_replace(t.merge_key.doi, '[^a-zA-Z0-9\./-]', ''), '') AS doi_clean,
       NULLIF(t.merge_key.pmid, '') AS pmid,
       CASE WHEN t.merge_key.arxiv IN ('arXiv:', '') THEN NULL
            -- oxjob #4436: a DataCite dataset, software or supplement deposit has no arXiv id of its own. Its merge_key.arxiv is
            -- the paper it declares a relation to (IsVariantFormOf, IsVersionOf, IsOriginalFormOf ...: identity relations in
            -- normalize.py), so the arxiv tier bound it to that paper's work and registered the paper's key on it: DiffuCpG's
            -- Zenodo software (IsVariantFormOf arXiv:2006.11239) sits on the DDPM paper W3036167779; on 31 Dec 2026, 114 such
            -- records sat on 57 arXiv papers' works. A declaration never joins items of different types (dedup 2026-10-15,
            -- Casey), so these bind by DOI, version declaration or the location matcher, never by the arXiv id they name.
            WHEN t.provenance = 'datacite' AND lower(t.type) IN ('dataset', 'software', 'supplementary-materials') THEN NULL
            ELSE t.merge_key.arxiv END AS arxiv,
       -- oxjob #2785: a record with no DOI, PMID or arXiv id starts a work only when its title key (normalized title + '_' + first
       -- author) is longer than 20 characters. A complete Chinese title is often 10 to 16 characters, so such a record of the
       -- Chinese journals crawled from their own websites registered with a NULL work forever. Its key becomes the record's own
       -- id, as key_language_archive_records in notebooks/ingest/Repo.py does for The Language Archive: each record can start its
       -- own work and never pools with another by title. First-sight records still go to the location matcher first. Titles with
       -- no author, and titles with under 6 Chinese characters (column headings, notices), keep the old behaviour. Revert: put
       -- back the one line NULLIF(t.merge_key.title_author, '') AS title_author.
       CASE WHEN t.provenance = 'repo'
             AND (t.endpoint_id LIKE 'cn2785x%'
                  OR t.endpoint_id IN ('jvs2785zdycj8magtech1', 'cje2785stxzz8magtech1', 'cjae2785yys8magtech01'))
             AND NULLIF(t.merge_key.doi, '') IS NULL AND NULLIF(t.merge_key.pmid, '') IS NULL
             AND NULLIF(t.merge_key.arxiv, '') IS NULL
             AND length(t.merge_key.title_author) <= 20 AND instr(t.merge_key.title_author, '_') > 0
             AND length(regexp_replace(t.title, '[^一-龥]', '')) >= 6
            THEN concat('chinese-journal:', t.native_id)
            -- oxjob #4575: the same for every other repository record whose title key has an author, 20 characters or fewer and
            -- at least 6 Chinese or Japanese characters in its title: its key becomes its own id, so it can start its own work
            -- and never pools with another by title. The rule of 3 Sep 2026 (oxjob #969): every record gets a work, however
            -- short its title, and a key of 20 characters or fewer is never used to merge. First-sight records still go to the
            -- location matcher first. Left as they were: types other (covers, contents pages) and dataset (specimen photos), OSF
            -- projects, whole journal issues (raw type journal) and Taiwanese teacher-qualification files. Revert: delete this WHEN.
            WHEN t.provenance IN ('repo', 'repo_backfill')
             AND NULLIF(t.merge_key.doi, '') IS NULL AND NULLIF(t.merge_key.pmid, '') IS NULL
             AND (NULLIF(t.merge_key.arxiv, '') IS NULL OR t.merge_key.arxiv = 'arXiv:')
             AND length(t.merge_key.title_author) <= 20 AND split_part(t.merge_key.title_author, '_', 2) <> ''
             AND length(regexp_replace(split_part(t.merge_key.title_author, '_', 1), '[^ぁ-ヿ㐀-鿿]', '')) >= 6
             AND COALESCE(t.type, '') NOT IN ('other', 'dataset') AND lower(COALESCE(t.raw_type, '')) NOT IN ('project', 'journal')
             AND COALESCE(t.title, '') NOT LIKE '%教師資格審查資料%'
            THEN concat('short-title:', t.native_id)
            ELSE NULLIF(t.merge_key.title_author, '') END AS title_author,
       -- oxjob #880: curated junk titles never merge or mint on the title tier
       (bt.title IS NOT NULL) AS bad_title,
       CAST(get(filter(t.ids, x -> x.namespace = 'mag').id, 0) AS BIGINT) AS mag_id,
       -- oxjob #1256 / #1540: a DataCite record declaring IsVersionOf exactly one other DOI (every prefix but arXiv); oxjob #1581:
       -- Figshare and its portals declare nothing, so a DataCite DOI ending `.vN` is a version of the DOI without it
       CASE WHEN t.provenance = 'datacite' AND SIZE(ARRAY_DISTINCT(TRANSFORM(FILTER(t.ids, x -> x.relationship = 'IsVersionOf'
                   AND LOWER(COALESCE(x.namespace, 'doi')) = 'doi' AND LOWER(x.id) NOT LIKE '%10.48550/%'),
                   x -> regexp_replace(regexp_replace(LOWER(TRIM(x.id)), '^(https?://(dx[.])?doi[.]org/|doi:)', ''), '[^a-zA-Z0-9\./-]', '')))) = 1
            THEN ARRAY_DISTINCT(TRANSFORM(FILTER(t.ids, x -> x.relationship = 'IsVersionOf'
                   AND LOWER(COALESCE(x.namespace, 'doi')) = 'doi' AND LOWER(x.id) NOT LIKE '%10.48550/%'),
                   x -> regexp_replace(regexp_replace(LOWER(TRIM(x.id)), '^(https?://(dx[.])?doi[.]org/|doi:)', ''), '[^a-zA-Z0-9\./-]', '')))[0]
            WHEN t.provenance = 'datacite' AND regexp_replace(t.merge_key.doi, '[^a-zA-Z0-9\./-]', '') RLIKE '[.][vV][0-9]+$'
            THEN regexp_replace(regexp_replace(t.merge_key.doi, '[^a-zA-Z0-9\./-]', ''), '[.][vV][0-9]+$', '') END AS version_of_doi_clean,
       -- oxjob #1540: a DataCite concept record declaring HasVersion exactly one DOI (InvenioRDM parent -> its single version)
       CASE WHEN t.provenance = 'datacite' AND SIZE(ARRAY_DISTINCT(TRANSFORM(FILTER(t.ids, x -> x.relationship = 'HasVersion'
                   AND LOWER(COALESCE(x.namespace, 'doi')) = 'doi' AND LOWER(x.id) NOT LIKE '%10.48550/%'),
                   x -> regexp_replace(regexp_replace(LOWER(TRIM(x.id)), '^(https?://(dx[.])?doi[.]org/|doi:)', ''), '[^a-zA-Z0-9\./-]', '')))) = 1
            THEN ARRAY_DISTINCT(TRANSFORM(FILTER(t.ids, x -> x.relationship = 'HasVersion'
                   AND LOWER(COALESCE(x.namespace, 'doi')) = 'doi' AND LOWER(x.id) NOT LIKE '%10.48550/%'),
                   x -> regexp_replace(regexp_replace(LOWER(TRIM(x.id)), '^(https?://(dx[.])?doi[.]org/|doi:)', ''), '[^a-zA-Z0-9\./-]', '')))[0] END AS has_version_doi_clean,
       -- oxjob #1099: a Crossref preprint's declared article DOI(s), or an article's declared preprint DOI(s), cleaned like doi_clean
       cp.dois AS preprint_link_dois,
       COALESCE(cp.is_pre, FALSE) AS preprint_link_is_pre,
       CAST(NULL AS STRING) AS doi_withheld,
       -- oxjob #2631: a NACSIS-CAT (CiNii Books) catalogue record's NCID (native_id 'ncid:<NCID>', notebooks/ingest/CiniiBooks.py)
       CASE WHEN t.provenance = 'repo' AND t.native_id_namespace = 'ncid' THEN upper(substr(t.native_id, 6)) END AS ncid,
       -- oxjob #2571: an ERIC record's id (native_id 'eric:<EJ/ED id>', notebooks/ingest/Eric.py)
       CASE WHEN t.provenance = 'repo' AND t.native_id_namespace = 'eric' THEN upper(substr(t.native_id, 6)) END AS eric_id
FROM t
LEFT JOIN (SELECT DISTINCT TRIM(title) AS title FROM openalex.system.bad_titles) bt ON bt.title = TRIM(t.title)
LEFT JOIN cr_partners cp ON t.provenance = 'crossref' AND cp.d = regexp_replace(t.merge_key.doi, '[^a-zA-Z0-9\./-]', '')
LEFT JOIN __REG__ r
  ON  t.provenance = r.provenance
  AND t.native_id_namespace = r.native_id_namespace
  AND t.native_id = r.native_id
LEFT JOIN old o
  ON  t.provenance = o.provenance
  AND t.native_id_namespace = o.native_id_namespace
  AND t.native_id = o.native_id
WHERE r.native_id IS NULL OR r.work_id IS NULL
;
-- oxjob #3127 (2026-12-13): a pending Project MUSE record takes the DOI whose registered address at Crossref is that record's own
-- MUSE page. MUSE's OAI feed prints no DOI, so each of its articles went to the location matcher, which left 42,148 of 490,285
-- on a work of their own beside the article's (mostly titles a matcher can't use: 'Contributors', 'Books Received', 'Editor's
-- Note'). The link needs no guess: the DOI's depositor tells Crossref the page (resource.primary.URL, muse.jhu.edu/article/<n>,
-- also /pub/<p>/article/<n> and a trailing /pdf, /summary, ?query or #anchor), and <n> is the record's OAI id
-- (oai:muse.jhu.edu:/article/<n>; books the same way, /book/<n>). Used only when exactly one DOI names the page (505,310
-- articles, 17,349 books; 11,946 pages have two or more and are left to the matcher, as is a page no DOI names). Our Crossref
-- copy has the DOI in time: 99.4% are created on or before MUSE's datestamp day, and 99.4% of new ones reach us within a day.
-- Runs before step 4b, so a DOI whose Crossref record is plainly another item (other title, no shared author name) is withheld
-- like a DOI the record printed itself.
-- Bar: of the MUSE records in the registry, 104 drawn where the pin disagreed or was NULL, read by hand: 104 the same item; of
-- the 170,317 articles released with this DOI written in (nights 12-10 and 12-12), 170,316 landed on the DOI's work, 0 minted.
-- Dry run on night 2026-12-13's pending records: 3,246 parked MUSE records get a DOI, every one with a work, and so do 582 books
-- a merge job unpinned, whose DOI's work is the merge winner in all 582. Pinned records are never re-resolved. Revert: delete
-- this MERGE (records it bound stay bound; list them on location_denylist to drop their MUSE location).
MERGE INTO __PENDING__ AS t
USING (
  WITH pr AS (
    SELECT provenance, native_id_namespace, native_id,
           regexp_extract(lower(native_id), '^oai:muse[.]jhu[.]edu:/((article|book)/[0-9]+)$', 1) AS page
    FROM __PENDING__
    WHERE provenance IN ('repo', 'repo_backfill') AND doi IS NULL AND lower(native_id) LIKE 'oai:muse.jhu.edu:/%'
  ),
  cr AS (
    SELECT page, min(doi) AS doi
    FROM (
      SELECT lower(native_id) AS doi,
             regexp_extract(lower(resource.primary.URL), 'muse[.]jhu[.]edu/(pub/[0-9]+/)?((article|book)/[0-9]+)([/?#%].*)?$', 2) AS page
      FROM openalex.crossref.crossref_deduplicated
      WHERE lower(resource.primary.URL) LIKE '%muse.jhu.edu/%'
    )
    WHERE page <> ''
    GROUP BY page
    HAVING count(DISTINCT doi) = 1
  )
  SELECT pr.provenance, pr.native_id_namespace, pr.native_id, cr.doi
  FROM pr JOIN cr ON cr.page = pr.page
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.doi = g.doi, t.doi_clean = regexp_replace(g.doi, '[^a-zA-Z0-9\./-]', '')
;
-- oxjob #1161 (step 4b): a pending repository record whose DOI field names ANOTHER item binds and registers without it: its DOI's
-- Crossref / DataCite record has a different title (both Latin-script normalized titles, similarity < 0.5, neither containing
-- the other), both list authors and no name word (3+ letters; containment for 4+) is shared, and either the two records share a
-- language or the repository record is 2+ years newer (a thesis citing an older work). Its doi / doi_clean become NULL, so it
-- neither binds by that DOI nor mints a work carrying it (the location matcher, the title key or its other ids decide); the DOI
-- stays in doi_withheld for the night. Bylines that name a collaboration or consortium and Lirias 'DO NOT RECLAIM' placeholder
-- titles are left alone (the same item). Dry run on nights 2026-11-23..27 (first-sight repository records with a DOI): 1,176 /
-- 869 / 121 / 114 / 26 a night, every one bound to the DOI's own work before; hand samples 18/18, 25/25, 41/41 and 15/15
-- different items (chapters and abstracts on their book's DOI, theses on works they cite). Pinned records are never re-resolved:
-- the records already bound this way need a repair. Corpus sizing and samples: oxjob 1161 work/guardb_binding_sizing_2026-11-26.md.
-- Name words are folded to ASCII first (translate + combining marks dropped: Akküçük -> akkucuk, not akk; oxjob 1161, 29 Nov:
-- unfolded, 6 same-author records were withheld on night 2026-11-28 and fragments like 'mar' / 'nez' matched across people).
-- A withheld record also loses its arXiv key unless it is an arXiv record: a repository record's arxiv comes from any arXiv URL
-- in it, a thesis's reference list included, and carried one UAN thesis back to the work it cites on night 2026-11-29.
-- oxjob #3667 (ZD 30277): a chapter on an edited book's DOI. The registry record of an edited volume lists its editors, not
-- authors, so the name test above can't judge it, and every chapter a repository deposits with the book's DOI bound to the
-- book: W4417486754 (Dykinson, 10.14679/4605, Crossref monograph with 5 editors) took 12 records of 6 chapters, one chapter's
-- byline and pages, and another chapter's PDF as the book's open copy. A record typed book-chapter whose DOI's registry record
-- is a book (book, monograph, edited-book ...) that lists no author, with a different title by the same title test, is
-- withheld too, whatever the two languages (the registry record of a book often has none). Corpus (17 Dec): 23,710 such
-- records sit on their book's work (16,076 works), 2,117 pinned since 28 Nov; random 40 of those, 40 chapters of the book
-- (oxjob 3667 work/guard_sample40_2026-12-17.tsv). Pinned records are never re-resolved: the corpus needs a split of its own.
-- oxjob #4137 (ZD 31312): the same for a paper on its proceedings volume's DOI. University of Birmingham's Pure sends the
-- CHI 2026 paper 'GazeZoom' (10.1145/3772318.3790749) with dc:identifier doi 10.1145/3772318, the whole volume's DOI (Crossref
-- proceedings, 0 authors, 0 editors); typed article, it bound to the volume, which then served the paper's 5 authors and its
-- PDF as the volume's open copy (W7153847913). A record typed article or conference-paper that lists authors, whose DOI's
-- registry record is a book (proceedings, book, edited-book, monograph) with no author and a different title by the same
-- title test, is withheld too. Dry run on night 2026-12-27's pending records: 2 (1 first-sight), both papers on their
-- volume's DOI. Authors required: a record of the volume itself typed conference-paper usually lists none (the one same-item
-- record in a random 40 of the corpus had 0 authors). Corpus (27 Dec): about 13,300 such records on about 10,000 works
-- (article 8,037, conference-paper 5,275); random 40 since 1 Nov: 36 papers or chapters of the volume, 2 prefaces, 1 with
-- a series name for its title, 1 the volume itself (0 authors). Pinned records are never re-resolved: left for oxjob #1161.
MERGE INTO __PENDING__ AS t
USING (
  WITH pr AS (
    SELECT provenance, native_id_namespace, native_id, lower(doi_clean) AS d
    FROM __PENDING__
    WHERE provenance IN ('repo', 'repo_backfill') AND doi_clean IS NOT NULL
  ),
  rec AS (
    SELECT pr.provenance, pr.native_id_namespace, pr.native_id, pr.d, l.title, l.normalized_title AS nt, l.language AS lang,
           year(l.published_date) AS yr, l.type AS typ,
           array_distinct(flatten(transform(l.authors, a -> filter(split(regexp_replace(regexp_replace(translate(
             lower(coalesce(a.name, concat_ws(' ', a.given, a.family))),
             'áàâäãåāăąǎạảấầẩẫậắằẳẵặçćčĉċďđðéèêëēėęěĕẹẻẽếềểễệğĝġģĥħíìîïīıįǐĩĭỉịĵķłľĺļŀñńňņóòôöõøōőǒŏọỏốồổỗộơớờởỡợřŕŗśšşșŝťțţŧúùûüūůűǔųũŭụủưứừửữựǖǘǚǜŵýÿŷỳỵỷỹžźżßæœþ',
             'aaaaaaaaaaaaaaaaaaaaaacccccdddeeeeeeeeeeeeeeeeegggghhiiiiiiiiiiiijklllllnnnnooooooooooooooooooooooorrrsssssttttuuuuuuuuuuuuuuuuuuuuuuuwyyyyyyyzzzsaot'),
             '\\p{M}', ''), '[^a-z ]', ' '), ' +'), x -> length(x) >= 3)))) AS names
    FROM __LOCATIONS__ l
    JOIN pr ON l.provenance = pr.provenance AND l.native_id_namespace = pr.native_id_namespace AND l.native_id = pr.native_id
    QUALIFY ROW_NUMBER() OVER (PARTITION BY l.provenance, l.native_id_namespace, l.native_id ORDER BY l.updated_date DESC) = 1
  ),
  reg AS (
    SELECT k.d, l.normalized_title AS nt, l.language AS lang, year(l.published_date) AS yr, l.type AS typ,
           CASE WHEN l.authors IS NULL THEN 0 ELSE size(l.authors) END AS n_auth,
           array_distinct(flatten(transform(l.authors, a -> filter(split(regexp_replace(regexp_replace(translate(
             lower(coalesce(a.name, concat_ws(' ', a.given, a.family))),
             'áàâäãåāăąǎạảấầẩẫậắằẳẵặçćčĉċďđðéèêëēėęěĕẹẻẽếềểễệğĝġģĥħíìîïīıįǐĩĭỉịĵķłľĺļŀñńňņóòôöõøōőǒŏọỏốồổỗộơớờởỡợřŕŗśšşșŝťțţŧúùûüūůűǔųũŭụủưứừửữựǖǘǚǜŵýÿŷỳỵỷỹžźżßæœþ',
             'aaaaaaaaaaaaaaaaaaaaaacccccdddeeeeeeeeeeeeeeeeegggghhiiiiiiiiiiiijklllllnnnnooooooooooooooooooooooorrrsssssttttuuuuuuuuuuuuuuuuuuuuuuuwyyyyyyyzzzsaot'),
             '\\p{M}', ''), '[^a-z ]', ' '), ' +'), x -> length(x) >= 3)))) AS names
    FROM __LOCATIONS__ l
    JOIN (SELECT DISTINCT d FROM pr) k ON lower(regexp_replace(l.merge_key.doi, '[^a-zA-Z0-9\./-]', '')) = k.d
    WHERE l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
    QUALIFY ROW_NUMBER() OVER (PARTITION BY k.d ORDER BY l.provenance, l.updated_date DESC) = 1
  )
  SELECT rec.provenance, rec.native_id_namespace, rec.native_id
  FROM rec JOIN reg ON reg.d = rec.d
  WHERE rec.nt RLIKE '^[a-z0-9]+$' AND reg.nt RLIKE '^[a-z0-9]+$' AND rec.nt <> reg.nt
    AND instr(rec.nt, reg.nt) = 0 AND instr(reg.nt, rec.nt) = 0
    AND 1.0 - levenshtein(left(rec.nt, 200), left(reg.nt, 200)) / greatest(length(left(rec.nt, 200)), length(left(reg.nt, 200))) < 0.5
    AND (
      ((rec.lang = reg.lang OR rec.yr >= reg.yr + 2)
       AND coalesce(size(rec.names), 0) > 0 AND coalesce(size(reg.names), 0) > 0
       AND NOT exists(rec.names, x -> exists(reg.names, y -> x = y OR (length(x) >= 4 AND length(y) >= 4 AND (instr(x, y) > 0 OR instr(y, x) > 0)))))
      -- oxjob #3667: a chapter on the DOI of a book whose registry record names no author (an edited volume)
      OR (rec.typ = 'book-chapter' AND reg.typ = 'book' AND reg.n_auth = 0)
      -- oxjob #4137: a paper with a byline of its own on the DOI of a proceedings volume or book that names no author
      OR (rec.typ IN ('article', 'conference-paper') AND coalesce(size(rec.names), 0) > 0
          AND reg.typ = 'book' AND reg.n_auth = 0)
    )
    AND NOT exists(concat(coalesce(rec.names, array()), coalesce(reg.names, array())), x -> x RLIKE '^(collaborat|consorti)')
    AND coalesce(lower(rec.title), '') NOT LIKE 'do not reclaim%'
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.doi_withheld = t.doi, t.doi = NULL, t.doi_clean = NULL,
  t.arxiv = CASE WHEN lower(t.native_id) LIKE 'oai:arxiv.org:%' THEN t.arxiv END
;
-- oxjob #2169 (step S3): a pending PubMed retraction, erratum or expression of concern (its PMID declares itself about another
-- PMID: notice_link_pairs) whose DOI is the DOI PubMed gives the record it is about binds and registers without that DOI, as
-- #1161's records do. PubMed's ArticleIdList lists the article's DOI on some notices (21818715, the retraction of 10930202,
-- carries 10.1007/BF03018995; its ELocationID has the notice's own 10.1007/s12630-011-9533-3), so the DOI tier put the notice
-- on the article and the notice veto below let it stay (its own DOI is the article's). Without the DOI it binds by PMID, or
-- mints a work of its own; CreateWorksBase takes no DOI from a non-Crossref record whose DOI is registered on another work.
-- Comments are left alone: a NEJM letter and its reply share one correspondence DOI (10.1056/nejmc...), one item. Dry run,
-- 1 Dec: 74 PubMed notices carry their article's DOI, 11 of them pinned to the article's work (SplitNotices unpins those);
-- night 2026-12-01 had 0 such records among its 3,873 pending PubMed records.
MERGE INTO __PENDING__ AS t
USING (
  WITH tgt_doi AS (
    SELECT DISTINCT merge_key.pmid AS pmid, lower(regexp_replace(merge_key.doi, '[^a-zA-Z0-9\./-]', '')) AS d
    FROM __LOCATIONS__
    WHERE provenance = 'pubmed' AND NULLIF(merge_key.doi, '') IS NOT NULL
      AND merge_key.pmid IN (SELECT target_id FROM openalex.works.notice_link_pairs
                             WHERE notice_ns = 'pmid' AND notice_type <> 'commenton')
  )
  SELECT DISTINCT p.provenance, p.native_id_namespace, p.native_id
  FROM __PENDING__ p
  JOIN openalex.works.notice_link_pairs n ON n.notice_ns = 'pmid' AND n.notice_id = p.pmid AND n.notice_type <> 'commenton'
  JOIN tgt_doi a ON a.pmid = n.target_id AND a.d = lower(p.doi_clean)
  WHERE p.provenance = 'pubmed' AND p.doi_clean IS NOT NULL
  UNION
  -- oxjob #2169 (step S3b, 2026-12-13, ZD 27377): the same when PubMed gives the record it is about no DOI, but the notice
  -- record is that article's own page re-indexed under a notice title: same volume, issue and first page as the article's
  -- PubMed record, and a DOI that Crossref names only as a retracted or corrected article (the target of a notice pair,
  -- the notice of none). JPEN 28052743, 'Retraction: The Influence of Early Supplementation ...', 30(3):222, carries
  -- 10.1177/0148607106030003222, the 2006 article 16639069's DOI (retitled by the publisher; its 2012 retraction is
  -- 10.1177/0148607112450696 / PubMed 22715106), so the DOI tier would put it on the work of the article's DOI. Dry run 13 Dec:
  -- over every PubMed record this branch matches 4, 3 of them already matched above; night 2026-12-13's 7,179 pending PubMed
  -- records: 0. A notice whose DOI Crossref also names as a notice (its own, corrected later) is left alone.
  SELECT p.provenance, p.native_id_namespace, p.native_id
  FROM __PENDING__ p
  JOIN openalex.works.notice_link_pairs n ON n.notice_ns = 'pmid' AND n.notice_id = p.pmid AND n.notice_type <> 'commenton'
  JOIN openalex.works.notice_link_pairs ct ON ct.notice_ns = 'doi' AND ct.target_id = lower(p.doi_clean)
  JOIN __LOCATIONS__ nl
    ON nl.provenance = p.provenance AND nl.native_id_namespace = p.native_id_namespace AND nl.native_id = p.native_id
  JOIN __LOCATIONS__ tl ON tl.provenance = 'pubmed' AND tl.merge_key.pmid = n.target_id
  LEFT ANTI JOIN openalex.works.notice_link_pairs cn ON cn.notice_ns = 'doi' AND cn.notice_id = lower(p.doi_clean)
  WHERE p.provenance = 'pubmed' AND p.doi_clean IS NOT NULL
    AND NULLIF(nl.first_page, '') IS NOT NULL AND nl.first_page = tl.first_page
    AND nl.volume <=> tl.volume AND nl.issue <=> tl.issue
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.doi_withheld = t.doi, t.doi = NULL, t.doi_clean = NULL
;
-- oxjob #1161 (Guard O): a DOI that one repository endpoint sends tonight on records of 3+ different titles by 3+ different
-- first-author surnames names none of them: a batch stamped with one DOI. OAPEN wrote the last book's DOI
-- (10.61061/ISBN_9783689523312, registered with neither Crossref nor DataCite) on its 2 Dec batch of Cuvillier books and DOAB
-- copied them on 3 Dec: the DOI tier bound 486 records (243 books) to W7161112728; OJS journals send an issue's DOI
-- (10.26858/jtechlp.v4i3) on each of its articles, which minted as one work. Step 4b cannot judge these: the DOI has no
-- Crossref / DataCite record, or only one 4b can't compare with (no Latin-script title, no authors: a title-less
-- journal-issue deposit). Those records bind and register without the DOI (doi_withheld keeps it for the night); the location
-- matcher, the title key or their other ids decide. A repository record's Crossref Funder Registry DOI (10.13039/, a funder's
-- id, never a work's; CreateLocationsMapped already keeps it off display, oxjob #1654) is withheld the same way. Only records
-- that can mint without the DOI (a PMID, an arXiv id or a usable title key) are withheld; the rest keep it, so they don't
-- park and come back with it the next night. Copies of one item from one endpoint share a first author and form no group;
-- a DOI 4b can judge is 4b's. The works these records land on still show the DOI from their own record when no registry
-- record places it elsewhere (CreateWorksBase).
-- oxjob #3896 (ZD 30851): a repository record's DOI on the DOI Foundation's own prefix (10.1000/: the DOI Handbook and the
-- Foundation's other documents, or a placeholder such as 10.1000/xyz123) is withheld as a Funder Registry DOI is, and
-- CreateLocationsMapped keeps it off display too. Night 2026-12-23 bound a Warsaw University record carrying 10.1000/187 to
-- W4294899016, a DOAJ spreadsheet article with the same DOI. W4393024357 holds 7 different items pooled on 10.1000/182.
-- Dry run of this cell, night 2026-12-06 (oxjob 1161 work/guardo_dryrun_2026-12-06.md): 619 records, 101 DOIs; 239 on 29 DOIs
-- in neither registry (145 had pooled on 24 works), 380 on 72 DOIs whose Crossref record 4b can't judge (abstract supplements
-- and books, all 380 bound to the supplement's or book's work); hand reads 25/25 groups and 20/20 abstracts different items.
MERGE INTO __PENDING__ AS t
USING (
  WITH pr AS (
    SELECT provenance, native_id_namespace, native_id, lower(doi_clean) AS d,
           (pmid IS NOT NULL OR arxiv IS NOT NULL OR (length(title_author) > 20 AND NOT bad_title)) AS can_mint
    FROM __PENDING__
    WHERE provenance IN ('repo', 'repo_backfill') AND doi_clean IS NOT NULL
  ),
  rec AS (
    SELECT pr.provenance, pr.native_id_namespace, pr.native_id, pr.d, pr.can_mint, l.endpoint_id, l.normalized_title AS nt,
           NULLIF(get(split(get(split(l.merge_key.title_author, '_'), 1), ';'), 0), '') AS surname
    FROM __LOCATIONS__ l
    JOIN pr ON l.provenance = pr.provenance AND l.native_id_namespace = pr.native_id_namespace AND l.native_id = pr.native_id
    QUALIFY ROW_NUMBER() OVER (PARTITION BY l.provenance, l.native_id_namespace, l.native_id ORDER BY l.updated_date DESC) = 1
  ),
  batch AS (
    SELECT endpoint_id, d FROM rec
    WHERE endpoint_id IS NOT NULL AND d NOT LIKE '10.13039/%' AND d NOT LIKE '10.1000/%'
    GROUP BY endpoint_id, d
    HAVING count(DISTINCT nt) >= 3 AND count(DISTINCT surname) >= 3
  ),
  -- the registration record step 4b compares with (its row choice), when 4b can judge it
  reg AS (
    SELECT d FROM (
      SELECT lower(regexp_replace(l.merge_key.doi, '[^a-zA-Z0-9\./-]', '')) AS d, l.normalized_title AS nt, l.authors
      FROM __LOCATIONS__ l
      WHERE l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
        AND lower(regexp_replace(l.merge_key.doi, '[^a-zA-Z0-9\./-]', '')) IN (SELECT d FROM batch)
      QUALIFY ROW_NUMBER() OVER (PARTITION BY lower(regexp_replace(l.merge_key.doi, '[^a-zA-Z0-9\./-]', ''))
                                 ORDER BY l.provenance, l.updated_date DESC) = 1
    ) WHERE nt RLIKE '^[a-z0-9]+$' AND coalesce(size(authors), 0) > 0
  )
  SELECT rec.provenance, rec.native_id_namespace, rec.native_id
  FROM rec
  LEFT SEMI JOIN batch b ON b.endpoint_id = rec.endpoint_id AND b.d = rec.d
  LEFT ANTI JOIN reg ON reg.d = rec.d
  WHERE rec.can_mint
  UNION
  SELECT provenance, native_id_namespace, native_id FROM pr WHERE (d LIKE '10.13039/%' OR d LIKE '10.1000/%') AND can_mint
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.doi_withheld = t.doi, t.doi = NULL, t.doi_clean = NULL
;
-- The first-pass answer. `established_conflict` marks strong-tier disagreement between existing works (the bridge class);
-- `routing_key_unseen` marks records whose strongest key is new to the map (resolved ones become alias rows in AssignWorkIds).
-- Guards on the title tier: title_author length > 20, <= 3 distinct ids per key, no PRIMARY-id conflict (oxjob #880 § 8).
CREATE OR REPLACE TABLE __VERDICTS__
CLUSTER BY (provenance, native_id_namespace, native_id)
AS
WITH __LOOKUPS__,
-- the winner a re-pinned record's old work was merged into (followed through later merges), while it holds a pin
merged_winner AS (
  WITH m AS (SELECT loser_work_id, max_by(winner_work_id, merged_at) AS w FROM __MERGED__ GROUP BY loser_work_id),
  o AS (SELECT DISTINCT old_work_id FROM __PENDING__ WHERE old_work_id IS NOT NULL),
  f AS (
    SELECT o.old_work_id, COALESCE(m5.w, m4.w, m3.w, m2.w, m1.w) AS w
    FROM o JOIN m m1 ON m1.loser_work_id = o.old_work_id
    LEFT JOIN m m2 ON m2.loser_work_id = m1.w
    LEFT JOIN m m3 ON m3.loser_work_id = m2.w
    LEFT JOIN m m4 ON m4.loser_work_id = m3.w
    LEFT JOIN m m5 ON m5.loser_work_id = m4.w
  )
  SELECT f.old_work_id AS k, f.w AS v FROM f LEFT SEMI JOIN __REG__ r ON r.work_id = f.w
),
-- oxjob #2631 (Casey 30 Nov 2026: exact NCID binding): a NACSIS-CAT record joins the work that holds the MAG record whose
-- CiNii Books URL carries the same NCID (openalex.works.cinii_books_ncid_mag, MAG being frozen), only when exactly one
-- registered work holds such a MAG record. An NCID on two works resolves nothing here and goes to the location matcher.
map_ncid_lookup AS (
  SELECT c.ncid AS k, MIN(r.work_id) AS v
  FROM openalex.works.cinii_books_ncid_mag c
  JOIN __REG__ r ON r.provenance = 'mag' AND r.native_id = c.mag_native_id
  WHERE r.work_id IS NOT NULL AND c.ncid IN (SELECT ncid FROM __PENDING__ WHERE ncid IS NOT NULL)
  GROUP BY c.ncid
  HAVING COUNT(DISTINCT r.work_id) = 1
),
-- oxjob #2571 (Casey 21 Dec 2026): an ERIC record joins the work that holds the MAG record whose ERIC URL carries the same
-- ERIC id (openalex.works.eric_id_mag), only when exactly one registered work holds such a MAG record. It never mints (see
-- `mintable` below): an id that resolves nothing here stays unbound.
map_eric_lookup AS (
  SELECT c.eric_id AS k, MIN(r.work_id) AS v
  FROM openalex.works.eric_id_mag c
  JOIN __REG__ r ON r.provenance = 'mag' AND r.native_id = c.mag_native_id
  WHERE r.work_id IS NOT NULL AND c.eric_id IN (SELECT eric_id FROM __PENDING__ WHERE eric_id IS NOT NULL)
  GROUP BY c.eric_id
  HAVING COUNT(DISTINCT r.work_id) = 1
),
pmh_mapping AS (
  SELECT LOWER(pmh_id) AS pmh_id, MIN(work_id) AS legacy_work_id
  FROM openalex.works_poc.work_id_to_pmh_id_final
  GROUP BY LOWER(pmh_id)
),
rs AS (
  SELECT pd.provenance, pd.native_id_namespace, pd.native_id, pd.is_retry, pd.first_sight, mw.v AS mwv,
         pd.doi, pd.doi_clean, pd.pmid, pd.arxiv, pd.title_author,
         pd.mag_id, pd.bad_title, pd.has_version_doi_clean, pd.version_of_doi_clean,
         pd.preprint_link_dois, pd.preprint_link_is_pre,
         d.v AS dv, p.v AS pv, a.v AS av,
         -- oxjob #1672: a same-registrant declaration (Zenodo / InvenioRDM concept, Figshare `.vN`) binds on the declaration
         -- alone; a cross-registrant one (author-entered, e.g. preprint -> article) keeps the title gate
         CASE WHEN SPLIT_PART(pd.doi_clean, '/', 1) = SPLIT_PART(pd.version_of_doi_clean, '/', 1)
              THEN vo.v
              WHEN LENGTH(pd.title_author) > 20 AND NOT pd.bad_title AND ARRAY_CONTAINS(vo.doi_row_keys, pd.title_author)
              THEN vo.v END AS vv,
         CASE WHEN SPLIT_PART(pd.doi_clean, '/', 1) = SPLIT_PART(pd.has_version_doi_clean, '/', 1)
              THEN hv.v
              WHEN LENGTH(pd.title_author) > 20 AND NOT pd.bad_title AND ARRAY_CONTAINS(hv.doi_row_keys, pd.title_author)
              THEN hv.v END AS hvv,
         pl.v AS plv,
         nl.v AS nv, -- oxjob #2631
         el.v AS ev, -- oxjob #2571
         -- oxjob #880 § 8: the title tier must not bind a record whose PRIMARY-registered id conflicts with one of the same
         -- class already on the work (crossref onto a crossref work, datacite onto a datacite work)
         CASE WHEN LENGTH(pd.title_author) > 20 AND NOT pd.bad_title AND ta.n_ids <= 3
                   AND NOT (pd.doi IS NOT NULL AND d.v IS NULL
            AND ((pd.provenance = 'crossref' AND COALESCE(wp.has_crossref, FALSE))
              OR (pd.provenance = 'datacite' AND COALESCE(wp.has_datacite, FALSE))))
              THEN ta.v END AS tav,
         (ta.v IS NOT NULL AND pd.doi IS NOT NULL AND d.v IS NULL
            AND ((pd.provenance = 'crossref' AND COALESCE(wp.has_crossref, FALSE))
              OR (pd.provenance = 'datacite' AND COALESCE(wp.has_datacite, FALSE)))) AS title_doi_conflict,
         (ta.k IS NOT NULL AND ta.n_ids > 3) AS ta_blocked,
         SIZE(ARRAY_DISTINCT(FILTER(ARRAY(d.v, p.v, a.v), x -> x IS NOT NULL))) > 1
           AS established_conflict
  FROM __PENDING__ pd
  LEFT JOIN map_doi_lookup d   ON pd.doi_clean = d.k
  LEFT JOIN map_pmid_lookup p  ON pd.pmid = p.k
  LEFT JOIN map_arxiv_lookup a ON pd.arxiv = a.k
  LEFT JOIN map_ta_lookup ta   ON pd.title_author = ta.k
  LEFT JOIN map_ta_work_prov wp ON wp.k = ta.v
  LEFT JOIN map_version_of_lookup vo ON pd.version_of_doi_clean = vo.k
  LEFT JOIN map_has_version_lookup hv ON pd.has_version_doi_clean = hv.k
  LEFT JOIN map_preprint_lookup pl ON pd.preprint_link_dois = pl.k
  LEFT JOIN merged_winner mw ON pd.old_work_id = mw.k
  LEFT JOIN map_ncid_lookup nl ON pd.ncid = nl.k -- oxjob #2631
  LEFT JOIN map_eric_lookup el ON pd.eric_id = el.k -- oxjob #2571
),
scored AS (
  SELECT rs.*,
         COALESCE(rs.dv, rs.pv, rs.av, rs.vv, rs.hvv, rs.plv, rs.mwv, rs.nv, rs.ev) AS resolved_id,
         CASE WHEN rs.dv IS NOT NULL THEN 'doi'
              WHEN rs.pv IS NOT NULL THEN 'pmid'
              WHEN rs.av IS NOT NULL THEN 'arxiv'
              WHEN rs.vv IS NOT NULL THEN 'version_of'
              WHEN rs.hvv IS NOT NULL THEN 'has_version'
              WHEN rs.plv IS NOT NULL THEN 'crossref_preprint'
              WHEN rs.mwv IS NOT NULL THEN 'merged_winner'
              WHEN rs.nv IS NOT NULL THEN 'ncid'
              WHEN rs.ev IS NOT NULL THEN 'eric' END AS resolved_source,
         (rs.doi IS NOT NULL OR rs.pmid IS NOT NULL OR rs.arxiv IS NOT NULL
          OR (LENGTH(rs.title_author) > 20 AND NOT rs.bad_title AND NOT COALESCE(rs.ta_blocked, FALSE)))
           AND NOT (rs.provenance = 'repo' AND rs.native_id_namespace = 'eric') -- oxjob #2571: ERIC records bind, never mint
           AS mintable,
         CASE WHEN rs.doi IS NOT NULL THEN rs.dv IS NULL
              WHEN rs.pmid IS NOT NULL THEN rs.pv IS NULL
              WHEN rs.arxiv IS NOT NULL THEN rs.av IS NULL
              WHEN rs.title_author IS NOT NULL THEN rs.tav IS NULL
              ELSE FALSE END AS routing_key_unseen
  FROM rs
),
fin AS (
SELECT s.provenance, s.native_id_namespace, s.native_id, s.is_retry, s.first_sight,
       s.doi, s.doi_clean, s.pmid, s.arxiv, s.title_author, s.bad_title, s.has_version_doi_clean, s.version_of_doi_clean,
       s.preprint_link_dois, s.preprint_link_is_pre,
       s.established_conflict, s.title_doi_conflict, s.mintable, s.routing_key_unseen,
       s.tav AS title_pick,
       CASE
         WHEN s.resolved_id IS NOT NULL THEN s.resolved_id
         -- oxjob #1256: a merged-away legacy id adopts its winner; a ledgered dead id is not adoptable (mint instead)
         WHEN s.mintable AND s.provenance = 'mag' AND s.mag_id IS NOT NULL
              THEN CASE WHEN rm.k IS NULL THEN s.mag_id ELSE rm.v END
         WHEN s.mintable AND s.provenance IN ('repo', 'repo_backfill')
              AND pm.legacy_work_id IS NOT NULL
              THEN CASE WHEN rp.k IS NULL THEN pm.legacy_work_id ELSE rp.v END
       END AS work_id,
       CASE
         WHEN s.resolved_id IS NOT NULL THEN s.resolved_source
         WHEN s.mintable AND s.provenance = 'mag' AND s.mag_id IS NOT NULL AND (rm.k IS NULL OR rm.v IS NOT NULL) THEN 'mag_legacy'
         WHEN s.mintable AND s.provenance IN ('repo', 'repo_backfill')
              AND pm.legacy_work_id IS NOT NULL AND (rp.k IS NULL OR rp.v IS NOT NULL) THEN 'pmh_legacy'
       END AS work_id_source,
       FALSE AS decided_by_model,
       CAST(NULL AS BOOLEAN) AS converged_alias,
       CAST(NULL AS TIMESTAMP) AS run_ts
FROM scored s
LEFT JOIN legacy_id_redirect rm ON rm.k = s.mag_id AND s.provenance = 'mag'
LEFT JOIN pmh_mapping pm
  ON s.provenance IN ('repo', 'repo_backfill') AND LOWER(s.native_id) = pm.pmh_id
LEFT JOIN legacy_id_redirect rp ON rp.k = pm.legacy_work_id AND s.provenance IN ('repo', 'repo_backfill')
),
-- oxjob #2169: the records each answer would make a notice of the work it lands on (that work holds, by the map, a record the
-- notice declares itself about). They get no answer here: a first sight goes to the location matcher (which applies the same
-- rule), a re-pinned record mints or joins the notice's own work. A record whose own DOI or PMID the map already gives to that
-- work keeps its answer: a vetoed record mints on its keys, and a second work for keys the map holds would split them (e.g. a
-- PubMed comment carrying the commented article's DOI; a PubMed retraction, erratum or EoC carrying it lost that DOI above).
-- A correction job removes such map rows before unpinning (SplitNotices).
nt AS (
  SELECT f.provenance, f.native_id_namespace, f.native_id, f.work_id, f.doi_clean, f.pmid, n.target_ns, n.target_id
  FROM fin f JOIN openalex.works.notice_link_pairs n ON n.notice_ns = 'doi' AND n.notice_id = f.doi_clean
  WHERE f.work_id IS NOT NULL
  UNION
  SELECT f.provenance, f.native_id_namespace, f.native_id, f.work_id, f.doi_clean, f.pmid, n.target_ns, n.target_id
  FROM fin f JOIN openalex.works.notice_link_pairs n ON n.notice_ns = 'pmid' AND n.notice_id = f.pmid
  WHERE f.work_id IS NOT NULL
),
-- the works holding the target: by the map, or by a pinned record that carries its DOI / PMID (a repository work holding a
-- copy of the article is one too: on 2026-11-11 the map alone missed 154 notice copies the PMH crosswalk put back)
target_works AS (
  SELECT 'doi' AS ns, regexp_replace(m.doi, '[^a-zA-Z0-9\./-]', '') AS k, m.id
  FROM __MAP__ m
  LEFT SEMI JOIN (SELECT DISTINCT target_id FROM nt WHERE target_ns = 'doi') t
    ON regexp_replace(m.doi, '[^a-zA-Z0-9\./-]', '') = t.target_id
  UNION
  SELECT 'pmid', m.pmid, m.id
  FROM __MAP__ m
  LEFT SEMI JOIN (SELECT DISTINCT target_id FROM nt WHERE target_ns = 'pmid') t ON m.pmid = t.target_id
  UNION
  SELECT l.ns, l.k, r.work_id
  FROM (
    SELECT provenance, native_id_namespace, native_id, 'doi' AS ns,
           regexp_replace(merge_key.doi, '[^a-zA-Z0-9\./-]', '') AS k
    FROM __LOCATIONS__
    LEFT SEMI JOIN (SELECT DISTINCT target_id FROM nt WHERE target_ns = 'doi') t
      ON regexp_replace(merge_key.doi, '[^a-zA-Z0-9\./-]', '') = t.target_id
    UNION
    SELECT provenance, native_id_namespace, native_id, 'pmid', merge_key.pmid
    FROM __LOCATIONS__
    LEFT SEMI JOIN (SELECT DISTINCT target_id FROM nt WHERE target_ns = 'pmid') t ON merge_key.pmid = t.target_id
  ) l
  JOIN __REG__ r
    ON r.provenance = l.provenance AND r.native_id_namespace = l.native_id_namespace AND r.native_id = l.native_id
  WHERE r.work_id IS NOT NULL
),
hit AS (
  SELECT DISTINCT nt.provenance, nt.native_id_namespace, nt.native_id, nt.work_id, nt.doi_clean, nt.pmid
  FROM nt JOIN target_works tw ON tw.ns = nt.target_ns AND tw.k = nt.target_id AND tw.id = nt.work_id
),
own_keys AS (
  SELECT DISTINCT h.provenance, h.native_id_namespace, h.native_id
  FROM hit h
  JOIN (SELECT m.id, regexp_replace(m.doi, '[^a-zA-Z0-9\./-]', '') AS doi_clean, m.pmid
        FROM __MAP__ m LEFT SEMI JOIN (SELECT DISTINCT work_id FROM hit) w ON m.id = w.work_id) m
    ON m.id = h.work_id AND (m.doi_clean = h.doi_clean OR m.pmid = h.pmid)
),
notice_veto AS (
  SELECT h.provenance, h.native_id_namespace, h.native_id
  FROM hit h
  LEFT ANTI JOIN own_keys o
    ON o.provenance = h.provenance AND o.native_id_namespace = h.native_id_namespace AND o.native_id = h.native_id
)
SELECT fin.* EXCEPT (work_id, work_id_source, decided_by_model, converged_alias, run_ts),
       CASE WHEN v.native_id IS NULL THEN fin.work_id END AS work_id,
       CASE WHEN v.native_id IS NULL THEN fin.work_id_source END AS work_id_source,
       fin.decided_by_model, fin.converged_alias, fin.run_ts
FROM fin
LEFT JOIN notice_veto v
  ON v.provenance = fin.provenance AND v.native_id_namespace = fin.native_id_namespace AND v.native_id = fin.native_id
;
-- oxjob #1161 (Guard A, ZD 7339): issues of a serial share their series title and name no author, so their title key was the
-- series title alone, and every issue first seen in one night minted ONE work (the title-tier mint in assign_work_ids takes one
-- row per key and its second pass binds the rest to it): 698 issues of the newspaper 'Igazsag' on W7236949644 (night
-- 2026-11-20), 197 of 'El Bien publico' on W7233682616. Among tonight's repository records still without a work whose key has
-- no author part, that carry no DOI / PMID / arXiv id and have a full publication date (a bare year is stored as YYYY-01-01
-- and is left alone), a key that one repository endpoint sends with three or more such dates is a serial's: each of its dated
-- records (from any endpoint) carries `<title key>@<yyyy-MM-dd>` into assign_work_ids, so issues of different dates mint apart,
-- copies of one issue (same title, same date) still mint together, and the dated key is the one that enters work_id_map. A key
-- seen with one or two dates (a single record; one item's copies with a year-only and a full date; one article posted twice a
-- fortnight apart, e.g. La Tunisie Medicale OJS 3094 / 3098) is untouched. The title tier pools only within a
-- night (it never binds through rows that predate the run), so tonight's records are the whole group. Set after the first
-- pass, so `title_pick`, `mintable` and the location matcher's inputs are what the plain key gave (the pick binds same-item
-- copies, e.g. SciELO records of an article). Only keys the title tier could use (> 20 characters) change; a nightly retry
-- binds by identifier only and is left alone. Dry run on nights 2026-11-15..12-01 (oxjob 1161
-- work/guarda_code_dryrun_2026-12-01.md): 130 pooled works (2,418 records) would have minted as about 2,100 (newspaper and
-- magazine issues, report series, herbarium specimens).
MERGE INTO __VERDICTS__ AS t
USING (
  WITH c AS (
    SELECT v.provenance, v.native_id_namespace, v.native_id, v.title_author, l.endpoint_id,
           date_format(l.published_date, 'yyyy-MM-dd') AS d
    FROM __VERDICTS__ v
    JOIN __LOCATIONS__ l
      ON l.provenance = v.provenance AND l.native_id_namespace = v.native_id_namespace AND l.native_id = v.native_id
    WHERE v.provenance IN ('repo', 'repo_backfill') AND v.native_id_namespace <> 'ncid' AND NOT v.is_retry AND v.work_id IS NULL
      AND v.title_author IS NOT NULL AND instr(v.title_author, '_') = 0 AND instr(v.title_author, '@') = 0
      AND length(v.title_author) > 20 AND v.doi IS NULL AND v.pmid IS NULL AND v.arxiv IS NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY l.provenance, l.native_id_namespace, l.native_id ORDER BY l.updated_date DESC) = 1
  ),
  f AS (SELECT * FROM c WHERE d IS NOT NULL AND substr(d, 6) <> '01-01'),
  serial AS (SELECT title_author FROM f GROUP BY title_author, endpoint_id HAVING count(DISTINCT d) >= 3)
  SELECT f.provenance, f.native_id_namespace, f.native_id, f.d
  FROM f LEFT SEMI JOIN serial s ON s.title_author = f.title_author
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.title_author = concat(t.title_author, '@', g.d)
;
-- the same key in __PENDING__: assign_work_ids' second pass looks tonight's title rows up by __PENDING__'s keys
MERGE INTO __PENDING__ AS t
USING (
  SELECT provenance, native_id_namespace, native_id, title_author FROM __VERDICTS__
  WHERE provenance IN ('repo', 'repo_backfill') AND NOT is_retry AND work_id IS NULL AND instr(title_author, '@') > 0
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED AND t.title_author <> g.title_author THEN UPDATE SET t.title_author = g.title_author
;
-- oxjob #2938 (Guard Z): zbMATH Open's backfill sends records that share a title and first author but are different
-- publications: the same note in two journals or years, a book's editions, a Russian original and its translation, two parts of
-- a serial article. The title tier pooled every same-night zbMATH record with one key into ONE new work: on night 2026-12-08
-- 18,634 new works took 2+ zbMATH records, and 8 of 30 read were different publications (the other 21 were zbMATH's own double
-- records of one paper, mostly a JFM and a Zbl record of a 1931-42 paper, which print the same first page). So where zbMATH
-- records still without a work (no DOI / PMID / arXiv id, not a retry) share a title key tonight AND disagree on first page (no
-- first page: year; neither: the record's own id), each carries `<title key>@zb<p first page | y year | id native id>` into
-- assign_work_ids: double records of one paper still mint together; other publications mint apart. A pool whose records all
-- agree stays plain, as does every key no other zbMATH record shares tonight, so their aliases in work_id_map and later title
-- picks are unchanged. Replay on night 2026-12-08: 15,870 records re-keyed (of 547,084 that qualify), 5,791 of the 18,634
-- pools split; of the 30 read, 7 of the 8 wrong pools split and 1 of the 21 right ones (a twin with a first page beside one
-- without). routing_key_unseen keeps the plain key's value, so a re-keyed record births an alias or suppresses a title mint
-- exactly when its plain key would have. Only namespace zbmath changes; keys the title tier can't use (<= 20 characters) are
-- left alone, as in Guard A. Set after the first pass, like Guard A, so title_pick and the matcher's inputs keep the plain key.
-- v4 (oxjob #2938, 2026-12-09): the first page comes from zbMATH's own citation first (book parts and older records print their
-- pages only there; on a "translation from" record the structured first page is the original's). Venue, volume and a
-- translation mark were tried in the key and dropped: on 20 read v4 splits only 8 were different publications (spelling
-- variants of one journal, a translation record with and without its note). On night 12-09's 30 read pools the citation
-- page splits the two papers at 243-248 / 249-253 of one proceedings and the two-venue pairs.
MERGE INTO __VERDICTS__ AS t
USING (
  WITH c AS (
    SELECT v.provenance, v.native_id_namespace, v.native_id, v.title_author, year(l.published_date) AS yr,
           -- v4 (2026-12-09): the record's own publication from its zbMATH citation (zb_source with any "; translation from /
           -- in ..." and "(to appear)" cut): first page of its "a-b (year)" range, the venue (letters before the first digit,
           -- accents folded, hashed) and the first number after it (volume or year; venue and number not for books, whose
           -- imprint strings vary between double records and whose first number is an ISBN) and whether the record
           -- is itself a translation; the structured first page only where the citation prints none (on a "translation from"
           -- record the structured fields carry the original's pages)
           lower(coalesce(z.zb_source, '')) LIKE '%translation from%' AS transl,
           coalesce(z.raw_native_type = 'book', false) AS is_book,
           substr(md5(nullif(regexp_replace(translate(lower(regexp_extract(z.h, '^([^0-9]*)', 1)),
             'áàâäãåéèêëíìîïóòôöõúùûüçñşţșțčšžřěůýłńśźżőű', 'aaaaaaeeeeiiiiooooouuuucnststcszreuylnszzou'), '[^a-z]', ''), '')), 1, 16) AS venue,
           nullif(regexp_extract(z.h, '^[^0-9]*(\\d+)', 1), '') AS vol,
           coalesce(CAST(try_cast(nullif(regexp_extract(z.h, ', (\\d{1,6})-\\d{1,6} \\(', 1), '') AS BIGINT) AS STRING),
                    -- first page as printed, case- and leading-zero-folded; '0' and punctuation-only placeholders count as none
                    CASE WHEN regexp_replace(lower(trim(l.first_page)), '^0+', '') RLIKE '[a-z0-9]'
                         THEN regexp_replace(lower(trim(l.first_page)), '^0+', '') END) AS fp
    FROM __VERDICTS__ v
    JOIN __LOCATIONS__ l
      ON l.provenance = v.provenance AND l.native_id_namespace = v.native_id_namespace AND l.native_id = v.native_id
    LEFT JOIN (SELECT native_id, zb_source, raw_native_type,
                      regexp_replace(regexp_replace(zb_source, '(?i);\\s*translation (from|in)\\b.*$', ''),
                                     '(?i)\\(?(to appear|in press)\\)?', '') AS h
               FROM openalex.repo.zbmath_parsed) z ON z.native_id = v.native_id
    WHERE v.provenance IN ('repo', 'repo_backfill') AND v.native_id_namespace = 'zbmath' AND NOT v.is_retry
      AND v.work_id IS NULL AND v.title_author IS NOT NULL AND instr(v.title_author, '@') = 0
      AND length(v.title_author) > 20 AND v.doi IS NULL AND v.pmid IS NULL AND v.arxiv IS NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY l.provenance, l.native_id_namespace, l.native_id
                               ORDER BY l.updated_date DESC, l.first_page DESC NULLS LAST,
                                        l.published_date DESC NULLS LAST) = 1
  ),
  s AS (
    SELECT c.*, coalesce(concat('p', fp), concat('y', CAST(yr AS STRING)), concat('id', native_id))
                AS sfx
    FROM c
  ),
  k AS (
    SELECT s.*, min(sfx) OVER (PARTITION BY title_author) AS min_sfx, max(sfx) OVER (PARTITION BY title_author) AS max_sfx
    FROM s
  )
  SELECT provenance, native_id_namespace, native_id, concat(title_author, '@zb', sfx) AS title_author
  FROM k WHERE min_sfx <> max_sfx
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED THEN UPDATE SET t.title_author = g.title_author
;
MERGE INTO __PENDING__ AS t
USING (
  SELECT provenance, native_id_namespace, native_id, title_author FROM __VERDICTS__
  WHERE provenance IN ('repo', 'repo_backfill') AND native_id_namespace = 'zbmath' AND NOT is_retry AND work_id IS NULL
    AND instr(title_author, '@zb') > 0
) AS g
ON t.provenance = g.provenance AND t.native_id_namespace = g.native_id_namespace AND t.native_id = g.native_id
WHEN MATCHED AND NOT (t.title_author <=> g.title_author) THEN UPDATE SET t.title_author = g.title_author
;
SELECT is_retry, first_sight, work_id_source, (title_pick IS NOT NULL) AS has_title_pick, count(*) AS records
FROM __VERDICTS__ GROUP BY ALL ORDER BY records DESC
