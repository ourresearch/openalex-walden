# Databricks notebook source
# MAGIC %md
# MAGIC # MergeIdenticalKeyWorks — collapse works that share a byte-identical `title_author` key (oxjob #1256 step four)
# MAGIC
# MAGIC The identical-key defect class: a `title_author` key (> 20 chars) carried by the pinned records of 2–3
# MAGIC works where at most ONE of them carries a DOI. The keyless side(s) minted as fresh works because the
# MAGIC map did not hold the key for the DOI-bearing work (leak closed 2026-09-22, walden `3631b877`; stock
# MAGIC 3,985,433 keys / 4,084,352 excess works on 2026-09-24, 86 % uncited, 77 % repo-only). The two-DOI
# MAGIC groups are #880's policy class (versioned DOIs, same-titled items) and are NOT in scope.
# MAGIC
# MAGIC **Winner** = the DOI-bearing work, else the lowest id. **Losers** = the rest. The merge is the
# MAGIC registries' sanctioned correction path (`RepointWorkIds` header): DELETE the loser's registry pins and
# MAGIC its `work_id_map` rows, then let the nightly `MapWorkIds` re-resolve the loser's records — keyless, so
# MAGIC the title tier binds them to the winner (after the delete the key's only id is the winner). The loser
# MAGIC ends the night with no pins → `TrackDeletedWorks` ledgers it (404, deleted_ids.csv, ES delete). The
# MAGIC morning after, `repoint_citations` moves `work_references.cited_work_id` loser → winner by id pair.
# MAGIC
# MAGIC **Rule (from a 1,570-pair blind-labelled sample, 2026-09-24; precision weighted by stratum size):** a pair
# MAGIC merges when the two records agree on a known publication year (tier 1: full normalized titles identical,
# MAGIC ~100 %; tier 2: titles differ beyond the key but share >= `title_jaccard_min` of their tokens, ~99 %), volume /
# MAGIC first page do not contradict, and none of the failure shapes the sample found applies: same primary source
# MAGIC (letters and serial items sharing a page: 77 % same), preprint / conference / thesis / report vs article
# MAGIC (a version), a book vs its chapter or a review of it, a junk-typed side, two undated books. Tier 3 (a year
# MAGIC missing, 94 %) and tier 4 (years one apart, 84 %, mostly preprints becoming articles) are staged but off by
# MAGIC default (`tiers`). No size or citation caps: every cited loser is listed in `<target>_cited_review` for the
# MAGIC record; `chained` (the loser is a winner of another key) is a mechanical hold for the second pass.
# MAGIC
# MAGIC **Waves** are assigned per KEY (all losers of a key in one wave, so MIN(id) over the key is the winner
# MAGIC the next morning), uncited keys first, `wave_size` losers per wave. Nightly budget: TrackDeletedWorks
# MAGIC refuses > 0.5 % of live works deleted (~2.38M on 2026-09-24) and Guardrails > 7.5M stamps (losers +
# MAGIC winners + normal churn) → default 1,500,000.
# MAGIC
# MAGIC Modes (all keyed on `target_table`, one row per loser):
# MAGIC - `stage`     build the class from `locations_mapped` + `openalex_works`, apply holds, assign waves.
# MAGIC - `dry_run`   `wave = N`: losers, keys, winners, pins + map rows to delete, cited losers; samples.
# MAGIC - `execute`   `confirm = yes`, `wave = N`, outside 02:00-09:00 UTC, never while End 2 End runs: freeze
# MAGIC               `<target>_wave<N>_audit` (the pins and map rows deleted, in full), the two DELETEs, stamp.
# MAGIC               Location curations naming a loser are repointed to the winner (`<target>_wave<N>_curations`).
# MAGIC               Undo: re-INSERT the audit rows (pins + map rows) — the nightly has not run yet.
# MAGIC - `verify`    the morning after: every audited pin re-pinned; landed on the winner / elsewhere / NULL;
# MAGIC               losers with 0 pins; losers ledgered.
# MAGIC
# MAGIC **`class_mode = exact_signature`** (2026-09-26): pairs whose title keys DIFFER but whose records agree exactly on
# MAGIC normalized title + year + abstract / author list / page fingerprint / arXiv id (see `exact_signature_class_sql`).
# MAGIC The unpin alone would make the loser's records mint (their keys are not the winner's), so `execute` also writes
# MAGIC `<target>_wave<N>_aliases` and inserts those keys into `work_id_map` with the winner's id.
# MAGIC
# MAGIC **`class_mode = feed_twin`** (oxjob #1427, 2026-09-29): an OJS journal's own OAI feed record and the journal's Crossref
# MAGIC record of the same article on two works. Scope = the feed endpoints `feed_scope_sql` returns (default: the
# MAGIC `is_journal_host` endpoints). The feed record's twin is the Crossref record with its DOI, else the one whose
# MAGIC `resource.primary.URL` is its `/article/view/<N>` page (key claimed by one DOI, same year, host not on the
# MAGIC renumbered-host blocklist, as MapWorkIds' url tier), else the one with its normalized title (>= 40 chars) + year
# MAGIC (one Crossref work). Winner = the Crossref record's work; loser = the feed record's work. 98 % of these pairs are
# MAGIC legacy pins MapWorkIds never re-resolves. Held: `default_oai_host` (native_id collisions, #1407),
# MAGIC `loser_has_primary` (the loser carries its own Crossref/DataCite record: that needs a record move, not a merge),
# MAGIC `year_differs` (the two works' publication years disagree: reprints, later editions, mis-pinned annual reports) and
# MAGIC `loser_mixed` (the loser also carries non-repo records, e.g. a MAG-era book the feed's book review was pinned onto;
# MAGIC the 2026-10-02 stage's wrong merges all sat in these two classes: 2,361 losers, 4 % of the wave, half its citations),
# MAGIC `winner_junk` (the Crossref winner has no title or is typed paratext: econjournals' 10.32479 stubs, 791 pairs carrying
# MAGIC 74 % of wave 2's citations on 2026-10-03; the feed side holds the real metadata, so a merge would bury it),
# MAGIC `winner_preprint` (the twin is an SSRN-style preprint record; the published side must survive, charter policy),
# MAGIC `title_type_differs` (a title twin whose two works carry different types: a book or chapter against an article with a
# MAGIC generic title was wrong in 5 of 15 sampled on 2026-10-03; same-type title twins were 25/25 the same article),
# MAGIC `junk_type` on the title twin, and the mechanical holds. **`class_mode = legacy_twin`** (oxjob #1427, 2026-10-05): a DOI-less
# MAGIC feed-only work beside a MAG-only legacy work on the same primary source with the same normalised title; the legacy work
# MAGIC wins (it carries the citations) and the feed record is re-keyed onto it; holds `not_one_to_one`, `title_short`, `year_differs`,
# MAGIC `type_differs`, `junk_type` and the mechanical ones. Keys differ (translated titles), so execute re-keys the
# MAGIC loser's record keys onto the winner like exact_signature; `ta` = 'twin:<winner id>'.
# MAGIC
# MAGIC **`class_mode = zenodo_twin`** (oxjob #1540, 2026-10-05): Zenodo registers a concept DOI `10.5281/zenodo.N` and a version DOI per
# MAGIC deposit, both as DataCite records with the same metadata; walden mints a work for each (OJS journals that DOI through Zenodo:
# MAGIC ~150K pairs on `ojs_coverage` sources; 6.9M corpus-wide, 2026-10-05 sizing in oxjobs #1427 `work/q42`). Every InvenioRDM
# MAGIC instance does the same (KTH Data Repository 10.71775, ZD 25672), so since 2026-10-06 the class takes any DataCite prefix except
# MAGIC arXiv (10.48550, the declared_version class). The pair is the version
# MAGIC record's own declaration: `ids[]` carries `IsVersionOf` exactly one concept DOI, and that concept DOI is a DataCite record on
# MAGIC exactly one other live work. **Winner = the version DOI's work** (what the article page prints and what the journal's feed record
# MAGIC attached to; Casey 2026-10-05), loser = the concept work; the concept DOI becomes an alias key on the winner (execute re-keys
# MAGIC like exact_signature; `ta` = 'zen:<winner id>'). Scope = `twin_scope_sql` (source ids; a pair is in scope when either side's
# MAGIC primary source is; empty = corpus-wide). Held: `multi_winner` (a concept with several versions: software / dataset releases,
# MAGIC re-deposited articles, not duplicates), `title_differs`, `year_differs`, `author_differs` (first authors share no name token:
# MAGIC 2 of 25 in the 2026-10-06 non-Zenodo blind sample were different papers under one title), `loser_has_primary` (the concept work also carries a
# MAGIC Crossref record or another DataCite record), `winner_junk`, `dataset_software` (either side typed dataset / software / supplementary-materials: a separate
# MAGIC decision), and the mechanical holds.
# MAGIC
# MAGIC **`class_mode = version_group`** (oxjob #1581, 2026-10-07): one work per concept DOI. A version group is a concept DOI and every
# MAGIC DataCite DOI pointing at it: the record's single declared `IsVersionOf` DOI (Zenodo / InvenioRDM), else its DOI with a `.vN`
# MAGIC suffix stripped (Figshare `10.6084/m9.figshare.123.v2` and its institutional portals, AACR 10.1158, ...). **Winner = the work
# MAGIC holding the concept DOI's record** (Casey 2026-10-07: the concept DOI is the work's DOI; after #1540 that is often the former
# MAGIC version work's id), losers = every other live work holding a DOI of the group, any group size; a title, year or author edit
# MAGIC between versions does not hold. Held: `software` (either side typed software: releases, Casey 2026-10-07; stage with
# MAGIC `release_hold=software` to merge them, Casey 2026-10-08), `concept_split` (the
# MAGIC concept DOI on several works), `multi_group` (a work in two groups), `member_has_primary` (the loser also carries a Crossref
# MAGIC record or a DataCite DOI outside the group), `legacy_mismatch` (the loser carries a MAG / PubMed record titled unlike its DataCite
# MAGIC records: a legacy paper glued to a deposit), `winner_junk`, and `loser_key_shared` counting only key holders outside the group
# MAGIC (a shared title key only when the loser has a record with no doi / pmid / arxiv).
# MAGIC **Article anchor** (round 2, 2026-10-09): when exactly one member also holds the deposit's published article (one Crossref record
# MAGIC outside the group, titled as a group DataCite record, its first author among the DataCite authors; not a book, chapter or review;
# MAGIC the DataCite records article / preprint or the Crossref type; not figshare.com, Sage Journals Data or 10.48580) and the concept work
# MAGIC holds none, the article's work wins and the concept work joins it (preprint policy: the published side keeps its id). A Crossref
# MAGIC record of a group DOI itself (ICPSR) is not another primary record; `winner_junk` is a title-less winner only.
# MAGIC No version cap (Casey 2026-10-17): the 10-07 `over_cap` hold (100 versions a work, "giant living datasets are set aside for a location cap") went once #1673's `locations_full` gave works any number of locations.
# MAGIC `signals` = how the group was found (`declared` / `suffix`) + `title` / `author` when they agree, for stratified review.
# MAGIC Execute re-keys the losers' keys onto the winner like exact_signature; `ta` = 'vgr:<winner id>'. Sized 2026-10-07: ~6.7M
# MAGIC losers (Zenodo 2.77M, Figshare 2.70M, other 1.25M).
# MAGIC
# MAGIC **`class_mode = crossref_preprint`** (oxjob #1099, 2026-10-07): a Crossref preprint and its journal article on two works,
# MAGIC linked by Crossref's own `relation.is-preprint-of` / `relation.has-preprint` (either side's deposit; read from
# MAGIC `crossref_deduplicated`, so it does not wait on `ids[]` reaching `locations_mapped`). Preprint record `posted-content` /
# MAGIC `preprint`, article record `journal-article` (AACR registers ~204K Figshare supplements as `is-preprint-of` with subtype
# MAGIC `other`). **Winner = the article's work** (Casey 2026-09-28), loser = the preprint's work; the preprint DOI becomes an alias
# MAGIC key on the winner (execute re-keys like exact_signature; `ta` = 'pre:<winner id>'). A changed title is not a hold: 59/60
# MAGIC random title-differs pairs were the same paper, and first-author mismatches are byline order (50/50). Held:
# MAGIC `correction_notice` (the article work is titled as a correction), `winner_type` (not article / review / letter),
# MAGIC `year_gap` (article more than 3 years after or 1 before), `no_author_overlap` (no author name token on both sides: 13/20 wrong,
# MAGIC JMIR off-by-N DOIs and OSF placeholders linked to unrelated articles), `no_authors_title_differs`, and the mechanical holds.
# MAGIC Sized 2026-10-07: 634,437 pairs executable, 961 held by the evidence holds.
# MAGIC
# MAGIC **`class_mode = two_doi_guarded`** (oxjob #1643, 2026-10-11): the exactly-two-work title keys where BOTH works hold a DOI, which the
# MAGIC title class's `n_doi <= 1` never touches, in four groups: 0 the same DOI after cleaning (`10.1037//` vs `10.1037/`), 1 preprint vs
# MAGIC published, 2 same source + year + first page, 5 one side a repository. Base guards: the works' own normalized titles equal and no
# MAGIC data-repository DOI prefix; holds in `TWO_DOI_RULE_HOLD` (abstracts or authors disagree, per-group biblio / year / chapter holds,
# MAGIC conference abstracts, AoM proceedings, DataCite dataset/software records, bad titles, Cochrane `.pubN` updates). Blind-labelled:
# MAGIC groups 1/2/5 898 merge / 1 wrong / 1 unsure of 900 (#1489 round 2), group 0 200/200 on a fresh draw after its guards. Winner: the
# MAGIC published side, then a non-repository primary source, a Crossref record, more citations, the lower id. The loser's DOI stays
# MAGIC findable as the winner's `locations[].doi`. Stage first builds `<target>_features` (`build_two_doi_features`); execute re-keys the
# MAGIC loser's record keys like exact_signature; `ta` = 'two:<winner id>'.
# MAGIC - `repoint_citations`  `wave = N`, `confirm = yes`, after `verify` is clean: `<target>_wave<N>_refs_audit`
# MAGIC               (before-image, both sides) then UPDATE `work_references`: `cited_work_id` loser → winner (citations
# MAGIC               TO the loser) and `citing_work_id` loser → winner (the loser's OWN reference list comes along; rows keep
# MAGIC               their location + ref_ind so they never collide with the winner's). The cited side only tidies
# MAGIC               `work_references` now (CreateWorksEnriched redirects merged ids at read time, #1643); the citing
# MAGIC               side is still needed, since `parse_work_references` skips a winner that already has rows.
# MAGIC - `repoint_arrays`  not needed for waves ledgered in `merged_work_ids` (CreateWorksEnriched rewrites them nightly).
# MAGIC - **Authors carry over (oxjob #2121):** `execute` also fills each winner's EMPTY byline seats with the author of the
# MAGIC               same person's seat on its losers (`carry_authors`, default yes), before the night, while every loser's
# MAGIC               profile is still live. Without it a winner keeps only its own seats: #1902's round 1 left 630,184 winners with
# MAGIC               no author at all and ~1.6M seats blank; #2120's round 2 another 557,434 seats on 280,048 works (W7164137039:
# MAGIC               2,573 seats blank, its merged twin's all bound), and the next night's DeleteEmptiedAuthors deleted the
# MAGIC               profiles those seats had held. Rule (#1902 F1, judged >= 95% per stratum in #2121): person = surname + first
# MAGIC               initial (`author_names.match_key`) of the winner's BYLINE name at the seat; one candidate author only; not
# MAGIC               an author already serving the winner, removed there by a user, or taken off it by a profile cleanup run
# MAGIC               (`CLEANUP_REMOVAL_LOGS`); not when the seat table's name disagrees with the byline or the profile's name
# MAGIC               (API display name) contradicts it, or the seat prints an ORCID the profile doesn't hold while it holds
# MAGIC               another; people only (author_names parse kind); live, undeleted profiles. A profile with other live works
# MAGIC               also needs evidence it is this seat's person: none of its institutions missing from a seat that has
# MAGIC               some, a shared subfield, and on papers of at most 100 authors half or more of the bound coauthors sharing
# MAGIC               another work with it (copied loser links were often namesakes: #2121 judge, draws v1/v2). Writes
# MAGIC               `<target>_wave<N>_author_carry` (every empty seat with its status) and `<target>_wave<N>_author_audit` (the
# MAGIC               seats filled); `work_authors.updated_at` is left as is (UpdateWorkAuthors' and MatchAuthors' watermark).
# MAGIC               `dry_run` reports the plan. Undo: `UPDATE work_authors SET author_id = NULL` where (work_id,
# MAGIC               author_sequence, author_id) is in the audit table (`new_author_id`).
# MAGIC - `carry_authors`  the same carry for an already executed wave (`wave = N`, `confirm = yes`, not while End 2 End
# MAGIC               runs); before the night it publishes, all of the losers' profiles are still live. After it, profiles the
# MAGIC               merge emptied are deleted and skipped (#2121's `work/carry/` restores them first).

# COMMAND ----------

dbutils.widgets.dropdown("mode", "stage", ["stage", "dry_run", "execute", "verify", "repoint_citations", "reexecute_resurrected", "record_merges", "follow_null_to_winner", "repoint_arrays", "release_held", "rehold_list", "carry_authors"])
dbutils.widgets.text("target_table", "openalex.works.oxjob1256_identical_key_merge_target")
dbutils.widgets.text("wave_size", "1500000")
dbutils.widgets.text("wave", "1")
dbutils.widgets.dropdown("class_mode", "title_key", ["title_key", "same_doi", "exact_signature", "declared_version", "feed_twin", "zenodo_twin", "legacy_twin", "version_group", "crossref_preprint", "two_doi_guarded", "pair_list"])
dbutils.widgets.text("pair_sql", "")
dbutils.widgets.text("feed_scope_sql", "SELECT endpoint_id FROM openalex.sources.endpoint_to_source WHERE is_journal_host")
dbutils.widgets.text("twin_scope_sql", "SELECT source_id FROM openalex_dev.sources.ojs_coverage")
dbutils.widgets.text("tiers", "1,2")
dbutils.widgets.text("title_jaccard_min", "0.9")
dbutils.widgets.text("abstract_jaccard_min", "0.6")
dbutils.widgets.text("preprint_is_same", "no")
dbutils.widgets.text("prior_targets", "")
dbutils.widgets.text("hold_cited_over", "")
dbutils.widgets.text("release_hold", "")
dbutils.widgets.text("keep_held_losers", "")
dbutils.widgets.text("release_list", "")
dbutils.widgets.text("confirm", "no")
dbutils.widgets.dropdown("carry_authors", "yes", ["yes", "no"])

MODE = dbutils.widgets.get("mode")
TARGET = dbutils.widgets.get("target_table")
WAVE_SIZE = int(dbutils.widgets.get("wave_size"))
WAVE = int(dbutils.widgets.get("wave"))
CLASS_MODE = dbutils.widgets.get("class_mode")
TIERS = {int(t) for t in dbutils.widgets.get("tiers").split(",") if t.strip()}
TITLE_JACCARD_MIN = float(dbutils.widgets.get("title_jaccard_min"))
ABSTRACT_JACCARD_MIN = float(dbutils.widgets.get("abstract_jaccard_min"))
PREPRINT_IS_SAME = dbutils.widgets.get("preprint_is_same") == "yes"
# feed_twin: the OAI feed endpoints in scope (a query returning endpoint_id)
FEED_SCOPE_SQL = dbutils.widgets.get("feed_scope_sql").strip()
# zenodo_twin / version_group: the sources in scope (a query returning source_id BIGINT); empty = corpus-wide
TWIN_SCOPE_SQL = dbutils.widgets.get("twin_scope_sql").strip()
# pair_list: a query returning winner_work_id, loser_work_id, signals (the rule that chose the pair)
PAIR_SQL = dbutils.widgets.get("pair_sql").strip()
# earlier targets whose executed losers must not be staged again (locations_mapped still shows them until the nightly rebuild)
PRIOR_TARGETS = [t.strip() for t in dbutils.widgets.get("prior_targets").split(",") if t.strip()]
# losers cited at least this often are held for a labelled review instead of merging (empty = no cap)
RELEASE_HOLD = dbutils.widgets.get("release_hold").strip()
# CSV (loser_work_id, winner_work_id, ...) of reviewed pairs to release regardless of their hold, e.g. a Jev-gated and blind-confirmed list
RELEASE_LIST = dbutils.widgets.get("release_list").strip()
# comma-separated loser ids that stay held when release_held runs (the labelled review's rejects)
KEEP_HELD = [int(x) for x in dbutils.widgets.get("keep_held_losers").replace(" ", "").split(",") if x]
HOLD_CITED_OVER = int(dbutils.widgets.get("hold_cited_over")) if dbutils.widgets.get("hold_cited_over").strip() else None
CONFIRM = dbutils.widgets.get("confirm") == "yes"
CARRY_AUTHORS = dbutils.widgets.get("carry_authors") == "yes"
AUDIT = f"{TARGET}_wave{WAVE}_audit"
REFS_AUDIT = f"{TARGET}_wave{WAVE}_refs_audit"
REVIEW = f"{TARGET}_cited_review"
CARRY = f"{TARGET}_wave{WAVE}_author_carry"          # oxjob #2121: every empty winner seat and why it is or isn't filled
CARRY_AUDIT = f"{TARGET}_wave{WAVE}_author_audit"    # oxjob #2121: the seats the carry filled (the undo reads it)

LM = "openalex.works.locations_mapped"
REGISTRY = "openalex.works.location_work_ids"
MAP = "openalex.works.work_id_map"
CURATIONS = "openalex.curations.raw_curations"
WORKS = "openalex.works.openalex_works"
REFS = "openalex.works.work_references"
LEDGER = "openalex.works.deleted_works"
END2END_JOB_ID = 616701029470182
PUBLISHED_TYPES = "('article', 'conference-paper', 'book-chapter')"   # the published side of a preprint pair (Casey 2026-09-28)
STUDY_REGISTRATION = "study-registration"   # oxjob #2063: held against every other work unless it is the same registration
MERGED = "openalex.works.merged_work_ids"   # durable loser -> winner record; MapWorkIds redirects legacy adoption through it
CROSSREF_RAW = "openalex.crossref.crossref_deduplicated"   # feed_twin: resource.primary.URL never reaches locations_mapped

import datetime, json, time

SUMMARY = {"mode": MODE, "wave": WAVE}


def note(**kw):
    """Serverless notebook tasks return no stdout through the API; everything printed is also returned via notebook.exit."""
    SUMMARY.update(kw)
    print(kw)

print(dict(mode=MODE, class_mode=CLASS_MODE, target=TARGET, wave_size=WAVE_SIZE, wave=WAVE, tiers=sorted(TIERS), title_jaccard_min=TITLE_JACCARD_MIN,
           abstract_jaccard_min=ABSTRACT_JACCARD_MIN, preprint_is_same=PREPRINT_IS_SAME, prior_targets=PRIOR_TARGETS,
           hold_cited_over=HOLD_CITED_OVER, confirm=CONFIRM))


def rows(sql):
    return [r.asDict() for r in spark.sql(sql).collect()]


def one(sql):
    return rows(sql)[0]


def end2end_active():
    from databricks.sdk import WorkspaceClient
    return [r.run_id for r in WorkspaceClient().jobs.list_runs(job_id=END2END_JOB_ID, active_only=True)]


def class_sql():
    """One row per loser with its winner, the evidence features, the tier, and the hold (2026-09-24 labelled sample, oxjob #1256)."""
    if CLASS_MODE == "same_doi":
        return same_doi_class_sql()
    if CLASS_MODE == "exact_signature":
        return exact_signature_class_sql()
    if CLASS_MODE == "declared_version":
        return declared_version_class_sql()
    if CLASS_MODE == "feed_twin":
        return feed_twin_class_sql()
    if CLASS_MODE == "zenodo_twin":
        return zenodo_twin_class_sql()
    if CLASS_MODE == "legacy_twin":
        return legacy_twin_class_sql()
    if CLASS_MODE == "version_group":
        return version_group_class_sql()
    if CLASS_MODE == "crossref_preprint":
        return crossref_preprint_class_sql()
    if CLASS_MODE == "two_doi_guarded":
        return two_doi_guarded_class_sql()
    if CLASS_MODE == "pair_list":
        return pair_list_class_sql()
    return f"""
    WITH k AS (
      SELECT merge_key.title_author AS ta, work_id,
             MAX(NULLIF(merge_key.doi, '') IS NOT NULL) AS has_doi,
             MAX(CASE WHEN provenance NOT IN ('repo', 'repo_backfill') THEN 1 ELSE 0 END) = 0 AS repo_only,
             COUNT(*) AS n_locations
      FROM {LM}
      WHERE work_id IS NOT NULL AND merge_key.title_author IS NOT NULL AND LENGTH(merge_key.title_author) > 20
        {prior_exclusion()}
      GROUP BY 1, 2
    ),
    g AS (
      SELECT ta, COUNT(*) AS n_ids, SUM(CASE WHEN has_doi THEN 1 ELSE 0 END) AS n_doi
      FROM k GROUP BY ta HAVING COUNT(*) BETWEEN 2 AND 3
    ),
    w AS (
      SELECT id, publication_year AS yr, type, title,
             -- oxjob #1676: COALESCE so an untitled work gets no tokens (Jaccard 0, held) instead of NULL, which skipped the holds
             regexp_replace(lower(COALESCE(title, '')), '[^a-z0-9]', '') AS title_norm,
             array_distinct(filter(split(regexp_replace(lower(COALESCE(title, '')), '[^a-z0-9 ]', ' '), ' +'), x -> x <> '')) AS title_tokens,
             primary_location.source.id AS src, biblio.volume AS vol, biblio.first_page AS fp,
             COALESCE(cited_by_count, 0) AS cites,
             array_distinct(filter(split(regexp_replace(lower(COALESCE(abstract, '')), '[^a-z0-9 ]', ' '), ' +'), x -> length(x) > 3)) AS abs_tokens
      FROM {WORKS}
    ),
    {title_key_sides()},
    winners AS (SELECT * FROM sides WHERE rn = 1),
    pairs AS (
      SELECT s.ta, s.n_ids, s.n_doi, x.work_id AS winner_work_id, x.yr AS winner_yr, x.has_doi AS winner_has_doi, x.type AS winner_type,
             s.work_id AS loser_work_id, s.yr AS loser_yr, s.cites AS loser_cites, s.repo_only AS loser_repo_only,
             s.n_locations AS loser_locations, LENGTH(s.ta) AS key_len, s.type AS loser_type,
             CASE WHEN s.yr IS NULL OR x.yr IS NULL THEN 'unknown' WHEN s.yr = x.yr THEN 'same'
                  WHEN ABS(s.yr - x.yr) = 1 THEN 'pm1' ELSE 'gt1' END AS year_cls,
             (s.title_norm = x.title_norm AND s.title_norm <> '') AS full_title_same,   -- two untitled works don't agree (#1676)
             CASE WHEN size(array_union(s.title_tokens, x.title_tokens)) = 0 THEN 0.0
                  ELSE size(array_intersect(s.title_tokens, x.title_tokens)) / size(array_union(s.title_tokens, x.title_tokens)) END AS title_jaccard,
             (s.vol IS NOT NULL AND x.vol IS NOT NULL AND (s.vol <> x.vol OR (s.fp IS NOT NULL AND x.fp IS NOT NULL AND s.fp <> x.fp))) AS biblio_differs,
             (s.src IS NOT NULL AND s.src = x.src) AS src_same,
             CASE WHEN size(s.abs_tokens) >= 20 AND size(x.abs_tokens) >= 20
                  THEN size(array_intersect(s.abs_tokens, x.abs_tokens)) / size(array_union(s.abs_tokens, x.abs_tokens)) END AS abs_jaccard
      FROM sides s JOIN winners x ON x.ta = s.ta WHERE s.rn > 1
    ),
    tiered AS (
      SELECT p.*,
             CASE WHEN p.biblio_differs OR p.year_cls = 'gt1' THEN NULL
                  WHEN p.year_cls = 'same' AND p.full_title_same THEN 1
                  WHEN p.year_cls = 'same' THEN 2
                  WHEN p.year_cls = 'unknown' THEN 3
                  WHEN p.year_cls = 'pm1' THEN 4 END AS tier,
             -- the failure shapes the labelled sample found: same venue (letters / serial items on one page),
             -- preprint-or-conference-vs-article (a version, not a duplicate), a book vs its chapter or a review of it
             CASE WHEN p.loser_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other')
                    OR p.winner_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other') THEN 'junk_type'
{preprint_pair_not_excluded('p')}                  WHEN (p.loser_type, p.winner_type) IN (('preprint', 'article'), ('article', 'preprint'), ('conference-paper', 'article'), ('article', 'conference-paper'),
                                                         ('dissertation', 'article'), ('article', 'dissertation'), ('report', 'article'), ('article', 'report')) THEN 'version_types'
                  WHEN (p.loser_type = 'book' AND p.winner_type IN ('book-chapter', 'article')) OR (p.winner_type = 'book' AND p.loser_type IN ('book-chapter', 'article')) THEN 'book_vs_part'
                  WHEN p.src_same THEN 'same_source'
                  WHEN p.loser_type = 'book' AND p.winner_type = 'book' AND p.year_cls = 'unknown' THEN 'undated_books' END AS exclusion
      FROM pairs p
    ),
    held AS (
      SELECT t.*,
             CASE WHEN t.exclusion IS NOT NULL THEN t.exclusion
                  WHEN t.tier IS NULL THEN CASE WHEN t.biblio_differs THEN 'biblio_differs' ELSE 'year_gap' END
                  WHEN t.tier NOT IN ({', '.join(str(x) for x in sorted(TIERS)) or 'NULL'}) THEN CONCAT('tier_', t.tier, '_off')
                  WHEN t.tier = 2 AND t.title_jaccard < {TITLE_JACCARD_MIN} THEN 'title_too_different'
                  END AS base_hold
      FROM tiered t
    )
    -- abstract rescue (2026-09-24 labelled sample, 1,103 held pairs): where both records carry an abstract and the
    -- token sets agree (Jaccard >= abstract_jaccard_min) the pair is the same work in every bucket below (42/42 each);
    -- version-type and +-1-year pairs are the same MANUSCRIPT or its preprint, so they join only under preprint_is_same
    SELECT h.*,
           CASE WHEN h.base_hold IN ('same_source', 'year_gap', 'tier_3_off', 'title_too_different') AND h.abs_jaccard >= {ABSTRACT_JACCARD_MIN} THEN 'abstract'
                WHEN h.base_hold IN ('version_types', 'tier_4_off') AND h.abs_jaccard >= {ABSTRACT_JACCARD_MIN} AND {preprint_rescue_pred('h')} THEN 'abstract_preprint'
                END AS rescue,
           CASE WHEN h.base_hold IN ('same_source', 'year_gap', 'tier_3_off', 'title_too_different') AND h.abs_jaccard >= {ABSTRACT_JACCARD_MIN} THEN NULL
                WHEN h.base_hold IN ('version_types', 'tier_4_off') AND h.abs_jaccard >= {ABSTRACT_JACCARD_MIN} AND {preprint_rescue_pred('h')} THEN NULL
                WHEN h.base_hold IS NOT NULL THEN h.base_hold
                WHEN EXISTS (SELECT 1 FROM winners x WHERE x.work_id = h.loser_work_id) THEN 'chained'
                END AS hold_reason
    FROM held h
    """


def study_registration_guard(sql):
    """oxjob #2063 (6 Nov 2026), every class: a study registration (type `study-registration`: OSF, PROSPERO and PsychArchives
    DataCite records, INPLASY, AEA RCT Registry, ISRCTN) merges with a work that is not one only when both are the same
    registration: the same DOI, or the same OSF guid (OSF's own feed copies a registration at osf.io/<guid>, often with no
    DOI). A registration shares its title with the OSF project it was made from and with the paper that reports the study
    (6 Nov sizing, same title + year: ~6.6K OSF projects and ~3K articles, preprints from PsyArXiv, SSRN ...), and before the
    type existed those records were held as `other` / `dataset` / `report`. Such pairs are held as `study_registration`.
    Two registrations pass through to the class's own holds. The location matcher applies the same rule (ScoreXgboost,
    `sr_hold`): change both together. Undo: return `sql` unchanged."""
    guid = "regexp_extract(lower(COALESCE({c}, '')), 'osf\\\\.io/(?:v2/registrations/)?([a-z0-9]{{5}})(?![a-z0-9])', 1)"
    return f"""
    WITH gc AS ({sql}),
    gw AS (
      SELECT id, type = '{STUDY_REGISTRATION}' AS is_sr, lower(doi) AS doi,
             {guid.format(c='doi')} AS doi_guid, {guid.format(c='primary_location.landing_page_url')} AS lp_guid
      FROM {WORKS}),
    gs AS (
      SELECT gc.*, l.is_sr AS l_sr, w.is_sr AS w_sr,
             (l.doi IS NOT NULL AND l.doi = w.doi)
             OR (COALESCE(NULLIF(l.doi_guid, ''), NULLIF(l.lp_guid, '')) = COALESCE(NULLIF(w.doi_guid, ''), NULLIF(w.lp_guid, ''))
                 AND NOT (l.doi_guid <> '' AND l.lp_guid <> '' AND l.doi_guid <> l.lp_guid)
                 AND NOT (w.doi_guid <> '' AND w.lp_guid <> '' AND w.doi_guid <> w.lp_guid)) AS same_registration
      FROM gc LEFT JOIN gw l ON l.id = gc.loser_work_id LEFT JOIN gw w ON w.id = gc.winner_work_id)
    SELECT gs.* EXCEPT (hold_reason, l_sr, w_sr, same_registration),
           CASE WHEN gs.hold_reason IS NOT NULL THEN gs.hold_reason
                WHEN COALESCE(gs.l_sr, false) <> COALESCE(gs.w_sr, false) AND NOT COALESCE(gs.same_registration, false)
                THEN 'study_registration' END AS hold_reason
    FROM gs
    """


def notice_guard(sql):
    """oxjob #2169 (11 Nov 2026), every class: a notice never merges with the work it is about. One side holds a record whose DOI
    or PMID `openalex.works.notice_link_pairs` declares a retraction, correction, erratum, expression of concern or comment of
    a DOI or PMID the other side holds. Crossref types most notices journal-article with the article's own title, so they pass
    the type and title rules (#1902 merged 758 of them on 2026-11-03). Held as `notice_of`. MapWorkIds and the location matcher
    read the same table. Undo: return `sql` unchanged."""
    clean = "regexp_replace(lower({c}), '[^a-zA-Z0-9\\\\./-]', '')"
    return f"""
    WITH nc AS ({sql}),
    nids AS (SELECT loser_work_id AS id FROM nc UNION SELECT winner_work_id FROM nc),
    nw AS (
      SELECT DISTINCT work_id, ns, id FROM (
        SELECT work_id, 'doi' AS ns, {clean.format(c='merge_key.doi')} AS id FROM {LM}
        WHERE work_id IN (SELECT id FROM nids) AND NULLIF(merge_key.doi, '') IS NOT NULL
        UNION ALL
        SELECT work_id, 'pmid', merge_key.pmid FROM {LM}
        WHERE work_id IN (SELECT id FROM nids) AND NULLIF(merge_key.pmid, '') IS NOT NULL)),
    hit AS (
      SELECT nc.loser_work_id, nc.winner_work_id
      FROM nc
      JOIN nw a ON a.work_id = nc.loser_work_id
      JOIN openalex.works.notice_link_pairs n ON n.notice_ns = a.ns AND n.notice_id = a.id
      JOIN nw b ON b.work_id = nc.winner_work_id AND b.ns = n.target_ns AND b.id = n.target_id
      UNION
      SELECT nc.loser_work_id, nc.winner_work_id
      FROM nc
      JOIN nw a ON a.work_id = nc.winner_work_id
      JOIN openalex.works.notice_link_pairs n ON n.notice_ns = a.ns AND n.notice_id = a.id
      JOIN nw b ON b.work_id = nc.loser_work_id AND b.ns = n.target_ns AND b.id = n.target_id)
    SELECT nc.* EXCEPT (hold_reason),
           CASE WHEN nc.hold_reason IS NOT NULL THEN nc.hold_reason
                WHEN h.loser_work_id IS NOT NULL THEN 'notice_of' END AS hold_reason
    FROM nc LEFT JOIN hit h ON h.loser_work_id = nc.loser_work_id AND h.winner_work_id = nc.winner_work_id
    """


def same_doi_class_sql():
    """Same-DOI class: 2-3 live works whose pinned records carry one cleaned DOI. Winner = the work with a Crossref pin
    for it, else the lowest id (the DOI seed already made MIN(id) over the DOI the anchor). The loser's records re-resolve
    on the DOI tier. Tier 1: titles agree (Jaccard >= title_jaccard_min); tier 2: titles differ but abstracts agree. Held:
    year gap > 1 (`year_gap`), titles differ with disagreeing abstracts (`doi_misassigned`: the Spiegelhalter-discussion
    shape) or with no abstract (`title_differs_no_abstract`); junk / book-vs-part types as in the title class."""
    clean = "regexp_replace({c}, '[^a-zA-Z0-9\\./-]', '')"
    return f"""
    WITH k AS (
      SELECT lower(NULLIF({clean.format(c='merge_key.doi')}, '')) AS ta, work_id,
             MAX(CASE WHEN provenance = 'crossref' THEN 1 ELSE 0 END) = 1 AS has_doi,
             MAX(CASE WHEN provenance NOT IN ('repo', 'repo_backfill') THEN 1 ELSE 0 END) = 0 AS repo_only,
             COUNT(*) AS n_locations
      FROM {LM}
      WHERE work_id IS NOT NULL AND NULLIF(merge_key.doi, '') IS NOT NULL
        {prior_exclusion()}
      GROUP BY 1, 2
    ),
    live AS (SELECT DISTINCT work_id FROM {REGISTRY} WHERE work_id IS NOT NULL),
    kl AS (SELECT k.* FROM k JOIN live l ON l.work_id = k.work_id),
    g AS (SELECT ta, COUNT(*) AS n_ids, SUM(CASE WHEN has_doi THEN 1 ELSE 0 END) AS n_doi FROM kl GROUP BY ta HAVING COUNT(*) BETWEEN 2 AND 3),
    w AS (
      SELECT id, publication_year AS yr, type, title,
             -- oxjob #1676: COALESCE so an untitled work gets no tokens (Jaccard 0, held) instead of NULL, which skipped the holds
             regexp_replace(lower(COALESCE(title, '')), '[^a-z0-9]', '') AS title_norm,
             array_distinct(filter(split(regexp_replace(lower(COALESCE(title, '')), '[^a-z0-9 ]', ' '), ' +'), x -> x <> '')) AS title_tokens,
             primary_location.source.id AS src, biblio.volume AS vol, biblio.first_page AS fp,
             COALESCE(cited_by_count, 0) AS cites,
             array_distinct(filter(split(regexp_replace(lower(COALESCE(abstract, '')), '[^a-z0-9 ]', ' '), ' +'), x -> length(x) > 3)) AS abs_tokens
      FROM {WORKS}
    ),
    sides AS (
      SELECT kl.ta, g.n_ids, g.n_doi, kl.work_id, kl.has_doi, kl.repo_only, kl.n_locations, w.yr, w.type, w.title_norm, w.title_tokens, w.src, w.vol, w.fp, w.cites, w.abs_tokens,
             ROW_NUMBER() OVER (PARTITION BY kl.ta ORDER BY kl.has_doi DESC, kl.work_id) AS rn
      FROM g JOIN kl ON kl.ta = g.ta LEFT JOIN w ON w.id = kl.work_id
    ),
    winners AS (SELECT * FROM sides WHERE rn = 1),
    pairs AS (
      SELECT s.ta, s.n_ids, s.n_doi, x.work_id AS winner_work_id, x.yr AS winner_yr, x.has_doi AS winner_has_doi, x.type AS winner_type,
             s.work_id AS loser_work_id, s.yr AS loser_yr, s.cites AS loser_cites, s.repo_only AS loser_repo_only,
             s.n_locations AS loser_locations, LENGTH(s.ta) AS key_len, s.type AS loser_type,
             CASE WHEN s.yr IS NULL OR x.yr IS NULL THEN 'unknown' WHEN s.yr = x.yr THEN 'same'
                  WHEN ABS(s.yr - x.yr) = 1 THEN 'pm1' ELSE 'gt1' END AS year_cls,
             (s.title_norm = x.title_norm AND s.title_norm <> '') AS full_title_same,   -- two untitled works don't agree (#1676)
             CASE WHEN size(array_union(s.title_tokens, x.title_tokens)) = 0 THEN 0.0
                  ELSE size(array_intersect(s.title_tokens, x.title_tokens)) / size(array_union(s.title_tokens, x.title_tokens)) END AS title_jaccard,
             (s.vol IS NOT NULL AND x.vol IS NOT NULL AND (s.vol <> x.vol OR (s.fp IS NOT NULL AND x.fp IS NOT NULL AND s.fp <> x.fp))) AS biblio_differs,
             (s.src IS NOT NULL AND s.src = x.src) AS src_same,
             CASE WHEN size(s.abs_tokens) >= 20 AND size(x.abs_tokens) >= 20
                  THEN size(array_intersect(s.abs_tokens, x.abs_tokens)) / size(array_union(s.abs_tokens, x.abs_tokens)) END AS abs_jaccard
      FROM sides s JOIN winners x ON x.ta = s.ta WHERE s.rn > 1
    ),
    tiered AS (
      SELECT p.*,
             CASE WHEN p.year_cls = 'gt1' THEN NULL
                  WHEN p.title_jaccard >= {TITLE_JACCARD_MIN} THEN 1
                  WHEN p.abs_jaccard >= {ABSTRACT_JACCARD_MIN} THEN 2 END AS tier,
             CASE WHEN p.loser_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other')
                    OR p.winner_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other') THEN 'junk_type'
                  WHEN (p.loser_type = 'book' AND p.winner_type IN ('book-chapter', 'article')) OR (p.winner_type = 'book' AND p.loser_type IN ('book-chapter', 'article')) THEN 'book_vs_part' END AS exclusion
      FROM pairs p
    ),
    held AS (
      SELECT t.*,
             CASE WHEN t.exclusion IS NOT NULL THEN t.exclusion
                  WHEN t.year_cls = 'gt1' THEN 'year_gap'
                  WHEN t.tier IS NULL THEN CASE WHEN t.abs_jaccard IS NOT NULL THEN 'doi_misassigned' ELSE 'title_differs_no_abstract' END
                  WHEN t.tier NOT IN ({', '.join(str(x) for x in sorted(TIERS)) or 'NULL'}) THEN CONCAT('tier_', t.tier, '_off')
                  END AS base_hold
      FROM tiered t
    )
    SELECT h.*, CAST(NULL AS STRING) AS rescue,
           CASE WHEN h.base_hold IS NOT NULL THEN h.base_hold
                WHEN EXISTS (SELECT 1 FROM winners x WHERE x.work_id = h.loser_work_id) THEN 'chained'
                END AS hold_reason
    FROM held h
    """


def exact_signature_class_sql():
    """Exact-signature class (oxjob #1256, 2026-09-26): live works whose records carry DIFFERENT title keys but agree
    exactly on normalized full title + publication year + at least one of {abstract (>= 400 normalized chars), ordered
    author surnames (>= 2 authors), source + volume + issue + first page, arXiv id}; groups of 2-3 per signature; at most
    one distinct DOI across the pair; types equal or both journal-ish. Blind-labelled 198 + 130 pairs: 97.9 % same before
    the holds below, 99.91 % on a fresh draw after them. Winner = the DOI-bearing side, else the lower id.
    Holds: biblio_differs, biblio_only_authors_disjoint, other_type (the three failure shapes of the first sample),
    pmid_conflict, multi_winner (a loser matched to two winners), chained, loser_key_shared (a loser record key also
    held by a third work, which could route the records there). Keys differ, so execute also re-keys the loser's
    record keys onto the winner (`<target>_wave<N>_aliases`); `ta` = 'sig:<winner id>' groups a winner's losers."""
    norm = "regexp_replace(lower({c}), '[^\\\\p{{L}}\\\\p{{N}}]', '')"
    surnames = "transform(authorships, a -> lower(regexp_replace(element_at(split(trim(a.author.display_name), ' '), -1), '[^\\\\p{L}]', '')))"
    journalish = "('article', 'review', 'other', 'paratext', 'editorial', 'letter')"
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    s AS (
      SELECT 'biblio' AS sn, id, concat_ws('|', primary_location.source.id, publication_year, lower(biblio.volume), lower(biblio.issue),
                                           lower(biblio.first_page), {norm.format(c='title')}) AS sig FROM live
        WHERE primary_location.source.id IS NOT NULL AND publication_year IS NOT NULL AND biblio.volume IS NOT NULL
          AND biblio.first_page IS NOT NULL AND length({norm.format(c='title')}) >= 15
      UNION ALL
      SELECT 'abstract', id, concat(publication_year, '|', sha2({norm.format(c='abstract')}, 256)) FROM live
        WHERE abstract IS NOT NULL AND publication_year IS NOT NULL AND length({norm.format(c='abstract')}) >= 400
      UNION ALL
      SELECT 'authors', id, concat_ws('|', publication_year, {norm.format(c='title')}, array_join({surnames}, ',')) FROM live
        WHERE publication_year IS NOT NULL AND size(authorships) >= 2 AND length({norm.format(c='title')}) >= 30
      UNION ALL
      SELECT 'arxiv', l.work_id, lower(regexp_replace(l.merge_key.arxiv, 'v[0-9]+$', '')) FROM {LM} l JOIN live ON live.id = l.work_id
        WHERE l.merge_key.arxiv IS NOT NULL AND l.work_id IS NOT NULL),
    g AS (SELECT sn, sig, collect_set(id) AS ids FROM s GROUP BY sn, sig HAVING size(collect_set(id)) BETWEEN 2 AND 3),
    p0 AS (SELECT sn, array_min(ids) AS a, b FROM g LATERAL VIEW explode(ids) e AS b WHERE b <> array_min(ids)),
    p AS (SELECT a, b, max(sn = 'biblio') AS s_biblio, max(sn = 'abstract') AS s_abstract, max(sn = 'authors') AS s_authors,
                 max(sn = 'arxiv') AS s_arxiv FROM p0 GROUP BY a, b),
    wf AS (SELECT id, regexp_replace(regexp_replace(lower(doi), '^https?://(dx\\\\.)?doi\\\\.org/', ''), '\\\\s', '') AS d,
                  publication_year AS yr, type, primary_location.source.id AS src, {norm.format(c='title')} AS tn,
                  biblio.volume AS vol, biblio.first_page AS fp, {surnames} AS fam, ids['pmid'] AS pmid,
                  COALESCE(cited_by_count, 0) AS cites FROM live),
    f AS (
      SELECT p.*, x.d AS da, y.d AS db, x.type AS ta_type, y.type AS tb_type, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
             x.tn = y.tn AS title_same, x.yr = y.yr AS year_same, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             (x.type = y.type OR (x.type IN {journalish} AND y.type IN {journalish})) AS type_ok,
             (x.vol IS NOT NULL AND y.vol IS NOT NULL AND (x.vol <> y.vol OR (x.fp IS NOT NULL AND y.fp IS NOT NULL AND x.fp <> y.fp))) AS biblio_differs,
             (size(x.fam) > 0 AND size(y.fam) > 0 AND size(array_intersect(x.fam, y.fam)) = 0) AS authors_disjoint,
             (x.pmid IS NOT NULL AND y.pmid IS NOT NULL AND x.pmid <> y.pmid) AS pmid_conflict,
             CASE WHEN x.type IN {journalish} THEN 'journalish' WHEN x.type = 'dissertation' THEN 'thesis' WHEN x.type = 'preprint' THEN 'preprint'
                  WHEN x.type = 'conference-paper' THEN 'conference' WHEN x.type IN ('book', 'book-chapter') THEN 'book' ELSE 'other_type' END AS tg,
             regexp_replace(x.tn, '[^\\\\p{{L}}]', '') = '' AS digit_title
      FROM p JOIN wf x ON x.id = p.a JOIN wf y ON y.id = p.b),
    r1 AS (
      SELECT *,
             -- winner = the DOI-bearing side, else the lower id (a < b by construction)
             {exact_signature_winner()}
      FROM f
      WHERE title_same AND year_same AND NOT digit_title
        AND (da IS NULL OR db IS NULL OR da = db)),""" + pair_class_tail(EXACT_SIGNATURE_SIGNALS, exact_signature_hold())


def pair_class_tail(signals, hold, group_scoped=False):
    """Shared tail of the pair classes (exact_signature, declared_version): `r1` (one row per pair with a, b, da, db, ya, yb,
    ca, cb, ta_type, tb_type, biblio_differs, src_same, winner_work_id, loser_work_id) -> the target's columns, with the
    mechanical holds (multi_winner, chained, loser_key_shared) available to `hold` as mu / wn / sh. `group_scoped`: one winner
    with many losers (version_group); a key is shared only when a work outside the winner's group holds it, and a shared
    title_author key only counts when the loser has a record with no doi / pmid / arxiv (a keyed record re-resolves on its own
    key, aliased to the winner; oxjob #1581: 2,174,287 of 2,186,331 title-key holds had none, Casey 2026-10-07)."""
    shared = f"""
    gw AS (SELECT DISTINCT winner_work_id AS anchor, loser_work_id AS id FROM r1
           UNION SELECT DISTINCT winner_work_id, winner_work_id FROM r1),
    keyless AS (SELECT DISTINCT r.loser_work_id FROM r1 r JOIN {LM} l ON l.work_id = r.loser_work_id
                WHERE NULLIF(l.merge_key.doi, '') IS NULL AND NULLIF(l.merge_key.pmid, '') IS NULL
                  AND (l.merge_key.arxiv IS NULL OR l.merge_key.arxiv IN ('arXiv:', ''))),
    shared AS (
      SELECT DISTINCT lk.loser_work_id FROM lkeys lk JOIN holders h ON h.col = lk.col AND h.k = lk.k
      WHERE NOT EXISTS (SELECT 1 FROM gw WHERE gw.anchor = lk.winner_work_id AND gw.id = h.id)
        AND (lk.col <> 'title_author' OR EXISTS (SELECT 1 FROM keyless kl WHERE kl.loser_work_id = lk.loser_work_id))),""" if group_scoped else """
    kc AS (SELECT col, k, COUNT(DISTINCT id) AS n, MIN(id) AS mn, MAX(id) AS mx FROM holders GROUP BY col, k),
    shared AS (
      SELECT DISTINCT lk.loser_work_id FROM lkeys lk JOIN kc ON kc.col = lk.col AND kc.k = lk.k
      WHERE kc.n > 2
         OR (kc.n = 2 AND NOT (kc.mn IN (lk.loser_work_id, lk.winner_work_id) AND kc.mx IN (lk.loser_work_id, lk.winner_work_id)))
         OR (kc.n = 1 AND kc.mn NOT IN (lk.loser_work_id, lk.winner_work_id))),"""
    return f"""
    lm AS (SELECT work_id, COUNT(*) AS n_locations,
                  MAX(CASE WHEN provenance NOT IN ('repo', 'repo_backfill') THEN 1 ELSE 0 END) = 0 AS repo_only
           FROM {LM} WHERE work_id IS NOT NULL GROUP BY work_id),
    -- the loser's record keys, as MapWorkIds will look them up after the unpin
    lkeys AS (
      SELECT DISTINCT x.loser_work_id, x.winner_work_id, kv.col, kv.k
      FROM (SELECT r.loser_work_id, r.winner_work_id, l.merge_key AS mk FROM r1 r JOIN {LM} l ON l.work_id = r.loser_work_id) x
      LATERAL VIEW explode(map('doi', NULLIF(x.mk.doi, ''), 'pmid', x.mk.pmid, 'arxiv', x.mk.arxiv,
                               'title_author', x.mk.title_author)) kv AS col, k
      WHERE kv.k IS NOT NULL),
    kin AS (SELECT DISTINCT col, k FROM lkeys),
    holders AS (
      SELECT 'doi' AS col, m.doi AS k, m.id FROM {MAP} m JOIN kin ON kin.col = 'doi' AND kin.k = m.doi
      UNION ALL SELECT 'pmid', m.pmid, m.id FROM {MAP} m JOIN kin ON kin.col = 'pmid' AND kin.k = m.pmid
      UNION ALL SELECT 'arxiv', m.arxiv, m.id FROM {MAP} m JOIN kin ON kin.col = 'arxiv' AND kin.k = m.arxiv
      UNION ALL SELECT 'title_author', m.title_author, m.id FROM {MAP} m JOIN kin ON kin.col = 'title_author' AND kin.k = m.title_author),{shared}
    multi AS (SELECT loser_work_id FROM r1 GROUP BY loser_work_id HAVING COUNT(DISTINCT winner_work_id) > 1),
    winners AS (SELECT DISTINCT winner_work_id FROM r1)
    SELECT concat('sig:', r.winner_work_id) AS ta, CAST(2 AS BIGINT) AS n_ids,
           CAST((r.da IS NOT NULL) OR (r.db IS NOT NULL) AS BIGINT) AS n_doi,
           r.winner_work_id,
           CASE WHEN r.winner_work_id = r.a THEN r.ya ELSE r.yb END AS winner_yr,
           CASE WHEN r.winner_work_id = r.a THEN r.da ELSE r.db END IS NOT NULL AS winner_has_doi,
           CASE WHEN r.winner_work_id = r.a THEN r.ta_type ELSE r.tb_type END AS winner_type,
           r.loser_work_id,
           CASE WHEN r.loser_work_id = r.a THEN r.ya ELSE r.yb END AS loser_yr,
           CASE WHEN r.loser_work_id = r.a THEN r.ca ELSE r.cb END AS loser_cites,
           COALESCE(lm.repo_only, FALSE) AS loser_repo_only, COALESCE(lm.n_locations, 0) AS loser_locations,
           CAST(NULL AS INT) AS key_len,
           CASE WHEN r.loser_work_id = r.a THEN r.ta_type ELSE r.tb_type END AS loser_type,
           'same' AS year_cls, TRUE AS full_title_same, 1.0D AS title_jaccard, r.biblio_differs, r.src_same,
           1 AS tier, CAST(NULL AS STRING) AS exclusion,
           {signals} AS signals,
           CAST(NULL AS STRING) AS base_hold, CAST(NULL AS STRING) AS rescue,
           {hold} AS hold_reason
    FROM r1 r
    LEFT JOIN lm ON lm.work_id = r.loser_work_id
    LEFT JOIN multi mu ON mu.loser_work_id = r.loser_work_id
    LEFT JOIN winners wn ON wn.winner_work_id = r.loser_work_id
    LEFT JOIN shared sh ON sh.loser_work_id = r.loser_work_id
    """

EXACT_SIGNATURE_SIGNALS = """concat_ws('+', CASE WHEN r.s_abstract THEN 'abstract' END, CASE WHEN r.s_authors THEN 'authors' END,
                          CASE WHEN r.s_biblio THEN 'biblio' END, CASE WHEN r.s_arxiv THEN 'arxiv' END)"""
EXACT_SIGNATURE_HOLD = """CASE WHEN NOT r.type_ok THEN 'version_types'
                WHEN r.biblio_differs THEN 'biblio_differs'
                WHEN r.s_biblio AND NOT (r.s_abstract OR r.s_authors OR r.s_arxiv) AND r.authors_disjoint THEN 'biblio_only_authors_disjoint'
                WHEN r.tg = 'other_type' THEN 'other_type'
                WHEN r.pmid_conflict THEN 'pmid_conflict'
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def declared_version_class_sql():
    """Declared-version class (oxjob #1256, 2026-09-28; Casey: a preprint and its published article are ONE work): an arXiv
    preprint work whose DataCite record declares `IsVersionOf` exactly one non-arXiv DOI, and the live work holding that DOI
    typed article / conference-paper / book-chapter. The published side always wins. Blind-labelled 150 pairs: normalized
    titles identical 100/100 same; titles differing 47/50 (one bad declaration: an author's unrelated earlier paper) ->
    held as `title_differs`. arXiv's own DOI is the loser's key, so execute re-keys it onto the winner like exact_signature;
    `ta` = 'ver:<winner id>'. Mechanical holds as exact_signature (a MAG-era arXiv record holding the same arXiv id makes
    a triple: loser_key_shared)."""
    norm = "regexp_replace(lower({c}), '[^\\\\p{{L}}\\\\p{{N}}]', '')"
    doi_clean = "regexp_replace(regexp_replace(lower(trim({c})), '^(https?://(dx\\\\.)?doi\\\\.org/|doi:)', ''), '[^a-z0-9./-]', '')"
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    rel AS (
      SELECT DISTINCT l.work_id AS a, {doi_clean.format(c='i.id')} AS target_doi
      FROM {LM} l LATERAL VIEW explode(l.ids) e AS i
      WHERE l.work_id IS NOT NULL AND l.provenance = 'datacite' AND l.native_id LIKE '10.48550/%'
        AND i.relationship = 'IsVersionOf' AND lower(COALESCE(i.namespace, 'doi')) = 'doi' AND lower(i.id) NOT LIKE '%10.48550/%'),
    one_target AS (SELECT a, MIN(target_doi) AS target_doi FROM rel GROUP BY a HAVING COUNT(DISTINCT target_doi) = 1),
    wf AS (SELECT id, {doi_clean.format(c='doi')} AS d, publication_year AS yr, type, primary_location.source.id AS src,
                  {norm.format(c='title')} AS tn, ids['pmid'] AS pmid, COALESCE(cited_by_count, 0) AS cites FROM live),
    r1 AS (
      SELECT x.id AS a, y.id AS b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
             x.type AS ta_type, y.type AS tb_type, FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             x.tn = y.tn AS title_same, (x.pmid IS NOT NULL AND y.pmid IS NOT NULL AND x.pmid <> y.pmid) AS pmid_conflict,
             y.id AS winner_work_id, x.id AS loser_work_id
      FROM one_target o JOIN wf x ON x.id = o.a JOIN wf y ON y.d = o.target_doi
      WHERE x.type = 'preprint' AND y.type IN ('article', 'conference-paper', 'book-chapter') AND x.id <> y.id),""" + pair_class_tail(DECLARED_VERSION_SIGNALS, DECLARED_VERSION_HOLD).replace("concat('sig:', r.winner_work_id)", "concat('ver:', r.winner_work_id)")

DECLARED_VERSION_SIGNALS = "'declared_is_version_of'"
DECLARED_VERSION_HOLD = """CASE WHEN NOT r.title_same THEN 'title_differs'
                WHEN r.pmid_conflict THEN 'pmid_conflict'
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def pair_list_class_sql():
    """Pair-list class (dedup charter § 3G, 2026-10-17): pairs a rule chose outside this notebook, from `pair_sql` (winner_work_id,
    loser_work_id, signals), e.g. an arXiv preprint work joining the journal article of a paper that also has a conference version
    (Casey 2026-10-17: the version the preprint declares, else the journal article). Both works must be live. Execute re-keys the
    loser's records onto the winner like declared_version; key sharing is group-scoped like crossref_preprint (a key also on the
    paper's conference work holds a loser only when the loser has a doi / pmid / arxiv-less record); `ta` = 'lst:<winner id>'."""
    if not PAIR_SQL:
        raise Exception("class_mode=pair_list needs pair_sql (winner_work_id, loser_work_id, signals)")
    doi_clean = "regexp_replace(regexp_replace(lower(trim({c})), '^(https?://(dx\\\\.)?doi\\\\.org/|doi:)', ''), '[^a-z0-9./-]', '')"
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    src AS (SELECT DISTINCT CAST(winner_work_id AS BIGINT) AS winner_work_id, CAST(loser_work_id AS BIGINT) AS loser_work_id,
                   CAST(signals AS STRING) AS signals FROM ({PAIR_SQL})),
    wf AS (SELECT id, {doi_clean.format(c='doi')} AS d, publication_year AS yr, type, primary_location.source.id AS src,
                  COALESCE(cited_by_count, 0) AS cites FROM live),
    r1 AS (
      SELECT x.id AS a, y.id AS b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
             x.type AS ta_type, y.type AS tb_type, FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             s.signals AS pair_signals, y.id AS winner_work_id, x.id AS loser_work_id
      FROM src s JOIN wf x ON x.id = s.loser_work_id JOIN wf y ON y.id = s.winner_work_id
      WHERE x.id <> y.id),""" + pair_class_tail("r.pair_signals", PAIR_LIST_HOLD, group_scoped=True).replace("concat('sig:', r.winner_work_id)", "concat('lst:', r.winner_work_id)")

PAIR_LIST_HOLD = """CASE WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def crossref_preprint_class_sql():
    """Crossref preprint class (oxjob #1099, 2026-10-07): the (preprint, article) DOI pairs Crossref declares in `relation`, typed
    posted-content/preprint -> journal-article in Crossref, on two live works. Winner = the article's work. Author tokens are
    computed once per work and joined (an inline arrays_overlap over two flatten(transform()) arrays gave run-varying wrong
    answers on the warehouse, 2026-10-07). Key sharing is group-scoped like version_group: an article with several declared
    preprints is one group, and a shared title key only holds a loser with a doi/pmid/arxiv-less record (the first stage held
    160,823 on title keys of other preprint versions, OSF placeholders and Figshare copies; the preprint's DOI alias wins first).
    Manual backfill waves only: new pairs merge every night in the preprint class of `Merge_Declared_Links` (notebooks/end2end/MergeDeclaredLinks),
    which reads the shared table `openalex.works.preprint_link_pairs` and holds on content (title / abstract), not authors (the array
    author test here gave run-varying answers in both directions, 2026-10-09)."""
    doi_clean = "regexp_replace(regexp_replace(lower(trim({c})), '^(https?://(dx\\\\.)?doi\\\\.org/|doi:)', ''), '[^a-z0-9./-]', '')"
    norm = "regexp_replace(lower({c}), '[^\\\\p{{L}}\\\\p{{N}}]', '')"
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    cr AS (SELECT native_id AS doi, relation FROM {CROSSREF_RAW}
           WHERE size(relation.`is-preprint-of`) > 0 OR size(relation.`has-preprint`) > 0),
    links AS (
      SELECT cr.doi AS pre_doi, {doi_clean.format(c='x.id')} AS pub_doi
      FROM cr LATERAL VIEW explode(relation.`is-preprint-of`) e AS x WHERE x.`id-type` = 'doi'
      UNION
      SELECT {doi_clean.format(c='x.id')}, cr.doi
      FROM cr LATERAL VIEW explode(relation.`has-preprint`) e AS x WHERE x.`id-type` = 'doi'),
    typed AS (
      SELECT DISTINCT k.pre_doi, k.pub_doi FROM links k
      JOIN {CROSSREF_RAW} p ON p.native_id = k.pre_doi AND p.type = 'posted-content' AND p.subtype = 'preprint'
      JOIN {CROSSREF_RAW} q ON q.native_id = k.pub_doi AND q.type = 'journal-article'
      WHERE k.pre_doi <> k.pub_doi),
    pins AS (SELECT native_id AS doi, work_id FROM {REGISTRY}
             WHERE provenance = 'crossref' AND native_id_namespace = 'doi' AND work_id IS NOT NULL),
    pw AS (SELECT DISTINCT p.work_id AS a, q.work_id AS b FROM typed t
           JOIN pins p ON p.doi = t.pre_doi JOIN pins q ON q.doi = t.pub_doi WHERE p.work_id <> q.work_id),
    ids AS (SELECT a AS id FROM pw UNION SELECT b FROM pw),
    wf AS (SELECT w.id, {doi_clean.format(c='w.doi')} AS d, w.publication_year AS yr, w.type, w.title,
                  w.primary_location.source.id AS src, {norm.format(c='w.title')} AS tn, COALESCE(w.cited_by_count, 0) AS cites,
                  array_distinct(flatten(transform(w.authorships,
                    ax -> filter(split(lower(ax.author.display_name), '[^\\\\p{{L}}]+'), tx -> length(tx) >= 3)))) AS toks
           FROM live w LEFT SEMI JOIN ids ON ids.id = w.id),
    r1 AS (
      SELECT x.id AS a, y.id AS b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
             x.type AS ta_type, y.type AS tb_type, FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             x.tn = y.tn AS title_same, size(x.toks) = 0 OR size(y.toks) = 0 AS no_authors,
             size(array_intersect(x.toks, y.toks)) > 0 AS author_overlap,
             y.title RLIKE '(?i)^\\\\s*(metadata correction|correction|erratum|corrigendum|addendum)([^a-z]|$)' AS correction_notice,
             (x.yr IS NOT NULL AND y.yr IS NOT NULL AND (y.yr - x.yr > 3 OR y.yr - x.yr < -1)) AS year_gap,
             y.id AS winner_work_id, x.id AS loser_work_id
      FROM pw JOIN wf x ON x.id = pw.a JOIN wf y ON y.id = pw.b),""" + pair_class_tail(CROSSREF_PREPRINT_SIGNALS, CROSSREF_PREPRINT_HOLD, group_scoped=True).replace("concat('sig:', r.winner_work_id)", "concat('pre:', r.winner_work_id)")

CROSSREF_PREPRINT_SIGNALS = """concat_ws('+', 'declared_preprint', CASE WHEN r.title_same THEN 'title' END, CASE WHEN r.author_overlap THEN 'author' END)"""
CROSSREF_PREPRINT_HOLD = """CASE WHEN r.correction_notice THEN 'correction_notice'
                WHEN r.tb_type NOT IN ('article', 'review', 'letter') THEN 'winner_type'
                WHEN r.year_gap THEN 'year_gap'
                WHEN r.no_authors AND NOT r.title_same THEN 'no_authors_title_differs'
                WHEN NOT r.no_authors AND NOT r.author_overlap THEN 'no_author_overlap'
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


TWO_DOI_DATA_PREFIXES = "6084|7910|5061|17632|17605|5281|25384|1594|48436"
TWO_DOI_NONPAPER = ("('dataset', 'software', 'collection', 'audiovisual', 'image', 'presentation', 'physicalobject', 'model', 'workflow', "
                    "'sound', 'interactiveresource', 'service', 'event', 'datapaper', 'computationalnotebook', 'outputmanagementplan', "
                    "'studyregistration', 'instrument')")
TWO_DOI_NONPAPER_TYPES = ("('dataset', 'other', 'peer-review', 'supplementary-materials', 'reference-entry', 'standard', 'paratext', 'software', "
                          "'erratum', 'retraction', 'grant', 'libguides', 'editorial', 'letter', 'review', 'book-review', "
                          "'study-registration')")  # oxjob #2063: registrations were 'other' / 'dataset' here before the new type


def build_two_doi_features():
    """two_doi_guarded (oxjob #1643): one row per (a, b) pair of the exactly-two-work title keys whose works both hold a DOI,
    in the four rule groups, with the evidence features and the rule hold. Materialized as `<target>_features` (the
    all-in-one statement is too big; every set comparison is explode + join, never arrays_overlap / array_intersect)."""
    feats = f"{TARGET}_features"
    clean = "regexp_replace({c}, '[^a-z0-9]', '')"
    spark.sql(f"""CREATE OR REPLACE TABLE {feats}_keys AS
      WITH live AS (SELECT w.id FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
      k AS (SELECT l.merge_key.title_author AS ta, l.work_id, array_sort(collect_set(lower(NULLIF(l.merge_key.doi, '')))) AS dois
            FROM {LM} l LEFT SEMI JOIN live ON live.id = l.work_id
            WHERE l.merge_key.title_author IS NOT NULL AND LENGTH(l.merge_key.title_author) > 20 {prior_exclusion()}
            GROUP BY 1, 2),
      g AS (SELECT ta FROM k GROUP BY ta HAVING COUNT(*) = 2 AND MIN(size(dois)) > 0)
      SELECT k.ta, MIN(k.work_id) AS a_id, MAX(k.work_id) AS b_id,
             min_by(k.dois, k.work_id) AS a_dois, max_by(k.dois, k.work_id) AS b_dois
      FROM k JOIN g ON g.ta = k.ta GROUP BY k.ta""")
    spark.sql(f"""CREATE OR REPLACE TABLE {feats}_strata AS
      WITH ea AS (SELECT ta, {clean.format(c='d')} AS c FROM {feats}_keys LATERAL VIEW explode(a_dois) e AS d),
      eb AS (SELECT ta, {clean.format(c='d')} AS c FROM {feats}_keys LATERAL VIEW explode(b_dois) e AS d),
      sh AS (SELECT DISTINCT ea.ta FROM ea JOIN eb ON eb.ta = ea.ta AND eb.c = ea.c),
      ids AS (SELECT a_id AS id FROM {feats}_keys UNION SELECT b_id FROM {feats}_keys),
      w AS (SELECT id, type, publication_year AS yr, title, primary_location.source.id AS src, primary_location.source.type AS st,
                   biblio.volume AS vol, biblio.issue AS iss, biblio.first_page AS fp
            FROM {WORKS} o LEFT SEMI JOIN ids ON ids.id = o.id),
      p AS (SELECT k.*, sh.ta IS NOT NULL AS share_doi,
                   wa.type AS a_type, wb.type AS b_type, wa.yr AS a_yr, wb.yr AS b_yr, wa.title AS a_title, wb.title AS b_title,
                   wa.src AS a_src, wb.src AS b_src, wa.st AS a_st, wb.st AS b_st, wa.vol AS a_vol, wb.vol AS b_vol,
                   wa.iss AS a_iss, wb.iss AS b_iss, wa.fp AS a_fp, wb.fp AS b_fp
            FROM {feats}_keys k LEFT JOIN sh ON sh.ta = k.ta JOIN w wa ON wa.id = k.a_id JOIN w wb ON wb.id = k.b_id)
      SELECT * FROM (
        SELECT p.*,
          CASE WHEN share_doi THEN '0'
               WHEN a_type IN {TWO_DOI_NONPAPER_TYPES} OR b_type IN {TWO_DOI_NONPAPER_TYPES} THEN NULL
               WHEN (a_type = 'preprint') <> (b_type = 'preprint') THEN '1'
               WHEN a_type <> b_type THEN NULL
               WHEN a_src = b_src AND a_yr = b_yr AND a_fp IS NOT NULL AND a_fp = b_fp THEN '2'
               WHEN a_src = b_src THEN NULL
               WHEN a_st = 'repository' OR b_st = 'repository' THEN '5' END AS s
        FROM p)
      WHERE s IS NOT NULL
        AND regexp_replace(lower(a_title), '[^a-z0-9]', '') = regexp_replace(lower(b_title), '[^a-z0-9]', '')
        AND NOT exists(concat(a_dois, b_dois), d -> d RLIKE '^10\\\\.({TWO_DOI_DATA_PREFIXES})/')""")
    spark.sql(f"""CREATE OR REPLACE TABLE {feats} AS
      WITH p AS (SELECT * FROM {feats}_strata),
      pp AS (SELECT DISTINCT a_id, b_id FROM p),
      ids AS (SELECT a_id AS id FROM pp UNION SELECT b_id FROM pp),
      w AS (SELECT o.id, o.authorships, o.abstract, COALESCE(o.cited_by_count, 0) AS cites FROM {WORKS} o LEFT SEMI JOIN ids ON ids.id = o.id),
      au AS (SELECT DISTINCT id, lower(regexp_replace(CASE WHEN x.author.display_name LIKE '%,%' THEN split(x.author.display_name, ',')[0]
                                                           ELSE element_at(split(trim(x.author.display_name), ' '), -1) END, '[^\\\\p{{L}}]', '')) AS t
             FROM (SELECT id, posexplode(authorships) AS (pos, x) FROM w) WHERE pos < 50),
      au2 AS (SELECT * FROM au WHERE t <> ''),
      ab AS (SELECT DISTINCT id, t FROM (SELECT id, explode(slice(split(regexp_replace(lower(abstract), '[^a-z0-9 ]', ' '), ' +'), 1, 200)) AS t
                                         FROM w WHERE abstract IS NOT NULL AND length(abstract) > 100) WHERE length(t) >= 4),
      an AS (SELECT id, COUNT(*) AS n FROM au2 GROUP BY id), bn AS (SELECT id, COUNT(*) AS n FROM ab GROUP BY id),
      ai AS (SELECT p.a_id, p.b_id, COUNT(*) AS inter FROM pp p JOIN au2 x ON x.id = p.a_id JOIN au2 y ON y.id = p.b_id AND y.t = x.t GROUP BY 1, 2),
      bi AS (SELECT p.a_id, p.b_id, COUNT(*) AS inter FROM pp p JOIN ab x ON x.id = p.a_id JOIN ab y ON y.id = p.b_id AND y.t = x.t GROUP BY 1, 2),
      fl AS (SELECT l.work_id,
                    MAX(CASE WHEN l.provenance = 'datacite' AND lower(l.raw_type) IN {TWO_DOI_NONPAPER} THEN 1 ELSE 0 END) = 1 AS dc_nonpaper,
                    MAX(CASE WHEN l.provenance = 'crossref' THEN 1 ELSE 0 END) = 1 AS has_crossref
             FROM {LM} l LEFT SEMI JOIN ids ON ids.id = l.work_id WHERE NULLIF(l.merge_key.doi, '') IS NOT NULL GROUP BY 1),
      bt AS (SELECT DISTINCT lower(trim(title)) AS t FROM openalex.system.bad_titles),
      f AS (
        SELECT p.*, wa.cites AS a_cites, wb.cites AS b_cites, COALESCE(fa.has_crossref, FALSE) AS a_crossref, COALESCE(fb.has_crossref, FALSE) AS b_crossref,
               ana.n AS a_au_n, anb.n AS b_au_n, COALESCE(ai.inter, 0) AS au_inter, bna.n AS a_ab_n, bnb.n AS b_ab_n,
               try_divide(COALESCE(ai.inter, 0), least(ana.n, anb.n)) AS au_ovl,
               CASE WHEN bna.n > 0 AND bnb.n > 0 THEN try_divide(COALESCE(bi.inter, 0), bna.n + bnb.n - COALESCE(bi.inter, 0)) END AS ab_jac,
               COALESCE(fa.dc_nonpaper, FALSE) OR COALESCE(fb.dc_nonpaper, FALSE) AS dc_nonpaper, bt.t IS NOT NULL AS bad_title
        FROM p JOIN w wa ON wa.id = p.a_id JOIN w wb ON wb.id = p.b_id
        LEFT JOIN an ana ON ana.id = p.a_id LEFT JOIN an anb ON anb.id = p.b_id
        LEFT JOIN bn bna ON bna.id = p.a_id LEFT JOIN bn bnb ON bnb.id = p.b_id
        LEFT JOIN ai ON ai.a_id = p.a_id AND ai.b_id = p.b_id LEFT JOIN bi ON bi.a_id = p.a_id AND bi.b_id = p.b_id
        LEFT JOIN fl fa ON fa.work_id = p.a_id LEFT JOIN fl fb ON fb.work_id = p.b_id
        LEFT JOIN bt ON bt.t = lower(trim(p.a_title))),
      h AS (
        SELECT f.*, {TWO_DOI_RULE_HOLD} AS rule_hold FROM f)
      -- a pair under several keys: one row, held if any of its key rows is held
      SELECT a_id, b_id, MIN(s) AS s, MIN(ta) AS ta, first(a_type) AS a_type, first(b_type) AS b_type, first(a_yr) AS a_yr, first(b_yr) AS b_yr,
             first(a_src) AS a_src, first(b_src) AS b_src, first(a_st) AS a_st, first(b_st) AS b_st, first(a_dois)[0] AS a_doi, first(b_dois)[0] AS b_doi,
             first(a_cites) AS a_cites, first(b_cites) AS b_cites, first(a_crossref) AS a_crossref, first(b_crossref) AS b_crossref,
             MAX(au_ovl) AS au_ovl, MAX(ab_jac) AS ab_jac,
             COALESCE(MIN(CASE WHEN rule_hold <> 'pass' THEN rule_hold END), 'pass') AS rule_hold
      FROM h GROUP BY a_id, b_id""")
    note(two_doi_features=feats, by_group=rows(f"SELECT s, rule_hold, COUNT(*) AS pairs FROM {feats} GROUP BY 1, 2 ORDER BY 1, 3 DESC"))


# the oxjob #1489 round-2 holds (990 blind pairs) + #1643's refinements (conference abstracts, DataCite non-paper records, AoM
# proceedings, bad titles; group 0: same type, no biblio conflict, no Cochrane update, years at most one apart)
TWO_DOI_RULE_HOLD = """CASE
  WHEN f.ab_jac IS NOT NULL AND f.ab_jac < 0.2 THEN 'abstracts_disagree'
  WHEN f.a_au_n > 0 AND f.b_au_n > 0 AND f.au_ovl < 0.5 THEN 'authors_disagree'
  WHEN f.s = '2' AND f.a_vol IS NOT NULL AND f.b_vol IS NOT NULL AND regexp_replace(f.a_vol, '[^0-9a-z]', '') <> regexp_replace(f.b_vol, '[^0-9a-z]', '') THEN 'volume_conflict'
  WHEN f.s = '2' AND f.a_type IN ('book-chapter', 'reference-entry') AND f.b_type IN ('book-chapter', 'reference-entry')
       AND split(f.a_dois[0], '/')[0] = split(f.b_dois[0], '/')[0] AND f.ab_jac IS NULL THEN 'same_registrant_chapters_no_abstract'
  WHEN f.s = '5' AND (f.a_yr IS NULL OR f.b_yr IS NULL OR abs(f.a_yr - f.b_yr) > 2) AND (f.ab_jac IS NULL OR f.ab_jac < 0.5) THEN 'repo_year_gap_no_abstract'
  WHEN f.s = '1' AND abs(f.a_yr - f.b_yr) > 3 AND (f.ab_jac IS NULL OR f.ab_jac < 0.5) THEN 'preprint_gap_no_abstract'
  WHEN f.a_au_n IS NULL AND f.b_au_n IS NULL AND f.ab_jac IS NULL THEN 'no_authors_no_abstract'
  WHEN f.s = '0' AND f.a_type <> f.b_type THEN 'type_differs'
  WHEN f.s = '0' AND ((f.a_vol IS NOT NULL AND f.b_vol IS NOT NULL AND regexp_replace(lower(f.a_vol), '[^0-9a-z]', '') <> regexp_replace(lower(f.b_vol), '[^0-9a-z]', ''))
                   OR (f.a_iss IS NOT NULL AND f.b_iss IS NOT NULL AND regexp_replace(lower(f.a_iss), '[^0-9a-z]', '') <> regexp_replace(lower(f.b_iss), '[^0-9a-z]', ''))
                   OR (f.a_fp IS NOT NULL AND f.b_fp IS NOT NULL AND regexp_replace(lower(f.a_fp), '[^0-9a-z]', '') <> regexp_replace(lower(f.b_fp), '[^0-9a-z]', ''))) THEN 'biblio_conflict'
  WHEN exists(concat(f.a_dois, f.b_dois), d -> d RLIKE '\\\\.pub[0-9]+$') THEN 'cochrane_update'
  WHEN f.s = '0' AND abs(f.a_yr - f.b_yr) > 1 THEN 'year_gap'
  WHEN 'conference-abstract' IN (f.a_type, f.b_type) AND f.a_type <> f.b_type THEN 'conference_abstract'
  WHEN exists(concat(f.a_dois, f.b_dois), d -> d LIKE '10.5465/ambpp%') THEN 'aom_proceedings'
  WHEN f.dc_nonpaper THEN 'datacite_nonpaper'
  WHEN f.bad_title THEN 'bad_title'
  ELSE 'pass' END"""


def two_doi_guarded_class_sql():
    """Two-DOI guarded class (oxjob #1643, 2026-10-11): an exactly-two-work title key where both works hold a DOI (the #880
    `n_doi <= 1` scope never touches it), in four guarded groups: 0 the same DOI after cleaning, 1 preprint vs published,
    2 same source + year + first page, 5 one side a repository. Base guards: the works' own normalized titles equal, no
    data-repository DOI prefix; rule holds in TWO_DOI_RULE_HOLD (blind-labelled: #1489 round 2, 898/900 merge on groups
    1/2/5; group 0 re-validated on its own draw). Features come from `build_two_doi_features` (`<target>_features`).
    Winner: the published side over the preprint, a non-repository primary source over a repository one, a Crossref record,
    more citations, the lower id. The loser's DOI stays findable on the winner as `locations[].doi` (#1573 / #1605); its record
    keys are re-keyed onto the winner at execute like exact_signature; `ta` = 'two:<winner id>'."""
    rank = "named_struct('pub', {x}_type <> 'preprint', 'nonrepo', COALESCE({x}_st, '') <> 'repository', 'crossref', {x}_crossref, 'cites', {x}_cites, 'low', -{x}_id)"
    return f"""
    WITH f AS (SELECT *, {rank.format(x='a')} > {rank.format(x='b')} AS a_wins FROM {TARGET}_features),
    r1 AS (
      SELECT a_id AS a, b_id AS b, a_doi AS da, b_doi AS db, a_yr AS ya, b_yr AS yb, a_cites AS ca, b_cites AS cb,
             a_type AS ta_type, b_type AS tb_type, FALSE AS biblio_differs, (a_src IS NOT NULL AND a_src = b_src) AS src_same,
             s, rule_hold, ab_jac, au_ovl,
             CASE WHEN a_wins THEN a_id ELSE b_id END AS winner_work_id, CASE WHEN a_wins THEN b_id ELSE a_id END AS loser_work_id
      FROM f),""" + pair_class_tail(TWO_DOI_SIGNALS, TWO_DOI_HOLD).replace("concat('sig:', r.winner_work_id)", "concat('two:', r.winner_work_id)")

TWO_DOI_SIGNALS = """concat_ws('+', concat('g', r.s), CASE WHEN r.ab_jac >= 0.5 THEN 'abstract' END, CASE WHEN r.au_ovl >= 0.5 THEN 'authors' END)"""
TWO_DOI_HOLD = """CASE WHEN r.rule_hold <> 'pass' THEN r.rule_hold
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def feed_twin_class_sql():
    """Feed-twin class (oxjob #1427, 2026-09-29): a feed record in scope whose Crossref twin (by DOI > article URL > title +
    year) sits on another live work. Measured on the #1404 OJS endpoints: 58K records; DOI twins 100 % the same article in
    samples, URL twins 99.06 % DOI-agreement on 268K pairs (49/50 blind), title twins 40/40. One row per (winner, loser)."""
    ukey = lambda c: (f"regexp_extract(regexp_replace(regexp_replace(lower({c}), '^https?://(www[.])?', ''), '/index[.]php/', '/'), "
                      "'^([^?#]*/article/view/[0-9]+)', 1)")
    dk = lambda c: f"NULLIF(regexp_replace(lower({c}), '[^a-z0-9./-]', ''), '')"
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    scope AS ({FEED_SCOPE_SQL}),
    feed AS (
      SELECT l.native_id, l.work_id, YEAR(l.published_date) AS yr, l.normalized_title AS nt, {dk('l.merge_key.doi')} AS dk,
             array_distinct(filter(transform(l.urls, u -> {ukey('u.url')}), x -> x <> '')) AS ukeys,
             regexp_extract(l.native_id, '^oai:([^:]+):', 1) IN ('ojs.pkp.sfu.ca', 'localhost', 'ojs.localhost', 'generic.eprints.org') AS default_host
      FROM {LM} l JOIN scope s ON s.endpoint_id = l.endpoint_id
      WHERE l.provenance IN ('repo', 'repo_backfill') AND l.work_id IS NOT NULL {prior_exclusion()}),
    crl AS (SELECT native_id, work_id, {dk('merge_key.doi')} AS dk, YEAR(published_date) AS yr, normalized_title AS nt
            FROM {LM} WHERE provenance = 'crossref' AND work_id IS NOT NULL),
    by_doi AS (SELECT dk, MIN(work_id) AS w FROM crl WHERE dk IS NOT NULL GROUP BY dk HAVING COUNT(DISTINCT work_id) = 1),
    cru AS (SELECT c.native_id, {ukey('c.resource.primary.URL')} AS ukey FROM {CROSSREF_RAW} c WHERE c.resource.primary.URL LIKE '%/article/view/%'),
    keyed AS (  -- a URL key counts only when exactly one DOI claims it
      SELECT cru.ukey, MIN(crl.work_id) AS w, MIN(crl.dk) AS dk, MIN(crl.yr) AS yr
      FROM cru JOIN crl ON crl.native_id = cru.native_id WHERE cru.ukey <> ''
      GROUP BY cru.ukey HAVING COUNT(DISTINCT crl.dk) = 1),
    fk AS (SELECT x.native_id, x.dk, x.yr, e.k AS ukey FROM (SELECT native_id, dk, yr, ukeys FROM feed) x LATERAL VIEW explode(x.ukeys) e AS k),
    blocked AS (  -- hosts whose URL keys disagree with their records' own DOIs on > 2 % of >= 20 pairs (renumbered in a migration)
      SELECT split_part(fk.ukey, '/', 1) AS host FROM fk JOIN keyed k ON k.ukey = fk.ukey WHERE fk.dk IS NOT NULL
      GROUP BY 1 HAVING COUNT(*) >= 20 AND COUNT_IF(k.dk <> fk.dk) > 0.02 * COUNT(*)),
    by_url AS (
      SELECT fk.native_id, MIN(k.w) AS w FROM fk JOIN keyed k ON k.ukey = fk.ukey AND k.yr = fk.yr
      LEFT ANTI JOIN blocked b ON b.host = split_part(fk.ukey, '/', 1)
      WHERE fk.dk IS NULL GROUP BY fk.native_id HAVING COUNT(DISTINCT k.w) = 1),
    by_title AS (SELECT nt, yr, MIN(work_id) AS w FROM crl WHERE length(nt) >= 40 AND yr IS NOT NULL
                 GROUP BY nt, yr HAVING COUNT(DISTINCT work_id) = 1),
    tw AS (
      SELECT f.work_id, f.default_host,
             CASE WHEN d.w IS NOT NULL THEN 1 WHEN u.w IS NOT NULL THEN 2 WHEN t.w IS NOT NULL THEN 3 END AS twin_rank,
             COALESCE(d.w, u.w, t.w) AS target
      FROM feed f LEFT JOIN by_doi d ON d.dk = f.dk LEFT JOIN by_url u ON u.native_id = f.native_id
      LEFT JOIN by_title t ON f.dk IS NULL AND length(f.nt) >= 40 AND t.nt = f.nt AND t.yr = f.yr),
    pairs AS (SELECT target AS a, work_id AS b, MIN(twin_rank) AS twin_rank, MAX(default_host) AS default_host
              FROM tw WHERE target IS NOT NULL AND target <> work_id GROUP BY target, work_id),
    pr AS (SELECT DISTINCT work_id FROM {LM} WHERE provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti') AND work_id IS NOT NULL),
    wf AS (SELECT id, lower(doi) AS d, publication_year AS yr, type, primary_location.source.id AS src, COALESCE(cited_by_count, 0) AS cites,
                  (title IS NULL OR trim(title) = '') AS no_title FROM live),
    r1 AS (
      SELECT p.a, p.b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb, x.type AS ta_type, y.type AS tb_type,
             FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             p.a AS winner_work_id, p.b AS loser_work_id, x.no_title AS winner_no_title,
             element_at(array('doi', 'url', 'title'), p.twin_rank) AS twin, p.default_host, (pr.work_id IS NOT NULL) AS loser_has_primary
      FROM pairs p JOIN wf x ON x.id = p.a JOIN wf y ON y.id = p.b LEFT JOIN pr ON pr.work_id = p.b),""" + pair_class_tail(FEED_TWIN_SIGNALS, FEED_TWIN_HOLD).replace("concat('sig:', r.winner_work_id)", "concat('twin:', r.winner_work_id)")

FEED_TWIN_SIGNALS = "r.twin"
FEED_TWIN_HOLD = """CASE WHEN r.default_host THEN 'default_oai_host'
                WHEN r.loser_has_primary THEN 'loser_has_primary'
                WHEN r.ya IS NOT NULL AND r.yb IS NOT NULL AND r.ya <> r.yb THEN 'year_differs'
                WHEN NOT COALESCE(lm.repo_only, FALSE) THEN 'loser_mixed'
                WHEN r.winner_no_title OR r.ta_type = 'paratext' THEN 'winner_junk'
                WHEN r.ta_type = 'preprint' THEN 'winner_preprint'
                WHEN r.twin = 'title' AND r.ta_type <> r.tb_type THEN 'title_type_differs'
                WHEN r.twin = 'title' AND (r.ta_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other')
                                           OR r.tb_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other')) THEN 'junk_type'
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def zenodo_twin_class_sql():
    """Zenodo-twin class (oxjob #1540, 2026-10-05; widened 2026-10-06 to every DataCite prefix): a live DataCite record whose `ids[]`
    declares `IsVersionOf` exactly one concept DOI, that concept DOI being a DataCite record on exactly one other live work. Zenodo
    and every other InvenioRDM instance (KTH 10.71775, ZD 25672) register the pair this way; arXiv records (10.48550) stay with the
    declared_version class. Winner = the version work, loser = the concept work (Casey 2026-10-05). One row per (winner, loser);
    a concept with several versions lists several winners and is held as multi_winner by the shared tail."""
    norm = "regexp_replace(lower({c}), '[^\\\\p{{L}}\\\\p{{N}}]', '')"
    doi_clean = "regexp_replace(regexp_replace(lower(trim({c})), '^(https?://(dx\\\\.)?doi\\\\.org/|doi:)', ''), '[^a-z0-9./-]', '')"
    scope = (f"(x.src IN (SELECT source_id FROM scope) OR y.src IN (SELECT source_id FROM scope))" if TWIN_SCOPE_SQL else "TRUE")
    scope_cte = f"scope AS ({TWIN_SCOPE_SQL})," if TWIN_SCOPE_SQL else ""
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    {scope_cte}
    dc AS (SELECT l.work_id, lower(l.native_id) AS doi, l.ids FROM {LM} l
           WHERE l.provenance = 'datacite' AND l.work_id IS NOT NULL AND lower(l.native_id) NOT LIKE '10.48550/%' {prior_exclusion()}),
    rel AS (SELECT DISTINCT d.work_id AS ver_work, {doi_clean.format(c='i.id')} AS concept_doi
            FROM dc d LATERAL VIEW explode(d.ids) e AS i
            WHERE i.relationship = 'IsVersionOf' AND lower(COALESCE(i.namespace, 'doi')) = 'doi' AND lower(i.id) NOT LIKE '%10.48550/%'),
    one AS (SELECT ver_work, MIN(concept_doi) AS concept_doi FROM rel GROUP BY ver_work HAVING COUNT(DISTINCT concept_doi) = 1),
    cw AS (SELECT doi, MIN(work_id) AS concept_work FROM dc GROUP BY doi HAVING COUNT(DISTINCT work_id) = 1),
    pairs AS (SELECT o.ver_work, cw.concept_work, o.concept_doi FROM one o JOIN cw ON cw.doi = o.concept_doi WHERE cw.concept_work <> o.ver_work),
    -- the concept work's other primary records: a Crossref record, or a DataCite record that is not the concept DOI itself
    lp AS (SELECT p.concept_work FROM pairs p JOIN {LM} l ON l.work_id = p.concept_work
           WHERE l.provenance = 'crossref' OR (l.provenance = 'datacite' AND lower(l.native_id) <> p.concept_doi) GROUP BY p.concept_work),
    wf AS (SELECT id, lower(doi) AS d, publication_year AS yr, type, CAST(regexp_extract(primary_location.source.id, '([0-9]+)$', 1) AS BIGINT) AS src,
                  {norm.format(c='title')} AS tn, (title IS NULL OR trim(title) = '') AS no_title, COALESCE(cited_by_count, 0) AS cites,
                  filter(split(lower(get(authorships, 0).author.display_name), '[^\\\\p{{L}}]+'), t -> length(t) >= 3) AS a1 FROM live),
    r1 AS (
      SELECT x.id AS a, y.id AS b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
             x.type AS ta_type, y.type AS tb_type, FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
             x.tn = y.tn AS title_same, (x.yr IS NOT NULL AND y.yr IS NOT NULL AND x.yr <> y.yr) AS year_differs,
             (size(x.a1) > 0 AND size(y.a1) > 0 AND NOT arrays_overlap(x.a1, y.a1)) AS author_differs,
             (lp.concept_work IS NOT NULL) AS loser_has_primary, x.no_title AS winner_no_title,
             (x.type IN ('dataset', 'software', 'supplementary-materials') OR y.type IN ('dataset', 'software', 'supplementary-materials')) AS dataset_software,
             x.id AS winner_work_id, y.id AS loser_work_id
      FROM pairs p JOIN wf x ON x.id = p.ver_work JOIN wf y ON y.id = p.concept_work LEFT JOIN lp ON lp.concept_work = p.concept_work
      WHERE {scope}),""" + pair_class_tail(ZENODO_TWIN_SIGNALS, ZENODO_TWIN_HOLD).replace("concat('sig:', r.winner_work_id)", "concat('zen:', r.winner_work_id)")

ZENODO_TWIN_SIGNALS = "'declared_is_version_of'"
ZENODO_TWIN_HOLD = """CASE WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN NOT r.title_same THEN 'title_differs'
                WHEN r.year_differs THEN 'year_differs'
                WHEN r.author_differs THEN 'author_differs'
                WHEN r.loser_has_primary THEN 'loser_has_primary'
                WHEN r.winner_no_title OR r.ta_type = 'paratext' THEN 'winner_junk'
                WHEN r.dataset_software THEN 'dataset_software'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def build_version_group_tables():
    """Version-group class (oxjob #1581, 2026-10-07): one work per concept DOI. Each live DataCite record's group is its single
    declared `IsVersionOf` DOI, else its DOI minus a `.vN` suffix (Figshare and portals declare nothing), else its own DOI; a group
    with two or more DOIs on two or more works merges onto the work holding the concept DOI's record. One row per (winner, loser).
    Materialized step by step as `<target>_vg_*` (oxjob #1672, 2026-10-13): as one statement Spark inlines every CTE at each use,
    and the 10-09 stage spent ~6 h of its 6.4 h planning a 1.2M-character plan while the executors sat idle."""
    vg = f"{TARGET}_vg"
    norm = "regexp_replace(lower({c}), '[^\\\\p{{L}}\\\\p{{N}}]', '')"
    doi_clean = "regexp_replace(regexp_replace(lower(trim({c})), '^(https?://(dx[.])?doi[.]org/|doi:)', ''), '[^a-z0-9./-]', '')"
    scope = (f"(x.src IN (SELECT source_id FROM scope) OR y.src IN (SELECT source_id FROM scope))" if TWIN_SCOPE_SQL else "TRUE")
    scope_cte = f"scope AS ({TWIN_SCOPE_SQL})," if TWIN_SCOPE_SQL else ""
    # the records of groups with two or more DOIs on two or more works; grp_how = the group's `how`
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_g AS
    WITH dc AS (SELECT l.work_id, lower(l.native_id) AS doi,
                  array_distinct(transform(filter(l.ids, i -> i.relationship = 'IsVersionOf' AND lower(COALESCE(i.namespace, 'doi')) = 'doi'
                                                   AND lower(i.id) NOT LIKE '%10.48550/%'), i -> {doi_clean.format(c='i.id')})) AS vof
           FROM {LM} l
           WHERE l.provenance = 'datacite' AND l.work_id IS NOT NULL AND lower(l.native_id) NOT LIKE '10.48550/%' {prior_exclusion()}),
    g AS (SELECT DISTINCT work_id, doi,
                 CASE WHEN size(vof) = 1 THEN vof[0] WHEN doi RLIKE '[.]v[0-9]+$' THEN regexp_replace(doi, '[.]v[0-9]+$', '') ELSE doi END AS grp,
                 CASE WHEN size(vof) = 1 THEN 'declared' WHEN doi RLIKE '[.]v[0-9]+$' THEN 'suffix' END AS how
          FROM dc),
    gs AS (SELECT grp, MAX(how) AS how FROM g GROUP BY grp HAVING COUNT(DISTINCT doi) > 1 AND COUNT(DISTINCT work_id) > 1)
    SELECT g.*, gs.how AS grp_how FROM g JOIN gs ON gs.grp = g.grp""")
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_anc0 AS
    SELECT grp, MIN(work_id) AS anchor, COUNT(DISTINCT work_id) AS n_anchor FROM {vg}_g WHERE doi = grp GROUP BY grp""")
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_rec AS
    SELECT gw.grp, gw.work_id, l.provenance, l.type, lower(l.native_id) AS nid, {norm.format(c='l.title')} AS tn, l.authors,
           gi.doi IS NOT NULL AS in_grp, lower(COALESCE(l.abstract, '')) RLIKE '{VERSION_GROUP_NOT_ARTICLE_ABSTRACT}' AS talk_like
    FROM (SELECT DISTINCT g.grp, g.work_id FROM {vg}_g g JOIN {vg}_anc0 anc0 ON anc0.grp = g.grp) gw
    JOIN {LM} l ON l.work_id = gw.work_id AND l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
    LEFT JOIN (SELECT DISTINCT grp, doi FROM {vg}_g) gi ON gi.grp = gw.grp AND gi.doi = lower(l.native_id)""")
    # article anchor (oxjob #1581 round 2, 2026-10-09): when one member holds the deposit's published article (one Crossref record
    # outside the group, titled as a group DataCite record, its first author among the group records' authors) and the concept
    # work holds none, the article's work is the anchor and the concept work joins it (the published side keeps its id). Not for
    # books, chapters or reviews, a DataCite thesis / conference / dataset record, or the supplement and derived-dataset registrants
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_anc AS
    WITH vg_rec AS (SELECT * FROM {vg}_rec),
    vg_w AS (SELECT grp, work_id,
                    COUNT(DISTINCT CASE WHEN provenance = 'crossref' AND NOT in_grp THEN nid END) AS n_cr,
                    COUNT(DISTINCT CASE WHEN provenance = 'datacite' AND NOT in_grp THEN nid END) AS n_dc_out,
                    MAX(CASE WHEN provenance = 'crossref' AND NOT in_grp THEN tn END) AS cr_tn,
                    MAX(CASE WHEN provenance = 'crossref' AND NOT in_grp THEN type END) AS cr_type
             FROM vg_rec GROUP BY grp, work_id),
    cand AS (SELECT a.grp, a.anchor, w.work_id AS article, w.cr_type, w.cr_tn
             FROM {vg}_anc0 a JOIN vg_w w ON w.grp = a.grp AND w.work_id <> a.anchor JOIN vg_w x ON x.grp = a.grp AND x.work_id = a.anchor
             WHERE a.n_anchor = 1 AND x.n_cr = 0 AND w.n_cr = 1 AND w.n_dc_out = 0
               AND w.cr_type NOT IN ('book', 'book-review', 'book-chapter', 'other', 'paratext')
               AND NOT EXISTS (SELECT 1 FROM vg_w o WHERE o.grp = a.grp AND o.n_cr > 0 AND o.work_id <> w.work_id)),
    cdc AS (SELECT c.grp, c.article, c.cr_type, c.cr_tn, r.type, r.nid, r.tn, r.authors, r.talk_like
            FROM cand c JOIN vg_rec r ON r.grp = c.grp AND r.work_id IN (c.anchor, c.article) AND r.provenance = 'datacite' AND r.in_grp),
    -- author tokens as rows: array set ops give run-varying answers in queries this size
    ctok AS (SELECT DISTINCT d.grp, d.article, t FROM cdc d LATERAL VIEW explode(d.authors) e AS au
             LATERAL VIEW explode(split(lower(coalesce(nullif(au.family, ''), au.name)), '[^\\\\p{{L}}]+')) e2 AS t WHERE length(t) >= 3),
    ftok AS (SELECT DISTINCT c.grp, c.article, t
             FROM cand c JOIN vg_rec r ON r.grp = c.grp AND r.work_id = c.article AND r.provenance = 'crossref' AND NOT r.in_grp
             LATERAL VIEW explode(split(lower(coalesce(nullif(get(r.authors, 0).family, ''), get(r.authors, 0).name)), '[^\\\\p{{L}}]+')) e AS t
             WHERE length(t) >= 3),
    title_ok AS (SELECT DISTINCT grp, article FROM cdc WHERE tn = cr_tn),
    author_ok AS (SELECT DISTINCT f.grp, f.article FROM ftok f JOIN ctok t ON t.grp = f.grp AND t.article = f.article AND t.t = f.t),
    not_text AS (SELECT DISTINCT grp, article FROM cdc
                 WHERE COALESCE(type, '') NOT IN ('article', 'preprint') AND COALESCE(type, '') <> cr_type
                    OR split_part(nid, '/', 1) IN {VERSION_GROUP_SUPPLEMENT_PREFIXES} OR talk_like),
    flip AS (SELECT c.grp, c.article FROM cand c
             LEFT SEMI JOIN title_ok o ON o.grp = c.grp AND o.article = c.article
             LEFT SEMI JOIN author_ok u ON u.grp = c.grp AND u.article = c.article
             LEFT ANTI JOIN not_text n ON n.grp = c.grp AND n.article = c.article)
    SELECT a.grp, COALESCE(f.article, a.anchor) AS anchor, a.n_anchor, f.article IS NOT NULL AS article_anchor
    FROM {vg}_anc0 a LEFT JOIN flip f ON f.grp = a.grp""")
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_r1 AS
    WITH {scope_cte}
    anc AS (SELECT * FROM {vg}_anc),
    g AS (SELECT * FROM {vg}_g),
    gs AS (SELECT DISTINCT grp, grp_how AS how FROM {vg}_g),
    mem AS (SELECT DISTINCT g.grp, g.work_id AS member FROM g JOIN anc ON anc.grp = g.grp WHERE g.work_id <> anc.anchor),
    wg AS (SELECT work_id, COUNT(DISTINCT grp) AS ng FROM (SELECT grp, anchor AS work_id FROM anc UNION SELECT grp, member FROM mem) GROUP BY work_id),
    -- the loser's other primary records: a Crossref or DataCite DOI outside its group (a Crossref record of a group DOI is
    -- the same registration twice: ICPSR registers its studies with both, oxjob #1581 round 2)
    mp AS (SELECT m.grp, m.member FROM mem m JOIN {LM} l ON l.work_id = m.member
           LEFT JOIN g ON g.grp = m.grp AND g.doi = lower(l.native_id)
           WHERE l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti') AND g.doi IS NULL GROUP BY m.grp, m.member),
    -- the loser carries a MAG / PubMed record titled unlike all its DataCite records: a legacy paper glued to a deposit
    -- (oxjob #1581 cited review: a 1979 PubMed paper with 1,340 cites under a 2026 Zenodo preprint)
    lg AS (SELECT m.grp, m.member FROM mem m JOIN {LM} l ON l.work_id = m.member
           WHERE l.provenance IN ('mag', 'pubmed') AND l.title IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM {LM} d WHERE d.work_id = m.member AND d.provenance = 'datacite'
                               AND {norm.format(c='d.title')} = {norm.format(c='l.title')})
           GROUP BY m.grp, m.member),
    ids AS (SELECT anchor AS id FROM anc UNION SELECT member FROM mem),
    live AS (SELECT w.* FROM {WORKS} w LEFT SEMI JOIN ids ON ids.id = w.id LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    wf AS (SELECT id, lower(doi) AS d, publication_year AS yr, type, CAST(regexp_extract(primary_location.source.id, '([0-9]+)$', 1) AS BIGINT) AS src,
                  {norm.format(c='title')} AS tn, (title IS NULL OR trim(title) = '') AS no_title, COALESCE(cited_by_count, 0) AS cites,
                  filter(split(lower(get(authorships, 0).author.display_name), '[^\\\\p{{L}}]+'), t -> length(t) >= 3) AS a1 FROM live)
    SELECT x.id AS a, y.id AS b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb,
           x.type AS ta_type, y.type AS tb_type, FALSE AS biblio_differs, (x.src IS NOT NULL AND x.src = y.src) AS src_same,
           gs.how, x.tn = y.tn AS title_same,
           NOT (size(x.a1) > 0 AND size(y.a1) > 0 AND NOT arrays_overlap(x.a1, y.a1)) AS author_ok,
           an.n_anchor > 1 AS concept_split, (wx.ng > 1 OR wy.ng > 1) AS multi_group, (mp.member IS NOT NULL) AS member_has_primary,
           (lg.member IS NOT NULL) AS legacy_mismatch,
           (x.type = 'software' OR y.type = 'software') AS software, x.no_title AS winner_no_title, an.article_anchor,
           x.id AS winner_work_id, y.id AS loser_work_id
    FROM mem m JOIN anc an ON an.grp = m.grp JOIN gs ON gs.grp = m.grp
    JOIN wf x ON x.id = an.anchor JOIN wf y ON y.id = m.member
    LEFT JOIN wg wx ON wx.work_id = x.id LEFT JOIN wg wy ON wy.work_id = y.id
    LEFT JOIN mp ON mp.grp = m.grp AND mp.member = m.member
    LEFT JOIN lg ON lg.grp = m.grp AND lg.member = m.member
    WHERE {scope}""")
    spark.sql(f"""CREATE OR REPLACE TABLE {vg}_t AS
    WITH r1 AS (SELECT * FROM {vg}_r1),""" + pair_class_tail(VERSION_GROUP_SIGNALS, version_group_hold(), group_scoped=True).replace("concat('sig:', r.winner_work_id)", "concat('vgr:', r.winner_work_id)"))


def version_group_class_sql():
    """The version-group pairs from `build_version_group_tables` (`<target>_vg_t`). No version cap since 2026-10-17 (Casey: #1673's
    locations_full holds any number of locations, the reason the 10-07 cap waited for)."""
    return f"SELECT * FROM {TARGET}_vg_t"
# registrants whose `.vN` / IsVersionOf records copy an article's title without being it: publisher supplement portals (figshare.com,
# Sage Journals Data) and ChecklistBank-style derived datasets (10.48580); never an article anchor (oxjob #1581 round 2)
VERSION_GROUP_SUPPLEMENT_PREFIXES = "('10.6084', '10.48580', '10.25384')"
# a deposit describing itself as a talk, slides, symposium abstract or technical report is not its article's copy (round 2 blind:
# 6 of 14 article-anchor misses, 0 of 186 same pairs)
VERSION_GROUP_NOT_ARTICLE_ABSTRACT = ('^(talk|presentation|poster|slides|keynote)\\\\b|talk presented|presented at|technical report|symposium'
                                      '|abstract id|^abstract: "|slide deck|webinar')

VERSION_GROUP_SIGNALS = """concat_ws('+', r.how, CASE WHEN r.title_same THEN 'title' END, CASE WHEN r.author_ok THEN 'author' END,
                                CASE WHEN r.article_anchor THEN 'article_anchor' END)"""
def version_group_hold():
    """In mode=stage, `release_hold=software` stages version_group without the software hold (Casey 2026-10-08: software
    releases of one concept merge too); every other hold still applies."""
    if MODE == "stage" and "software" in [h.strip() for h in RELEASE_HOLD.split(",")]:
        return VERSION_GROUP_HOLD.replace("                WHEN r.software THEN 'software'\n", "")
    return VERSION_GROUP_HOLD


VERSION_GROUP_HOLD = """CASE WHEN r.concept_split THEN 'concept_split'
                WHEN r.multi_group OR wn.winner_work_id IS NOT NULL THEN 'multi_group'
                WHEN r.software THEN 'software'
                WHEN r.member_has_primary THEN 'member_has_primary'
                WHEN r.legacy_mismatch THEN 'legacy_mismatch'
                WHEN r.winner_no_title THEN 'winner_junk'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def legacy_twin_class_sql():
    """Legacy-twin class (oxjob #1427, 2026-10-05, from #1546's QA round 2): a DOI-less feed-only work (every record repo, at least
    one from a feed endpoint in `feed_scope_sql`) beside a MAG-only legacy work on the same primary source with the same normalised
    title. Winner = the legacy work (it carries the citations), loser = the feed work; execute re-keys the feed record onto the legacy
    work. Sized 2026-10-05: 43,709 clean pairs on 1,506 sources, 41,827 citations on the winners; blind 50 and the 15 most-cited
    winners all the same article (oxjobs #1427 work/q45–q47). Holds: not_one_to_one, title_short (< 40 chars), year_differs
    (or unknown), type_differs, junk_type, plus the mechanical holds; `ta` = 'leg:<winner id>'."""
    return f"""
    WITH live AS (SELECT w.* FROM {WORKS} w LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = w.id),
    scope AS ({FEED_SCOPE_SQL}),
    feedw AS (SELECT DISTINCT l.work_id FROM {LM} l JOIN scope s ON s.endpoint_id = l.endpoint_id
              WHERE l.provenance IN ('repo', 'repo_backfill') AND l.work_id IS NOT NULL {prior_exclusion()}),
    lprov AS (SELECT l.work_id, MAX(CASE WHEN l.provenance NOT IN ('repo', 'repo_backfill') THEN 1 ELSE 0 END) AS has_nonrepo,
                     MAX(CASE WHEN NULLIF(l.merge_key.doi, '') IS NOT NULL THEN 1 ELSE 0 END) AS has_doi, MIN(l.normalized_title) AS nt
              FROM {LM} l LEFT SEMI JOIN feedw f ON f.work_id = l.work_id GROUP BY l.work_id),
    L AS (SELECT w.id, w.primary_location.source.id AS src, p.nt FROM live w JOIN lprov p ON p.work_id = w.id
          WHERE p.has_nonrepo = 0 AND p.has_doi = 0 AND w.primary_location.source.id IS NOT NULL AND p.nt IS NOT NULL AND p.nt <> ''),
    srcs AS (SELECT DISTINCT src FROM L),
    Wc AS (SELECT w.id FROM live w JOIN srcs ON srcs.src = w.primary_location.source.id),
    wprov AS (SELECT l.work_id, MAX(CASE WHEN l.provenance <> 'mag' THEN 1 ELSE 0 END) AS has_nonmag,
                     MIN(CASE WHEN l.provenance = 'mag' THEN l.normalized_title END) AS nt
              FROM {LM} l LEFT SEMI JOIN Wc ON Wc.id = l.work_id GROUP BY l.work_id),
    W AS (SELECT w.id, w.primary_location.source.id AS src, wp.nt FROM live w JOIN wprov wp ON wp.work_id = w.id
          WHERE wp.has_nonmag = 0 AND wp.nt IS NOT NULL AND wp.nt <> ''),
    pairs AS (SELECT W.id AS a, L.id AS b, length(L.nt) AS tl FROM L JOIN W ON W.src = L.src AND W.nt = L.nt),
    nl AS (SELECT b, COUNT(*) AS n FROM pairs GROUP BY b),
    nw AS (SELECT a, COUNT(*) AS n FROM pairs GROUP BY a),
    wf AS (SELECT id, lower(doi) AS d, publication_year AS yr, type, COALESCE(cited_by_count, 0) AS cites FROM live),
    r1 AS (
      SELECT p.a, p.b, x.d AS da, y.d AS db, x.yr AS ya, y.yr AS yb, x.cites AS ca, y.cites AS cb, x.type AS ta_type, y.type AS tb_type,
             FALSE AS biblio_differs, TRUE AS src_same,
             p.a AS winner_work_id, p.b AS loser_work_id,
             (p.tl < 40) AS title_short, (nl.n > 1 OR nw.n > 1) AS not_one_to_one
      FROM pairs p JOIN wf x ON x.id = p.a JOIN wf y ON y.id = p.b JOIN nl ON nl.b = p.b JOIN nw ON nw.a = p.a),""" + pair_class_tail(LEGACY_TWIN_SIGNALS, LEGACY_TWIN_HOLD).replace("concat('sig:', r.winner_work_id)", "concat('leg:', r.winner_work_id)")

LEGACY_TWIN_SIGNALS = "'legacy_mag'"
LEGACY_TWIN_HOLD = """CASE WHEN r.not_one_to_one THEN 'not_one_to_one'
                WHEN r.title_short THEN 'title_short'
                WHEN r.ya IS NULL OR r.yb IS NULL OR r.ya <> r.yb THEN 'year_differs'
                WHEN r.ta_type <> r.tb_type THEN 'type_differs'
                WHEN r.ta_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other')
                     OR r.tb_type IN ('book-review', 'letter', 'editorial', 'erratum', 'paratext', 'review', 'other') THEN 'junk_type'
                WHEN mu.loser_work_id IS NOT NULL THEN 'multi_winner'
                WHEN wn.winner_work_id IS NOT NULL THEN 'chained'
                WHEN sh.loser_work_id IS NOT NULL THEN 'loser_key_shared'
                END"""


def is_preprint_pair(a, b):
    return f"(({a} = 'preprint' AND {b} IN {PUBLISHED_TYPES}) OR ({b} = 'preprint' AND {a} IN {PUBLISHED_TYPES}))"


def title_key_sides():
    """Winner = the DOI-bearing work, else the lowest id; under preprint_is_same a key holding a preprint is won by its published side."""
    if not PREPRINT_IS_SAME:
        return """sides AS (
      SELECT k.ta, g.n_ids, g.n_doi, k.work_id, k.has_doi, k.repo_only, k.n_locations, w.yr, w.type, w.title_norm, w.title_tokens, w.src, w.vol, w.fp, w.cites, w.abs_tokens,
             ROW_NUMBER() OVER (PARTITION BY k.ta ORDER BY k.has_doi DESC, k.work_id) AS rn
      FROM g JOIN k ON k.ta = g.ta
      LEFT JOIN w ON w.id = k.work_id
      WHERE g.n_doi <= 1
    )"""
    return f"""sides0 AS (
      SELECT k.ta, g.n_ids, g.n_doi, k.work_id, k.has_doi, k.repo_only, k.n_locations, w.yr, w.type, w.title_norm, w.title_tokens, w.src, w.vol, w.fp, w.cites, w.abs_tokens,
             MAX(CASE WHEN w.type = 'preprint' THEN 1 ELSE 0 END) OVER (PARTITION BY k.ta) AS key_has_preprint
      FROM g JOIN k ON k.ta = g.ta
      LEFT JOIN w ON w.id = k.work_id
      WHERE g.n_doi <= 1
    ),
    sides AS (
      SELECT * EXCEPT (key_has_preprint),
             ROW_NUMBER() OVER (PARTITION BY ta ORDER BY CASE WHEN key_has_preprint = 1 AND type IN {PUBLISHED_TYPES} THEN 0 ELSE 1 END,
                                                        has_doi DESC, work_id) AS rn
      FROM sides0
    )"""


def preprint_pair_not_excluded(p):
    """under preprint_is_same a preprint + its published version is one work: no exclusion (the tiers still apply)"""
    return f"                  WHEN {is_preprint_pair(f'{p}.loser_type', f'{p}.winner_type')} THEN NULL\n" if PREPRINT_IS_SAME else ""


def preprint_rescue_pred(h):
    return is_preprint_pair(f"{h}.loser_type", f"{h}.winner_type") if PREPRINT_IS_SAME else "FALSE"


def exact_signature_winner():
    if not PREPRINT_IS_SAME:
        return """CASE WHEN db IS NOT NULL AND da IS NULL THEN b ELSE a END AS winner_work_id,
             CASE WHEN db IS NOT NULL AND da IS NULL THEN a ELSE b END AS loser_work_id"""
    pa = f"(ta_type = 'preprint' AND tb_type IN {PUBLISHED_TYPES})"
    pb = f"(tb_type = 'preprint' AND ta_type IN {PUBLISHED_TYPES})"
    return f"""CASE WHEN {pa} THEN b WHEN {pb} THEN a WHEN db IS NOT NULL AND da IS NULL THEN b ELSE a END AS winner_work_id,
             CASE WHEN {pa} THEN a WHEN {pb} THEN b WHEN db IS NOT NULL AND da IS NULL THEN a ELSE b END AS loser_work_id"""


def exact_signature_hold():
    if not PREPRINT_IS_SAME:
        return EXACT_SIGNATURE_HOLD
    return EXACT_SIGNATURE_HOLD.replace("CASE WHEN NOT r.type_ok THEN 'version_types'",
                                        f"CASE WHEN NOT r.type_ok AND NOT {is_preprint_pair('r.ta_type', 'r.tb_type')} THEN 'version_types'", 1)


def prior_exclusion():
    """anti-join every prior target's executed losers (and their winners' losers) so a re-stage never re-lists them"""
    return " ".join(f"AND NOT EXISTS (SELECT 1 FROM {t} p WHERE p.executed_at IS NOT NULL AND p.loser_work_id = work_id)" for t in PRIOR_TARGETS)


def wave_pred():
    return f"t.wave = {WAVE} AND t.hold_reason IS NULL AND t.executed_at IS NULL"


def repoint_pairs(extra=""):
    """ONE winner per executed loser (a loser under two keys can list two winners; MERGE needs a single source row per
    target row): the lowest winner id, which is what MIN(id) resolution picks too. A winner merged away since (the
    nightly preprint merge runs before the morning repoints) hands on to its own latest winner."""
    return f"""(SELECT t.loser_work_id, MIN(COALESCE(m.winner_work_id, t.winner_work_id)) AS winner_work_id FROM {TARGET} t
                LEFT JOIN (SELECT loser_work_id, MAX_BY(winner_work_id, merged_at) AS winner_work_id FROM {MERGED}
                           WHERE source <> '{TARGET}' GROUP BY loser_work_id) m ON m.loser_work_id = t.winner_work_id
                WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL {extra} GROUP BY t.loser_work_id)"""


def print_waves(table):
    for r in rows(f"""SELECT wave, hold_reason, COUNT(*) AS losers, COUNT(DISTINCT ta) AS keys, COUNT(DISTINCT winner_work_id) AS winners,
                             SUM(loser_locations) AS locations, SUM(CASE WHEN loser_cites > 0 THEN 1 ELSE 0 END) AS cited_losers,
                             SUM(loser_cites) AS cites, SUM(CASE WHEN executed_at IS NOT NULL THEN 1 ELSE 0 END) AS executed
                      FROM {table} GROUP BY 1, 2 ORDER BY 1 NULLS LAST, 2 NULLS FIRST"""):
        print(r)

def record_merges(scope_sql):
    """Write (loser -> winner) into the durable merged_work_ids table (idempotent). MapWorkIds' legacy adoption
    (mag id / PMH crosswalk) redirects through it, so a merged loser can never be resurrected by its own legacy
    record (35,035 came back that way on 2026-09-25 before this existed)."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {MERGED} (loser_work_id BIGINT NOT NULL, winner_work_id BIGINT NOT NULL,
                  merged_at TIMESTAMP NOT NULL, source STRING) CLUSTER BY (loser_work_id)""")
    n = spark.sql(f"""MERGE INTO {MERGED} m
                      USING (SELECT DISTINCT t.loser_work_id, t.winner_work_id, MIN(t.executed_at) AS merged_at, '{TARGET}' AS source
                             FROM {scope_sql} GROUP BY t.loser_work_id, t.winner_work_id) s
                        ON m.loser_work_id = s.loser_work_id AND m.winner_work_id = s.winner_work_id
                      WHEN NOT MATCHED THEN INSERT *""").collect()[0].num_inserted_rows
    note(merged_work_ids_recorded=n)
    return n

# oxjob #2121: profile cleanup runs that took an author off a work on purpose (work_id, author id); the carry must not put
# them back from a loser that kept them. A missing table is skipped.
CLEANUP_REMOVAL_LOGS = [
    ("openalex.authors.oxjob1369_rm_prestate_oxjob1369_unmix_v1", "author_id"),
    ("openalex.authors.oxjob1369_rm_prestate_oxjob1369_unmix_v2", "author_id"),
    ("openalex.authors.oxjob2186_namefix_log", "old_author_id"),
    ("openalex.authors.oxjob2186_orcid_blank_log", "old_author_id"),
    ("openalex.authors.oxjob2813_identical_log", "old_author_id"),
]
WORK_AUTHORS = "openalex.works.work_authors"
WORK_AUTHORS_CURATED = "openalex.works.work_authors_curated"
WORKS_BASE = "openalex.works.openalex_works_base"


def carry_authors_plan(pairs_sql):
    """oxjob #2121: build CARRY, one row per empty byline seat of a winner in `pairs_sql` (loser_work_id, winner_work_id), with
    the author it would take from a loser and a status ('carry' or the guard that stops it). Reads only; writes CARRY."""
    removed = " UNION ALL ".join(f"SELECT work_id, {col} AS author_id FROM {t}" for t, col in CLEANUP_REMOVAL_LOGS
                                 if spark.catalog.tableExists(t)) or "SELECT CAST(NULL AS BIGINT) AS work_id, CAST(NULL AS BIGINT) AS author_id"
    ORCID_RE = "'([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9x])'"
    fold = "'ÁÀÂÄÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕØÚÙÛÜÝáàâäãåçéèêëíìîïñóòôöõøúùûüýÿ', 'AAAAAACEEEEIIIINOOOOOOUUUUYaaaaaaceeeeiiiinoooooouuuuyy'"
    particles = "array('de', 'da', 'do', 'dos', 'das', 'del', 'della', 'van', 'von', 'der', 'den', 'la', 'le', 'di', 'du', 'y', 'e', 'jr', 'junior', 'sr', 'filho', 'neto')"
    toks = lambda col: f"filter(split(regexp_replace(lower(translate({col}, {fold})), '[^a-z]+', ' '), ' '), t -> t <> '' AND NOT array_contains({particles}, t))"
    spark.sql(f"""CREATE OR REPLACE TABLE {CARRY} AS
        WITH p AS (SELECT DISTINCT loser_work_id, winner_work_id FROM ({pairs_sql})),
        b AS (SELECT id AS work_id, authorships FROM {WORKS_BASE} WHERE id IN (SELECT winner_work_id FROM p)),
        seats AS (   -- the winners' empty byline seats, keyed on the BYLINE's name at the seat (CreateWorkAuthorships binds by position)
          SELECT v.work_id, v.author_sequence, v.author_id AS served_id, v.raw_author_name AS seat_name,
                 get(b.authorships, CAST(v.author_sequence AS INT)).raw_author_name AS raw_author_name,
                 regexp_extract(lower(get(b.authorships, CAST(v.author_sequence AS INT)).raw_orcid), {ORCID_RE}, 1) AS seat_orcid,
                 size(b.authorships) AS byline
          FROM {WORK_AUTHORS_CURATED} v
          JOIN {WORK_AUTHORS} w ON w.work_id = v.work_id AND w.author_sequence = v.author_sequence
          JOIN b ON b.work_id = v.work_id AND v.author_sequence < size(b.authorships)
          WHERE w.author_id IS NULL),
        succ AS (
          SELECT m.id, m.merge_into_id FROM openalex.authors.merged_author_ids m
          JOIN openalex.authors.authors a ON a.id = m.merge_into_id
          QUALIFY row_number() OVER (PARTITION BY m.id ORDER BY m.merge_date DESC, m.merge_into_id) = 1),
        ls AS (      -- the losers' bound seats as users saw them, a merged profile resolved to its live successor
          SELECT p.winner_work_id AS work_id, v.work_id AS loser_work_id, v.author_sequence AS loser_seq, n.match_key,
                 coalesce(succ.merge_into_id, v.author_id) AS author_id
          FROM p JOIN {WORK_AUTHORS_CURATED} v ON v.work_id = p.loser_work_id
          LEFT JOIN openalex.authors.author_names n ON n.raw_author_name = trim(v.raw_author_name)
          LEFT JOIN succ ON succ.id = v.author_id
          WHERE v.author_id IS NOT NULL AND p.winner_work_id IN (SELECT work_id FROM seats)),
        c AS (
          SELECT s.work_id, s.author_sequence, s.raw_author_name, s.served_id, s.seat_orcid, s.byline, n.match_key, n.parse_v27.kind AS name_kind,
                 sn.match_key AS seat_key, array_sort(collect_set(ls.author_id)) AS ids,
                 min(ls.loser_work_id) AS loser_work_id, min_by(ls.loser_seq, ls.loser_work_id) AS loser_seq
          FROM seats s
          LEFT JOIN openalex.authors.author_names n ON n.raw_author_name = trim(s.raw_author_name)
          LEFT JOIN openalex.authors.author_names sn ON sn.raw_author_name = trim(s.seat_name)
          LEFT JOIN ls ON ls.work_id = s.work_id AND ls.match_key = n.match_key
          GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9),
        d AS (SELECT c.*, CASE WHEN size(ids) = 1 THEN ids[0] END AS author_id FROM c),
        dup AS (     -- one author on two empty seats of a winner, or already serving another seat of it
          SELECT work_id, author_id FROM d WHERE author_id IS NOT NULL GROUP BY 1, 2 HAVING count(*) > 1
          UNION
          SELECT d.work_id, d.author_id FROM d JOIN {WORK_AUTHORS_CURATED} v ON v.work_id = d.work_id AND v.author_id = d.author_id),
        rm AS (SELECT DISTINCT work_id, author_id FROM openalex.works.work_author_remove_curations
               WHERE work_id IN (SELECT work_id FROM seats)),
        cr AS (SELECT DISTINCT work_id, author_id FROM ({removed}) WHERE work_id IN (SELECT work_id FROM seats)),
        gone AS (SELECT DISTINCT author_id FROM openalex.authors.deleted_authors),
        oc AS (      -- the seat prints an ORCID and the profile holds a different one (a namesake copied from the loser, #2121)
          SELECT d.work_id, d.author_sequence FROM d JOIN openalex.authors.openalex_authors a ON a.id = d.author_id
          WHERE nullif(d.seat_orcid, '') IS NOT NULL
            AND nullif(regexp_extract(lower(a.orcid), {ORCID_RE}, 1), '') IS NOT NULL
            AND regexp_extract(lower(a.orcid), {ORCID_RE}, 1) <> d.seat_orcid
            AND NOT array_contains(transform(coalesce(a.observed_orcids, array()), o -> regexp_extract(lower(o), {ORCID_RE}, 1)), d.seat_orcid)),
        nm AS (      -- every token of the shorter name is in the longer one, or an initial of it; under 2 Latin tokens: no check.
                     -- The API display name first: authors.authors often holds an initials form ("K. Clark" for Kierstin A. Clark)
          SELECT d.work_id, d.author_sequence, coalesce(o.display_name, a.display_name) AS profile_name,
                 {toks('d.raw_author_name')} AS ta, {toks("split_part(coalesce(o.display_name, a.display_name), ';', 1)")} AS tb
          FROM d JOIN openalex.authors.authors a ON a.id = d.author_id
          LEFT JOIN openalex.authors.openalex_authors o ON o.id = d.author_id),
        aw AS (      -- the profiles' other live works (merged-away copies and this wave's losers left out)
          SELECT wa.author_id, wa.work_id FROM {WORK_AUTHORS} wa
          LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = wa.work_id
          LEFT ANTI JOIN p ON p.loser_work_id = wa.work_id
          WHERE wa.author_id IN (SELECT author_id FROM d WHERE author_id IS NOT NULL)),
        own AS (SELECT DISTINCT author_id FROM aw),   -- profiles NOT in own empty tonight (merge fallout): judged 98% as they are
        ev AS (      -- evidence a live profile is the seat's person (#2121 judge v1: namesakes copied from the loser)
          SELECT d.work_id, d.author_sequence,
                 size(coalesce(get(w.authorships, CAST(d.author_sequence AS INT)).institutions, array())) > 0
                   AND NOT arrays_overlap(
                     array_distinct(flatten(transform(get(w.authorships, CAST(d.author_sequence AS INT)).institutions,
                       i -> concat(array(i.id), coalesce(i.lineage, array()))))),
                     array_distinct(flatten(transform(coalesce(o.affiliations, array()),
                       x -> concat(array(x.institution.id), coalesce(x.institution.lineage, array())))))) AS inst_conflict,
                 size(coalesce(o.topics, array())) > 0
                   AND NOT arrays_overlap(
                     array_distinct(concat(array(w.primary_topic.subfield.id), transform(coalesce(w.topics, array()), t -> t.subfield.id))),
                     array_distinct(transform(o.topics, t -> t.subfield.id))) AS subfield_miss
          FROM d JOIN {WORKS} w ON w.id = d.work_id
          JOIN openalex.authors.openalex_authors o ON o.id = d.author_id
          WHERE d.author_id IN (SELECT author_id FROM own)),
        cw AS (      -- coauthors on papers of at most 100 authors: bound on the winner's other seats or the source loser's
          SELECT DISTINCT d.work_id, d.author_sequence, d.author_id AS a, v.author_id AS c
          FROM d JOIN {WORK_AUTHORS_CURATED} v ON (v.work_id = d.work_id OR v.work_id = d.loser_work_id)
          WHERE d.byline <= 100 AND d.author_id IN (SELECT author_id FROM own)
            AND v.author_id IS NOT NULL AND v.author_id <> d.author_id),
        sh AS (      -- (profile, coauthor) pairs that share another live work
          SELECT DISTINCT x.a, x.c FROM (SELECT DISTINCT a, c FROM cw) x
          JOIN aw ON aw.author_id = x.a
          JOIN {WORK_AUTHORS} wc ON wc.work_id = aw.work_id AND wc.author_id = x.c),
        co AS (SELECT cw.work_id, cw.author_sequence, count(*) AS n_coauthors, count(sh.c) AS n_shared
               FROM cw LEFT JOIN sh ON sh.a = cw.a AND sh.c = cw.c GROUP BY 1, 2)
        SELECT d.work_id, d.author_sequence, d.raw_author_name, d.author_id, d.ids, d.loser_work_id, d.loser_seq, nm.profile_name,
          CASE WHEN d.served_id IS NOT NULL THEN 'claim_serves'
               WHEN d.match_key IS NULL THEN 'unparsed_name'
               WHEN NOT (d.seat_key <=> d.match_key) THEN 'seat_out_of_sync'
               WHEN size(d.ids) = 0 THEN 'no_match'
               WHEN size(d.ids) > 1 THEN 'conflict'
               WHEN NOT (d.name_kind <=> 'person') THEN 'not_a_person'
               WHEN dup.author_id IS NOT NULL THEN 'author_twice'
               WHEN rm.author_id IS NOT NULL THEN 'removed_by_user'
               WHEN cr.author_id IS NOT NULL THEN 'cleanup_removed'
               WHEN nm.work_id IS NULL OR gone.author_id IS NOT NULL THEN 'profile_gone'
               WHEN oc.work_id IS NOT NULL THEN 'orcid_conflict'
               WHEN NOT (size(nm.ta) < 2 OR size(nm.tb) < 2 OR forall(CASE WHEN size(nm.ta) <= size(nm.tb) THEN nm.ta ELSE nm.tb END,
                     x -> exists(CASE WHEN size(nm.ta) <= size(nm.tb) THEN nm.tb ELSE nm.ta END,
                       y -> y = x OR (length(y) = 1 AND y = substr(x, 1, 1)) OR (length(x) = 1 AND x = substr(y, 1, 1))))) THEN 'name_conflict'
               WHEN ev.inst_conflict THEN 'inst_conflict'
               WHEN ev.subfield_miss THEN 'subfield_miss'
               WHEN d.byline <= 100 AND own.author_id IS NOT NULL AND NOT coalesce(co.n_shared * 2 >= co.n_coauthors AND co.n_coauthors > 0, false)
                 THEN 'weak_coauthor'
               ELSE 'carry' END AS status,
          current_timestamp() AS planned_at
        FROM d
        LEFT JOIN dup ON dup.work_id = d.work_id AND dup.author_id = d.author_id
        LEFT JOIN rm ON rm.work_id = d.work_id AND rm.author_id = d.author_id
        LEFT JOIN cr ON cr.work_id = d.work_id AND cr.author_id = d.author_id
        LEFT JOIN gone ON gone.author_id = d.author_id
        LEFT JOIN oc ON oc.work_id = d.work_id AND oc.author_sequence = d.author_sequence
        LEFT JOIN nm ON nm.work_id = d.work_id AND nm.author_sequence = d.author_sequence
        LEFT JOIN own ON own.author_id = d.author_id
        LEFT JOIN ev ON ev.work_id = d.work_id AND ev.author_sequence = d.author_sequence
        LEFT JOIN co ON co.work_id = d.work_id AND co.author_sequence = d.author_sequence""")
    note(author_carry_table=CARRY,
         author_carry_plan=rows(f"SELECT status, COUNT(*) AS seats, COUNT(DISTINCT work_id) AS works FROM {CARRY} GROUP BY 1 ORDER BY 2 DESC"))


def carry_authors_write():
    """oxjob #2121: fill the CARRY seats whose status is 'carry' and that are still empty, auditing each into CARRY_AUDIT
    first (a re-run reuses that audit). work_authors.updated_at is not touched (it is UpdateWorkAuthors' and MatchAuthors' watermark)."""
    # a re-run after a failure reuses the audit it froze (the MERGE fills only seats still empty, so it is idempotent)
    if spark.catalog.tableExists(CARRY_AUDIT):
        note(author_carry_audit_reused=CARRY_AUDIT)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {CARRY_AUDIT} AS
                  SELECT w.work_id, w.author_sequence, w.author_id AS old_author_id, c.author_id AS new_author_id, w.updated_at,
                         c.loser_work_id, current_timestamp() AS applied_at
                  FROM {WORK_AUTHORS} w JOIN {CARRY} c ON c.work_id = w.work_id AND c.author_sequence = w.author_sequence
                  WHERE c.status = 'carry' AND w.author_id IS NULL""")
    filled = spark.sql(f"""MERGE INTO {WORK_AUTHORS} t USING {CARRY_AUDIT} s
                           ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence
                           WHEN MATCHED AND t.author_id IS NULL THEN UPDATE SET t.author_id = s.new_author_id""").collect()[0].num_updated_rows
    note(author_carry_audit=CARRY_AUDIT, author_seats_filled=filled,
         author_works_filled=one(f"SELECT COUNT(DISTINCT work_id) AS n FROM {CARRY_AUDIT}")["n"])
    return filled

# COMMAND ----------

if MODE == "stage":
    t0 = time.time()
    cited_hold = (f"CASE WHEN c0.hold_reason IS NULL AND c0.loser_cites >= {HOLD_CITED_OVER} THEN 'cited_over_{HOLD_CITED_OVER}' ELSE c0.hold_reason END"
                  if HOLD_CITED_OVER is not None else "c0.hold_reason")
    # version_group (oxjob #1581): a held version stays its own work without holding back its siblings, so a key's
    # executable losers get a wave even when another loser of the key is held (2026-10-07: 69,935 losers went waveless)
    per_loser = CLASS_MODE in ("version_group", "two_doi_guarded", "pair_list")
    if CLASS_MODE == "two_doi_guarded":
        build_two_doi_features()
    if CLASS_MODE == "version_group":
        build_version_group_tables()
    spark.sql(f"""CREATE OR REPLACE TABLE {TARGET} AS
                  WITH c0 AS ({notice_guard(study_registration_guard(class_sql()))}),
                  c AS (SELECT c0.* EXCEPT (hold_reason), {cited_hold} AS hold_reason FROM c0),
                  keys AS (
                    SELECT ta, MAX(CASE WHEN hold_reason IS NOT NULL THEN 1 ELSE 0 END) AS held,
                           MAX(loser_cites) AS max_cites, COUNT(*) AS n_losers
                    FROM c {"WHERE hold_reason IS NULL" if per_loser else ""} GROUP BY ta),
                  ordered AS (
                    -- uncited keys first, then by citations; all losers of a key share a wave; held keys get no wave
                    SELECT ta, held, SUM(n_losers) OVER (ORDER BY max_cites, ta ROWS UNBOUNDED PRECEDING) AS cum_losers
                    FROM keys WHERE held = 0)
                  SELECT c.*, CASE WHEN o.ta IS NOT NULL {"AND c.hold_reason IS NULL" if per_loser else ""} THEN CAST(CEIL(o.cum_losers / {WAVE_SIZE}) AS INT) END AS wave,
                         current_timestamp() AS staged_at, CAST(NULL AS TIMESTAMP) AS executed_at
                  FROM c LEFT JOIN ordered o ON o.ta = c.ta""")
    spark.sql(f"ALTER TABLE {TARGET} CLUSTER BY (wave, ta)")
    spark.sql(f"""CREATE OR REPLACE TABLE {REVIEW} AS
                  SELECT t.wave, t.hold_reason, t.loser_work_id, t.loser_cites, t.winner_work_id, t.ta,
                         LEFT(wl.title, 120) AS loser_title, LEFT(ww.title, 120) AS winner_title, t.loser_yr, t.winner_yr
                  FROM {TARGET} t LEFT JOIN {WORKS} wl ON wl.id = t.loser_work_id LEFT JOIN {WORKS} ww ON ww.id = t.winner_work_id
                  WHERE t.loser_cites > 0 ORDER BY t.loser_cites DESC""")
    note(staged_seconds=int(time.time() - t0), target=TARGET, cited_review=REVIEW,
         totals=one(f"""SELECT COUNT(*) AS losers, COUNT(DISTINCT ta) AS keys, SUM(CASE WHEN hold_reason IS NULL THEN 1 ELSE 0 END) AS executable,
                               MAX(wave) AS waves FROM {TARGET}"""),
         holds=rows(f"SELECT hold_reason, COUNT(*) AS losers FROM {TARGET} WHERE hold_reason IS NOT NULL GROUP BY 1 ORDER BY 2 DESC"),
         waves=rows(f"SELECT wave, COUNT(*) AS losers, SUM(loser_cites) AS cites FROM {TARGET} WHERE wave IS NOT NULL GROUP BY 1 ORDER BY 1"),
         rescued=rows(f"SELECT rescue, base_hold, COUNT(*) AS losers FROM {TARGET} WHERE rescue IS NOT NULL GROUP BY 1, 2 ORDER BY 3 DESC"))
    print_waves(TARGET)

# COMMAND ----------

if MODE in ("dry_run", "execute"):
    plan = one(f"""SELECT COUNT(*) AS losers, COUNT(DISTINCT t.ta) AS keys, COUNT(DISTINCT t.winner_work_id) AS winners,
                          SUM(t.loser_locations) AS locations, SUM(CASE WHEN t.loser_cites > 0 THEN 1 ELSE 0 END) AS cited_losers,
                          SUM(t.loser_cites) AS cites_to_move, MAX(t.loser_cites) AS max_cites
                   FROM {TARGET} t WHERE {wave_pred()}""")
    dels = one(f"""SELECT (SELECT COUNT(*) FROM {REGISTRY} r WHERE EXISTS (SELECT 1 FROM {TARGET} t WHERE {wave_pred()} AND t.loser_work_id = r.work_id)) AS pins_to_delete,
                          (SELECT COUNT(*) FROM {MAP} m WHERE EXISTS (SELECT 1 FROM {TARGET} t WHERE {wave_pred()} AND t.loser_work_id = m.id)) AS map_rows_to_delete""")
    note(**plan, **dels)
    print_waves(TARGET)
    if plan["losers"] == 0:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": f"nothing to do for wave {WAVE}"}, default=str))
    print("sample merges:")
    for r in rows(f"""SELECT t.loser_work_id, LEFT(wl.title, 50) AS loser_title, t.loser_yr, t.loser_cites, t.loser_repo_only,
                             t.winner_work_id, LEFT(ww.title, 50) AS winner_title, t.winner_yr, t.winner_has_doi
                      FROM {TARGET} t LEFT JOIN {WORKS} wl ON wl.id = t.loser_work_id LEFT JOIN {WORKS} ww ON ww.id = t.winner_work_id
                      WHERE {wave_pred()} ORDER BY RAND(1) LIMIT 10"""):
        print("  ", r)
    if MODE == "dry_run" and CARRY_AUTHORS:
        # oxjob #2121: the author seats execute would carry from the losers to the winners (writes only CARRY)
        carry_authors_plan(f"SELECT t.loser_work_id, t.winner_work_id FROM {TARGET} t WHERE {wave_pred()}")

# COMMAND ----------

if MODE == "execute":
    hour = datetime.datetime.utcnow().hour
    if 2 <= hour < 9:
        raise Exception("MapWorkIds writes the registries ~04:30-07:30 UTC; run execute outside 02:00-09:00 UTC")
    active = end2end_active()
    if active:
        raise Exception(f"Walden End 2 End is running (runs {active}); wait for it to finish")
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to execute"}, default=str))
    if spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} exists: wave {WAVE} was already executed")

    t0 = time.time()
    spark.sql(f"""CREATE TABLE {AUDIT} AS
                  SELECT 'pin' AS kind, t.loser_work_id, t.winner_work_id, t.ta,
                         r.provenance, r.native_id_namespace, r.native_id, r.work_id_source, r.openalex_created_dt, r.openalex_updated_dt, r.seeded_dt, r.seeded_from,
                         CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, CAST(NULL AS STRING) AS arxiv, CAST(NULL AS STRING) AS title_author,
                         CAST(NULL AS DATE) AS created_date, CAST(NULL AS TIMESTAMP) AS updated_date, current_timestamp() AS audited_at
                  FROM {TARGET} t JOIN {REGISTRY} r ON r.work_id = t.loser_work_id WHERE {wave_pred()}
                  UNION ALL
                  SELECT 'map', t.loser_work_id, t.winner_work_id, t.ta,
                         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                         m.doi, m.pmid, m.arxiv, m.title_author, m.created_date, m.updated_date, current_timestamp()
                  FROM {TARGET} t JOIN {MAP} m ON m.id = t.loser_work_id WHERE {wave_pred()}""")
    # a loser under two keys is audited once per key; the DELETEs are by pin / id, so compare DISTINCT
    n = one(f"""SELECT COUNT(DISTINCT CASE WHEN kind = 'pin' THEN CONCAT_WS('|', provenance, native_id_namespace, native_id) END) AS pins,
                       COUNT(DISTINCT CASE WHEN kind = 'map' THEN CONCAT_WS('|', loser_work_id, doi, pmid, arxiv, title_author, created_date) END) AS map_rows
                FROM {AUDIT}""")
    # a record key can be pinned twice (legacy adoption); delete only the loser's pin, and expect exactly the rows that match
    expected_pins = one(f"""SELECT COUNT(*) AS n FROM {REGISTRY} r WHERE EXISTS (SELECT 1 FROM {AUDIT} a WHERE a.kind = 'pin'
                         AND a.provenance = r.provenance AND a.native_id_namespace = r.native_id_namespace AND a.native_id = r.native_id
                         AND a.loser_work_id = r.work_id)""")["n"]
    pins = spark.sql(f"""DELETE FROM {REGISTRY} r WHERE EXISTS (SELECT 1 FROM {AUDIT} a WHERE a.kind = 'pin'
                         AND a.provenance = r.provenance AND a.native_id_namespace = r.native_id_namespace AND a.native_id = r.native_id
                         AND a.loser_work_id = r.work_id)""").collect()[0].num_affected_rows
    maprows = spark.sql(f"""DELETE FROM {MAP} m WHERE EXISTS (SELECT 1 FROM {AUDIT} a WHERE a.kind = 'map' AND a.loser_work_id = m.id)""").collect()[0].num_affected_rows
    # a create_new location curation names its work in the curation itself and never passes through MapWorkIds, so it
    # keeps the loser alive as a title-less stub: repoint the curation and its locations_mapped row to the winner.
    # Undo: restore old_property_value by id and set the rows' work_id back to loser_work_id.
    CUR_AUDIT = f"{TARGET}_wave{WAVE}_curations"
    spark.sql(f"""CREATE TABLE {CUR_AUDIT} AS
                  SELECT c.id, c.entity_id, c.property_value AS old_property_value, t.loser_work_id, t.winner_work_id, current_timestamp() AS audited_at
                  FROM {CURATIONS} c JOIN (SELECT DISTINCT t.loser_work_id, t.winner_work_id FROM {TARGET} t WHERE {wave_pred()}) t
                    ON get_json_object(c.property_value, '$.work_id') = concat('https://openalex.org/W', t.loser_work_id)
                  WHERE c.entity = 'locations' AND c.create_new = true""")
    curations = curated_locs = 0
    if one(f"SELECT COUNT(*) AS n FROM {CUR_AUDIT}")["n"]:
        curations = spark.sql(f"""MERGE INTO {CURATIONS} c USING {CUR_AUDIT} a ON c.id = a.id
                                  WHEN MATCHED THEN UPDATE SET c.property_value = replace(c.property_value,
                                    concat('"https://openalex.org/W', a.loser_work_id, '"'), concat('"https://openalex.org/W', a.winner_work_id, '"'))""").collect()[0].num_updated_rows
        curated_locs = spark.sql(f"""MERGE INTO {LM} l USING {CUR_AUDIT} a
                                     ON l.provenance = 'curation' AND l.native_id_namespace = 'openalex_curation'
                                        AND l.native_id = substring(a.entity_id, locate(':', a.entity_id) + 1) AND l.work_id = a.loser_work_id
                                     WHEN MATCHED THEN UPDATE SET l.work_id = a.winner_work_id, l.openalex_updated_dt = current_timestamp()""").collect()[0].num_updated_rows
    note(curations_audit=CUR_AUDIT, curations_repointed=curations, curation_locations_repointed=curated_locs)
    if CLASS_MODE in ("exact_signature", "declared_version", "feed_twin", "zenodo_twin", "legacy_twin", "version_group", "crossref_preprint", "two_doi_guarded", "pair_list") or PREPRINT_IS_SAME:
        # the loser's records carry keys the winner does not hold; bind every key combination they carry to the winner
        # so the nightly MapWorkIds re-resolves them there instead of minting. Undo: DELETE the aliases table's rows from the map.
        ALIASES = f"{TARGET}_wave{WAVE}_aliases"
        spark.sql(f"""CREATE TABLE {ALIASES} AS
                      SELECT DISTINCT t.winner_work_id AS id, NULLIF(l.merge_key.doi, '') AS doi, l.merge_key.pmid AS pmid,
                             l.merge_key.arxiv AS arxiv, l.merge_key.title_author AS title_author, t.loser_work_id
                      FROM {TARGET} t JOIN {AUDIT} a ON a.kind = 'pin' AND a.loser_work_id = t.loser_work_id
                      JOIN {LM} l ON l.provenance = a.provenance AND l.native_id_namespace = a.native_id_namespace AND l.native_id = a.native_id
                      WHERE {wave_pred()}
                        AND COALESCE(NULLIF(l.merge_key.doi, ''), l.merge_key.pmid, l.merge_key.arxiv, l.merge_key.title_author) IS NOT NULL""")
        aliases = spark.sql(f"""INSERT INTO {MAP} (id, doi, pmid, arxiv, title_author, created_date, updated_date)
                                SELECT DISTINCT id, doi, pmid, arxiv, title_author, current_date(), current_timestamp() FROM {ALIASES} x
                                WHERE NOT EXISTS (SELECT 1 FROM {MAP} m WHERE m.id = x.id AND m.doi <=> x.doi AND m.pmid <=> x.pmid
                                                  AND m.arxiv <=> x.arxiv AND m.title_author <=> x.title_author)""").collect()[0].num_inserted_rows
        note(aliases_table=ALIASES, alias_rows_inserted=aliases)
    spark.sql(f"UPDATE {TARGET} t SET executed_at = current_timestamp() WHERE {wave_pred()}")
    record_merges(f"{TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL")
    note(executed_seconds=int(time.time() - t0), audit=AUDIT, audited_pins=n["pins"], audited_map_rows=n["map_rows"],
         pins_deleted=pins, map_rows_deleted=maprows)
    assert pins == expected_pins, f"pins deleted {pins} != matching audited pins {expected_pins}"
    if CARRY_AUTHORS:
        # oxjob #2121: the winners' empty seats take their losers' authors now, while every loser's profile is still live
        carry_authors_plan(f"SELECT t.loser_work_id, t.winner_work_id FROM {TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL")
        carry_authors_write()
    print_waves(TARGET)

# COMMAND ----------

if MODE == "carry_authors":
    # oxjob #2121: the execute-time author carry, for a wave executed without it (see the header)
    if not spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} does not exist: wave {WAVE} was not executed")
    active = end2end_active()
    if active:
        raise Exception(f"Walden End 2 End is running (runs {active}); wait for it to finish")
    carry_authors_plan(f"SELECT t.loser_work_id, t.winner_work_id FROM {TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL")
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to fill the seats"}, default=str))
    carry_authors_write()

# COMMAND ----------

if MODE == "rehold_list":
    # put listed (loser, winner) pairs of an unexecuted wave back on hold as release_hold (e.g. a lower-id sibling on the key)
    if not (RELEASE_LIST and RELEASE_HOLD):
        raise Exception("rehold_list needs release_list (CSV of pairs) and release_hold (the hold_reason to set)")
    spark.read.option("header", True).csv(RELEASE_LIST).selectExpr(
        "CAST(loser_work_id AS BIGINT) AS loser_work_id", "CAST(winner_work_id AS BIGINT) AS winner_work_id"
    ).createOrReplaceTempView("rehold_list")
    n = spark.sql(f"""MERGE INTO {TARGET} t USING (SELECT DISTINCT * FROM rehold_list) r
                      ON t.loser_work_id = r.loser_work_id AND t.winner_work_id = r.winner_work_id
                      WHEN MATCHED AND t.executed_at IS NULL THEN UPDATE SET hold_reason = '{RELEASE_HOLD}', wave = NULL""").collect()[0].num_updated_rows
    note(rehold_list=RELEASE_LIST, hold_reason=RELEASE_HOLD, reheld=n)
    print_waves(TARGET)

# COMMAND ----------

if MODE == "release_held":
    # a labelled review cleared a held class: move its rows into wave N, except the listed rejects (which stay held)
    if not RELEASE_HOLD and not RELEASE_LIST:
        raise Exception("release_held needs release_hold (the hold_reason being cleared) or release_list (a CSV of pairs)")
    if spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} exists: wave {WAVE} was already executed; release into a new wave")
    keep = ", ".join(str(x) for x in KEEP_HELD) or "NULL"
    # `x NOT IN (NULL)` is never true, so an empty keep list must drop the clause rather than render NULL
    def not_kept(alias=""):
        return f"{alias}loser_work_id NOT IN ({keep})" if KEEP_HELD else "TRUE"
    if RELEASE_LIST:
        spark.read.option("header", True).csv(RELEASE_LIST).selectExpr(
            "CAST(loser_work_id AS BIGINT) AS loser_work_id", "CAST(winner_work_id AS BIGINT) AS winner_work_id"
        ).createOrReplaceTempView("release_list")
        listed = one(f"""SELECT COUNT(*) AS listed,
                                SUM(CASE WHEN t.loser_work_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_held,
                                SUM(CASE WHEN m.loser_work_id IS NOT NULL THEN 1 ELSE 0 END) AS already_merged
                         FROM release_list r
                         LEFT JOIN (SELECT DISTINCT loser_work_id, winner_work_id FROM {TARGET}
                                    WHERE hold_reason IS NOT NULL AND executed_at IS NULL) t
                           ON t.loser_work_id = r.loser_work_id AND t.winner_work_id = r.winner_work_id
                         LEFT JOIN {MERGED} m ON m.loser_work_id = r.loser_work_id""")
        # Delta rejects multi-column IN inside UPDATE; MERGE on the pair instead
        n = spark.sql(f"""MERGE INTO {TARGET} t
                          USING (SELECT DISTINCT r.loser_work_id, r.winner_work_id FROM release_list r
                                 LEFT ANTI JOIN {MERGED} m ON m.loser_work_id = r.loser_work_id) r
                            ON t.loser_work_id = r.loser_work_id AND t.winner_work_id = r.winner_work_id
                          WHEN MATCHED AND t.hold_reason IS NOT NULL AND t.executed_at IS NULL AND {not_kept('t.')}
                            THEN UPDATE SET hold_reason = NULL, wave = {WAVE}""").collect()[0].num_updated_rows
        note(release_list=RELEASE_LIST, **listed, released_into_wave=n, wave_now=WAVE)
        print_waves(TARGET)
        dbutils.notebook.exit(json.dumps(SUMMARY, default=str))
    before = one(f"""SELECT COUNT(*) AS held, SUM(CASE WHEN loser_work_id IN ({keep}) THEN 1 ELSE 0 END) AS kept
                     FROM {TARGET} WHERE hold_reason = '{RELEASE_HOLD}' AND executed_at IS NULL""")
    n = spark.sql(f"""UPDATE {TARGET} SET hold_reason = NULL, wave = {WAVE}
                      WHERE hold_reason = '{RELEASE_HOLD}' AND executed_at IS NULL AND {not_kept()}""").collect()[0].num_affected_rows
    spark.sql(f"""UPDATE {TARGET} SET hold_reason = '{RELEASE_HOLD}_rejected'
                  WHERE hold_reason = '{RELEASE_HOLD}' AND executed_at IS NULL AND loser_work_id IN ({keep})""")
    note(release_hold=RELEASE_HOLD, held_before=before["held"], kept_held=before["kept"], released_into_wave=n, wave_now=WAVE)
    print_waves(TARGET)

# COMMAND ----------

if MODE == "record_merges":
    # backfill the durable table from every executed row of this target (all waves)
    record_merges(f"{TARGET} t WHERE t.executed_at IS NOT NULL")
    note(merged_rows_total=one(f"SELECT COUNT(*) AS n FROM {MERGED}")["n"])

# COMMAND ----------

if MODE == "reexecute_resurrected":
    # executed losers that hold registry pins again (legacy adoption re-pinned their own records before the
    # MapWorkIds redirect existed): audit + delete their pins and map rows once more so the nightly re-resolves
    # them through the redirect onto the winner. `wave` selects the wave; `confirm = yes` executes.
    hour = datetime.datetime.utcnow().hour
    if 2 <= hour < 9:
        raise Exception("run outside 02:00-09:00 UTC")
    active = end2end_active()
    if active:
        raise Exception(f"Walden End 2 End is running (runs {active}); wait for it to finish")
    REAUDIT = f"{TARGET}_wave{WAVE}_reexec_audit"
    back = f"""(SELECT DISTINCT t.loser_work_id, t.winner_work_id, t.ta FROM {TARGET} t
                WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL
                  AND EXISTS (SELECT 1 FROM {REGISTRY} r WHERE r.work_id = t.loser_work_id))"""
    plan = one(f"""SELECT COUNT(*) AS resurrected_losers,
                          (SELECT COUNT(*) FROM {REGISTRY} r WHERE EXISTS (SELECT 1 FROM {back} b WHERE b.loser_work_id = r.work_id)) AS pins_to_delete,
                          (SELECT COUNT(*) FROM {MAP} m WHERE EXISTS (SELECT 1 FROM {back} b WHERE b.loser_work_id = m.id)) AS map_rows_to_delete
                   FROM {back} b""")
    note(**plan)
    print("how the resurrected records were bound:")
    for r in rows(f"""SELECT r.work_id_source, r.provenance, COUNT(*) AS pins FROM {REGISTRY} r
                      WHERE EXISTS (SELECT 1 FROM {back} b WHERE b.loser_work_id = r.work_id) GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 8"""):
        print("  ", r)
    if plan["resurrected_losers"] == 0:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "nothing resurrected"}, default=str))
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to re-execute"}, default=str))
    if spark.catalog.tableExists(REAUDIT):
        raise Exception(f"{REAUDIT} exists: already re-executed once; drop it deliberately to run again")
    record_merges(f"{TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL")
    spark.sql(f"""CREATE TABLE {REAUDIT} AS
                  SELECT 'pin' AS kind, b.loser_work_id, b.winner_work_id, b.ta,
                         r.provenance, r.native_id_namespace, r.native_id, r.work_id_source, r.openalex_created_dt, r.openalex_updated_dt, r.seeded_dt, r.seeded_from,
                         CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, CAST(NULL AS STRING) AS arxiv, CAST(NULL AS STRING) AS title_author,
                         CAST(NULL AS DATE) AS created_date, CAST(NULL AS TIMESTAMP) AS updated_date, current_timestamp() AS audited_at
                  FROM {back} b JOIN {REGISTRY} r ON r.work_id = b.loser_work_id
                  UNION ALL
                  SELECT 'map', b.loser_work_id, b.winner_work_id, b.ta, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                         m.doi, m.pmid, m.arxiv, m.title_author, m.created_date, m.updated_date, current_timestamp()
                  FROM {back} b JOIN {MAP} m ON m.id = b.loser_work_id""")
    pins = spark.sql(f"""DELETE FROM {REGISTRY} r WHERE EXISTS (SELECT 1 FROM {REAUDIT} a WHERE a.kind = 'pin'
                         AND a.provenance = r.provenance AND a.native_id_namespace = r.native_id_namespace AND a.native_id = r.native_id
                         AND a.loser_work_id = r.work_id)""").collect()[0].num_affected_rows
    maprows = spark.sql(f"DELETE FROM {MAP} m WHERE EXISTS (SELECT 1 FROM {REAUDIT} a WHERE a.kind = 'map' AND a.loser_work_id = m.id)").collect()[0].num_affected_rows
    note(reexec_audit=REAUDIT, pins_deleted=pins, map_rows_deleted=maprows)

# COMMAND ----------

if MODE == "follow_null_to_winner":
    # A loser's records that the nightly could not resolve by any tier (registered NULL, retried nightly) were part of
    # the loser and belong with its winner: 237K such pins after the 2026-09-25 nightly. Pin them to the winner
    # directly (source 'merge_follow'), audited, and register their title keys to the winner so the map invariant holds.
    if not spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} does not exist: wave {WAVE} was not executed")
    FOLLOW_AUDIT = f"{TARGET}_wave{WAVE}_follow_audit"
    # one row per record (a record audited under two keys can name two winners): the lowest winner id
    scope = f"""(SELECT a.provenance, a.native_id_namespace, a.native_id, MIN(a.loser_work_id) AS loser_work_id, MIN(a.winner_work_id) AS winner_work_id
                 FROM {AUDIT} a JOIN {REGISTRY} r ON r.provenance = a.provenance AND r.native_id_namespace = a.native_id_namespace AND r.native_id = a.native_id
                 WHERE a.kind = 'pin' AND r.work_id IS NULL
                   AND NOT EXISTS (SELECT 1 FROM {REGISTRY} p WHERE p.work_id = a.loser_work_id)
                   AND EXISTS (SELECT 1 FROM {REGISTRY} p WHERE p.work_id = a.winner_work_id)
                 GROUP BY a.provenance, a.native_id_namespace, a.native_id)"""
    plan = one(f"SELECT COUNT(*) AS null_pins_to_follow, COUNT(DISTINCT winner_work_id) AS winners, COUNT(DISTINCT loser_work_id) AS losers FROM {scope} x")
    note(**plan)
    if plan["null_pins_to_follow"] == 0:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "nothing to follow"}, default=str))
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to follow"}, default=str))
    # idempotent: the MERGE only touches rows still NULL, so a re-run after a failed attempt is safe and the audit is
    # rebuilt from what is still to follow (a completed pass leaves nothing)
    spark.sql(f"CREATE OR REPLACE TABLE {FOLLOW_AUDIT} AS SELECT x.*, current_timestamp() AS audited_at FROM {scope} x")
    moved = spark.sql(f"""MERGE INTO {REGISTRY} r USING {FOLLOW_AUDIT} x
                          ON r.provenance = x.provenance AND r.native_id_namespace = x.native_id_namespace AND r.native_id = x.native_id
                          WHEN MATCHED AND r.work_id IS NULL THEN UPDATE SET r.work_id = x.winner_work_id, r.work_id_source = 'merge_follow', r.openalex_updated_dt = current_timestamp()""").collect()[0].num_affected_rows
    keys = spark.sql(f"""INSERT INTO {MAP} (id, doi, pmid, arxiv, title_author, created_date, updated_date)
                         SELECT DISTINCT x.winner_work_id, NULL, NULL, NULL, NULLIF(l.merge_key.title_author, ''), current_date(), current_timestamp()
                         FROM {FOLLOW_AUDIT} x JOIN openalex.works.locations_w_types l
                           ON l.provenance = x.provenance AND l.native_id_namespace = x.native_id_namespace AND l.native_id = x.native_id
                         WHERE NULLIF(l.merge_key.title_author, '') IS NOT NULL AND LENGTH(l.merge_key.title_author) > 20
                           AND NOT EXISTS (SELECT 1 FROM {MAP} m WHERE m.id = x.winner_work_id AND m.title_author = l.merge_key.title_author)""").collect()[0].num_inserted_rows
    note(follow_audit=FOLLOW_AUDIT, pins_followed_to_winner=moved, title_keys_registered=keys)

# COMMAND ----------

if MODE == "repoint_arrays":
    # Not needed for waves ledgered in merged_work_ids: since 2026-10-13 (#1643, 60e68144) CreateWorksEnriched rewrites
    # every merged-away id in referenced_works to its winner nightly before counting cited_by (#1672 wave 1: 0 loser
    # ids left the next night). Kept for a wave whose losers are not in merged_work_ids. Rewrites the arrays of the
    # works known to cite this wave's losers (refs audit + openalex.mid.citation), audited; cited_by follows nightly.
    if not spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} does not exist: wave {WAVE} was not executed")
    ARR_AUDIT = f"{TARGET}_wave{WAVE}_arrays_audit"
    pairs = repoint_pairs()
    citing =f"""(SELECT DISTINCT id FROM (
                    SELECT c.paper_id AS id FROM openalex.mid.citation c JOIN {pairs} p ON c.paper_reference_id = p.loser_work_id
                    UNION ALL
                    SELECT a.citing_work_id FROM {REFS_AUDIT} a JOIN {pairs} p ON a.old_id = p.loser_work_id WHERE a.side = 'cited'
                    UNION ALL
                    SELECT r.citing_work_id FROM {REFS} r JOIN {pairs} p ON r.cited_work_id = p.loser_work_id))"""
    fix = f"""(SELECT x.id, x.old_refs, array_sort(collect_set(COALESCE(p.winner_work_id, x.ref))) AS new_refs
               FROM (SELECT w.id, w.referenced_works AS old_refs, explode(w.referenced_works) AS ref
                     FROM {WORKS} w JOIN {citing} ci ON ci.id = w.id) x
               LEFT JOIN {pairs} p ON p.loser_work_id = x.ref
               GROUP BY x.id, x.old_refs
               HAVING MAX(CASE WHEN p.loser_work_id IS NOT NULL THEN 1 ELSE 0 END) = 1)"""
    plan = one(f"SELECT COUNT(*) AS citing_works_to_rewrite FROM {fix} f")
    note(**plan)
    if plan["citing_works_to_rewrite"] == 0:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "no arrays hold this wave's losers"}, default=str))
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to rewrite the arrays"}, default=str))
    spark.sql(f"CREATE OR REPLACE TABLE {ARR_AUDIT} AS SELECT f.id, f.old_refs, f.new_refs, current_timestamp() AS audited_at FROM {fix} f")
    n = spark.sql(f"""MERGE INTO {WORKS} w USING {ARR_AUDIT} a ON w.id = a.id
                      WHEN MATCHED THEN UPDATE SET w.referenced_works = slice(a.new_refs, 1, 5000),
                                                   w.referenced_works_count = least(size(a.new_refs), 5000),
                                                   w.updated_date = current_timestamp()""").collect()[0].num_affected_rows
    note(arrays_audit=ARR_AUDIT, citing_works_rewritten=n)

# COMMAND ----------

if MODE == "verify":
    if not spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} does not exist: wave {WAVE} was not executed")
    note(landed=rows(f"""
        SELECT CASE WHEN r.work_id IS NULL THEN 'not re-pinned yet / NULL'
                    WHEN r.work_id = a.winner_work_id THEN 'on the winner'
                    WHEN r.work_id = a.loser_work_id THEN 'BACK ON THE LOSER'
                    ELSE 'elsewhere' END AS landed, COUNT(*) AS pins
        FROM {AUDIT} a LEFT JOIN {REGISTRY} r ON r.provenance = a.provenance AND r.native_id_namespace = a.native_id_namespace AND r.native_id = a.native_id
        WHERE a.kind = 'pin' GROUP BY 1 ORDER BY 2 DESC"""))
    note(losers=one(f"""
        SELECT COUNT(DISTINCT t.loser_work_id) AS executed_losers,
               COUNT(DISTINCT CASE WHEN EXISTS (SELECT 1 FROM {REGISTRY} p WHERE p.work_id = t.loser_work_id) THEN t.loser_work_id END) AS losers_still_pinned,
               COUNT(DISTINCT CASE WHEN EXISTS (SELECT 1 FROM {LEDGER} d WHERE d.work_id = t.loser_work_id) THEN t.loser_work_id END) AS losers_ledgered
        FROM {TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL"""))
    print("elsewhere samples (a loser record that re-resolved to a third work):")
    for r in rows(f"""SELECT a.provenance, a.native_id, a.loser_work_id, a.winner_work_id, r.work_id AS landed_on, r.work_id_source
                      FROM {AUDIT} a JOIN {REGISTRY} r ON r.provenance = a.provenance AND r.native_id_namespace = a.native_id_namespace AND r.native_id = a.native_id
                      WHERE a.kind = 'pin' AND r.work_id IS NOT NULL AND r.work_id NOT IN (a.winner_work_id, a.loser_work_id) LIMIT 8"""):
        print("  ", r)

# COMMAND ----------

if MODE == "repoint_citations":
    if not spark.catalog.tableExists(AUDIT):
        raise Exception(f"{AUDIT} does not exist: wave {WAVE} was not executed")
    # losers that hold pins again (resurrected before the MapWorkIds redirect) are left for the re-execute pass.
    pairs = repoint_pairs(f"AND NOT EXISTS (SELECT 1 FROM {REGISTRY} r WHERE r.work_id = t.loser_work_id)")
    note(winners_not_live=one(f"SELECT COUNT(DISTINCT p.winner_work_id) AS n FROM {pairs} p LEFT ANTI JOIN {WORKS} w ON w.id = p.winner_work_id")["n"])
    still = one(f"""SELECT COUNT(DISTINCT t.loser_work_id) AS n FROM {TARGET} t WHERE t.wave = {WAVE} AND t.executed_at IS NOT NULL
                    AND EXISTS (SELECT 1 FROM {REGISTRY} r WHERE r.work_id = t.loser_work_id)""")["n"]
    plan = one(f"""SELECT COUNT(*) AS edges, COUNT(DISTINCT r.citing_work_id) AS citing_works, COUNT(DISTINCT r.cited_work_id) AS losers_cited
                   FROM {REFS} r JOIN {pairs} p ON r.cited_work_id = p.loser_work_id""")
    note(losers_still_pinned_and_skipped=still, **plan)
    own = one(f"""SELECT COUNT(*) AS loser_reference_rows, COUNT(DISTINCT r.citing_work_id) AS losers_with_references
                  FROM {REFS} r JOIN {pairs} p ON r.citing_work_id = p.loser_work_id""")
    note(**own)
    if plan["edges"] == 0 and own["loser_reference_rows"] == 0:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "nothing to repoint (already done, or nothing cited)"}, default=str))
    if not CONFIRM:
        dbutils.notebook.exit(json.dumps({**SUMMARY, "result": "dry run only: pass confirm=yes to repoint citations"}, default=str))
    # before-image of both directions: rows that CITE a loser (cited side) and the loser's OWN reference list (citing side).
    # Idempotent: the MERGEs only touch rows still keyed to a loser, so a re-run after a failed attempt is safe and the
    # audit is rebuilt from what is still to move (a completed pass leaves nothing, so nothing gets overwritten).
    spark.sql(f"""CREATE OR REPLACE TABLE {REFS_AUDIT} AS
                  SELECT 'cited' AS side, r.citing_work_id, r.native_id, r.native_id_namespace, r.ref_ind,
                         r.cited_work_id AS old_id, p.winner_work_id AS new_id, current_timestamp() AS audited_at
                  FROM {REFS} r JOIN {pairs} p ON r.cited_work_id = p.loser_work_id
                  UNION ALL
                  SELECT 'citing', r.citing_work_id, r.native_id, r.native_id_namespace, r.ref_ind,
                         r.citing_work_id, p.winner_work_id, current_timestamp()
                  FROM {REFS} r JOIN {pairs} p ON r.citing_work_id = p.loser_work_id""")
    moved = spark.sql(f"""MERGE INTO {REFS} r USING {pairs} p ON r.cited_work_id = p.loser_work_id
                          WHEN MATCHED THEN UPDATE SET r.cited_work_id = p.winner_work_id, r.updated_timestamp = current_timestamp()""").collect()[0].num_affected_rows
    # the loser's own reference list comes along: rows keep their (native_id, ref_ind) so they cannot collide with the winner's
    carried = spark.sql(f"""MERGE INTO {REFS} r USING {pairs} p ON r.citing_work_id = p.loser_work_id
                            WHEN MATCHED THEN UPDATE SET r.citing_work_id = p.winner_work_id, r.updated_timestamp = current_timestamp()""").collect()[0].num_affected_rows
    note(refs_audit=REFS_AUDIT, edges_repointed=moved, loser_reference_rows_carried=carried)

# COMMAND ----------

dbutils.notebook.exit(json.dumps(SUMMARY, default=str))
