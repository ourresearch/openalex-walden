# Funding pipeline: funders, grants and funding links, start to end

How a funder, a grant and a paper's funding claim get from their sources onto a work and the API. It is written for someone
new to the pipeline: it covers which job runs when, what each job reads and writes, what stops a bad night, and how to add a
source (the section "Adding a source"). Every job here is in the bundle (`databricks.yml`) unless it says otherwise.

## The night, in order

Each job starts on its own clock and checks its inputs. A job that stops leaves yesterday's table in place, and the next job
reads that.

| UTC | Job | Code | Writes |
|---|---|---|---|
| 13:00 | Tag Pdf Awards Incremental | `notebooks/awards/TagPdfAwardsIncremental` | funder claims and grant numbers found in paper text |
| 18:45 | Funders | `notebooks/funders/CreateOrUpdateFunders` | `openalex.funders.funder`, the funder registry |
| 19:00 | Funder Curations (oxjob #3033; PAUSED until users-api's views exist) | `notebooks/funders/SyncFunderCurations`, `FunderCurations`, `FunderExports` | the users-api curation mirrors; curated names, formats, descriptions; checked reported grants and loaded uploads (`curated_awards_raw`); per-funder Data health, suggested claims and link sources (`openalex.curations.funder_*`) |
| 19:30 | Funder Names | `notebooks/awards/Stage*FunderMentions`, then `notebooks/funders/FunderResolver`, `FunderMatcherNightly` | `openalex.funders.funder_mention_resolution`: one answer per funder name on a record |
| 21:30 | Funder Claim Verdicts | `notebooks/funders/FunderClaimVerdicts` | verdicts on paper-text claims, read by the next Funder Names |
| 21:30 | Awards | `notebooks/awards/CreateOrUpdateAwards` | `openalex.awards.openalex_awards_raw`: funders' own grant lists |
| 23:00 | Crossref, DataCite and PubMed Work Funders (one job each) | `notebooks/awards/Create<Source>WorkFunders` | `openalex.awards.<source>_work_funders` |
| 23:30 | Funder Reported Work Funders | `CreateFunderReportedLinks`, `CreateFunderReportedWorkFunders` | `funder_reported_links`, `funder_reported_work_funders` |
| 00:00 | Nightly Grants | `notebooks/awards/nightly_grants/NightlyGrants` | the grants, `work_awards`, `work_funding_links`, the `work_funders` view, the `awards-v4` index |
| 02:00 | Sync Funders to Elasticsearch | `notebooks/funders/CreateFundersAPI`, `notebooks/elastic/sync_funders` | the funders index |
| 03:00 | Walden End 2 End | `notebooks/end2end/CreateWorksEnriched` (one cell each for funders and awards) | `openalex.works.openalex_works`, the works index |

## Each stage

**Funders (ROR becomes the funder registry).**
- ROR is the only source of new funders. The job reads `openalex.institutions.ror`, mints or updates funders, and writes
  one `funder_decision` row per decision. Its last cell counts the night's decisions by source and action.
- It mints only ROR records typed `funder`, and holds a record for a person when one of our funders has a near name. A
  record a person has approved as a funder anyway goes in the `reviewed_ror_mints` list in `CreateOrUpdateFunders` (who
  approved it, when, why). The job then mints it the next night, if no other hold applies (oxjob #667).
- When funders merge, it moves the loser's rows onto the winner in the tables that hold funder ids.
- Guards: nothing is written if the ROR copy looks short or undated. A night that would mint an unusual number of funders
  stops for a person.

**Funder Names (one matcher for every source).**
- One `Stage<Source>FunderMentions` notebook per source writes `funder_mentions` and `funder_mention_numbers`.
- The answer for each name comes from the first of these that has one:
  - a ROR id in the deposit, or the funder's own grant-DOI prefix;
  - the matcher's stored answer (`funder_name_answers`);
  - the rules (`FunderResolver`).
- Names the rules can't settle go to an LLM (`FunderMatcherNightly`, through `ai_query`). Its pick is served only when the
  rules back it.
- Guards: a nightly time and spend cap. If the LLM step fails, the answers are still written from the rules and stored
  answers, and `FunderMatcherCheck` fails the job so someone sees it.
- More: `notebooks/funders/NAME_MATCHING.md`.

**The reader jobs (one per paper source).**
- Each reader turns its source's answers and kept numbers into `(work_id, funder_id, award_ids)` rows.
- It stops if any staged mention of its source has no answer, so a half-finished Funder Names run is never read.
- For a number no grant has, Crossref and PubMed make a bare grant record (a "shell") in `openalex_awards_raw`.
- DataCite picks each number's grant from Nightly Grants' key map, and reads it as the last served run wrote it.
- Europe PMC's reader (EuropePMC Work Funders) has no schedule: it is run by hand on a frozen harvest.

**Funders' own lists.**
- Grant lists: the Awards job, one generated notebook for every source (see "Adding a source").
  - It writes `openalex_awards_raw` with one MERGE and never deletes.
  - A source whose new file falls under its row floor, or has duplicate keys, is skipped and keeps its rows. The run then
    fails, naming it.
- Lists of the papers a funder funded: `CreateFunderReportedLinks` builds `funder_reported_links`.
  `CreateFunderReportedWorkFunders` keeps `funder_reported_work_funders`, which only adds (a funder's past claim is never
  silently removed).

**Funder Curations (oxjob #3033: funders, researchers and staff fix grant and funder records).**
- users-api's curations of funders (alternate and excluded names, grant-number formats, description, merge requests),
  of grants (funder claim or release, facts, merges) and of a person on a grant (add or remove me, a reported grant), and
  funders' grant uploads, mirrored nightly. The last curation wins per slot and beats every source.
- Funder Names reads the names and formats; Nightly Grants applies the grant curations (config `curations`), with the two
  identity steps (new grant records, merges) off until a check run passes; CurationReceipts reports each outcome.
- The Data health tab, suggested claims and link sources are Delta tables users-api reads, as it reads curation receipts.
- Every change to an existing job is behind a switch, off in prod until its check has run: `FUNDER-CURATIONS-ROLLOUT.md`.
- More: `notebooks/funders/curations/funder_curations.py`, `nightly_grants/lib/award_curations.py`, and the README's
  "Grant curations".

**Nightly Grants (every grant and funding claim, in one gated swap).**
- It reads each input at a fixed table version for the whole run. The inputs are listed in `config.prod.json`.
- It builds:
  - the grants, each with one stable `G` id (`openalex_awards`, `award_id_aliases`);
  - paper to grant (`work_awards`);
  - every funding claim with its source (`work_funding_links`).
- Guards. Every check runs before the first table swap, and a failed night leaves all of yesterday's tables. The checks:
  - each grant source brings at least 98% of its last good night's rows;
  - at most 5,000 grants disappear in a night;
  - served paper–funder pairs stay at or above 98% of last night's;
  - the served grant links equal `work_awards`.
- More: `notebooks/awards/nightly_grants/README.md`.

**`work_funding_links` and the `work_funders` view.**
- One row per claim: `work_id`, `target` (funder or award), `funder_id`, `award_id`, `source`, `evidence`, `status`.
- The view `openalex.awards.work_funders` (`nightly_grants/sql/NIGHTLY-DDL.sql`) holds the served paper–funder pairs. It
  drops funders the registry doesn't hold or has withdrawn.
- For funding, End 2 End reads only this view and `work_awards`.

**End 2 End and the API.**
- `CreateWorksEnriched` puts `funders` and `awards` on each work, moving a merged-away work's funders to the surviving work.
- `Guardrails` checks the build before it is published.
- The API's `/works` reads the works index. `/awards` reads `awards-v4`, which Nightly Grants publishes itself. `/funders`
  reads the funders index.

## Adding a source

There are four kinds of source. Each has one way in.

**1. A new funder.** Only ROR makes funders.
- A funder ROR doesn't have is a request to ROR, or a reviewed edit in `CreateOrUpdateFunders`.
- Don't add another way to create funders.

**2. A funder's own grant list** (the common case).
1. Save the file under `s3://openalex-ingest/awards/<funder>/`. Use a dated `.parquet`, or one frozen object.
2. Add a row to `notebooks/awards/sources.csv`: `source`, `priority`, `funder_ids`, `s3_path`, `fetch_cadence`,
   `row_floor_pct`.
3. Add its mapping, `notebooks/awards/sources/<source>.sql`.
4. Run `python3 scripts/gen_awards_sql.py` and commit all three. CI runs it with `--check`.
5. The Awards job loads it that night, and Nightly Grants makes the grants.

Don't write a new loader notebook. For finding and downloading a funder's data, see `plans/awards/how-to-add-a-funder-v2.md`,
steps 0–1. Its later steps name `CreateAwards.ipynb`, which no longer exists: use the steps above.

**3. A funder's own list of the papers it funded.**
- Add a row to `link_sources` and a `<source>_listed` view in `notebooks/awards/CreateFunderReportedLinks`.
- That notebook writes `funder_reported_links`, which Nightly Grants reads and serves with the source `funder_list`.

**4. A new paper source** (a new place papers name their funders: a deposit, a paper's own grant list).
1. **Stage its names.** Add a `notebooks/awards/Stage<Source>FunderMentions` notebook, and a task for it before
   `funder_resolver` in `jobs/funder_names.yaml`. Names are matched only there, never in the reader.
2. **Give it its own reader.**
   - Add `jobs/<source>_work_funders.yaml`, with one task, `notebooks/awards/Create<Source>WorkFunders`.
   - It writes `openalex.awards.<source>_work_funders (work_id, funder_id, award_ids)`.
   - It stops if any staged mention has no answer.
   - Copy the PubMed reader (`CreatePubmedWorkFunders.sql`): it is the simplest one.
3. **Have Nightly Grants read that table as a leg.** Change these in `notebooks/awards/nightly_grants/`:
   - `lib/work_awards.py` `LEGS`, for grants;
   - `lib/funding_links.py`, for funder claims, and its `SOURCE` label;
   - `lib/nightly_runtime.py` `REQUIRED_INPUTS`;
   - the inputs in `config.prod.json`.
4. **Don't add a paper source to `funder_reported_work_funders`.** That table only adds and is for funders' own lists.
   A paper source read from its own table loses a link when its source drops it. The notebook's header still says to add
   sources there, which changes on 5 Dec: follow this page.

**Every new funding job** goes in `databricks.yml`'s include list, with the tags `area: funding` and `stage`.
`notebooks/awards/tests/test_funding_job_tags.py` checks them.

## Status, 4 Dec 2026 (changing this week)

- **ROR:**
  - `openalex.institutions.ror` is still loaded by a job made by hand outside the bundle, "ROR". That job runs the
    declarative pipeline `notebooks/institutions/ROR.py` from a workspace copy of the repo.
  - Its replacement, `notebooks/institutions/LoadRor` (one plain notebook), runs daily as "ROR Load (shadow)" into
    `ror_shadow`.
  - At the switch, the bundle job "ROR" loads `ror` and then starts Funders, and the pipeline goes.
- **The paper-source copies:** until 5 Dec, Europe PMC's, DataCite's and PubMed's funder claims also pass through
  `funder_reported_work_funders`. After that, Nightly Grants reads them from their own tables, as it reads Crossref's, and
  that table keeps funders' own lists only.
- **Funders still loaded by their own notebooks:** twelve, in Create Funder Sourced Awards (run by hand). They aren't in
  `sources.csv` yet.
- **Hand-made jobs:** the daily jobs that start the Crossref Awards and DataCite Awards pipelines were made by hand outside
  the bundle. The pipelines themselves are in the bundle.
