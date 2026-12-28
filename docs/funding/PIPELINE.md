# Funding pipeline: funders, grants and funding links, start to end

How a funder, a grant and a paper's funding claim get from their sources onto a work and the API, for someone new to the
pipeline. Every job here is in the bundle (`databricks.yml`).

## The day, in order

Each job starts on its own clock, except Funders, which the ROR job starts. No job waits for the one before it. It reads what
its inputs hold when it starts, or stops if it finds them unfinished, and its last good tables stay for the next job.

| UTC | Job | Code (under `notebooks/`) | Reads | Writes |
|---|---|---|---|---|
| 04:53 | Crossref Awards | `awards/InsertCrossrefAwardsToRaw` | Crossref's grant records | `openalex_awards_raw` ("raw" below) |
| 08:33 | DataCite Awards | `awards/InsertDataCiteAwardsToRaw` | DataCite's award records | raw |
| 13:00 | Tag Pdf Awards Incremental | `awards/TagPdfAwardsIncremental` | new PDF and landing-page text; Funder Names' answers | the queue `funder_claims`; `fulltext_work_funders`, `grobid_award_matches` |
| 13:30 | AwardTopics | `awards/enrich/` | new grants, and grants whose text changed; last, re-stamps topic names and subfields that changed in `common.topics` | `award_topics_v2`, `award_keywords`, `award_sdgs` |
| 18:35 | ROR | `institutions/LoadRor` | the newest ROR dump on S3 | `openalex.institutions.ror`; then starts Funders and Institutions |
| ~18:40 | Funders | `funders/CreateOrUpdateFunders` | `ror` | `openalex.funders.funder`, the registry |
| 19:30 | Funder Names | `awards/Stage*FunderMentions`, `funders/FunderResolver`, `FunderMatcherNightly` | names from Crossref, DataCite, PubMed, grant records and paper text | `funder_mention_resolution`: one answer per name on a record |
| 21:30 | Funder Claim Verdicts | `funders/FunderClaimVerdicts` | paper-text claims a name alone can't settle | verdicts, for the next Funder Names |
| 21:30 | Awards | `awards/CreateOrUpdateAwards`, `CreateCordisRecipients`, `CreateInnovateUKRecipients`, `CreateWellcomeRecipients` | the S3 files in `sources.csv` | raw; `award_recipients_raw` (CORDIS's, Innovate UK's and Wellcome's organisations) |
| 22:00 | Award Investigator Authors | `awards/investigator_authors/` | served grants, their papers, authors | `award_investigator_authors` |
| 22:30 | Produce NIH PubMed Relinks | `awards/ProduceNihPubmedRelinks`, `awards/nightly_grants/AppendNihYears` | PubMed's NIH numbers, served grants | `award_relink_map`, `award_migration_manifest` |
| 23:00 | Crossref, DataCite, PubMed Work Funders (three jobs) | `awards/Create<Source>WorkFunders` | Funder Names' answers | `<source>_work_funders`; Crossref's and PubMed's bare grant records in raw |
| 23:30 | Funder Reported Work Funders | `awards/CreateFunderReportedLinks`, `CreateFunderReportedWorkFunders` | funders' lists of papers | `funder_reported_links`, `funder_reported_work_funders` |
| 00:00 | Nightly Grants | `awards/nightly_grants/NightlyGrants` | the tables above that `config.prod.json` lists | the grants, `work_awards`, `work_funding_links`, the `awards-v4` index |
| 02:00 | Sync Funders to Elasticsearch | `funders/CreateFundersAPI`, `elastic/sync_funders` | the registry; grant and work counts | the funders index |
| 03:00 | Walden End 2 End | `end2end/CreateWorksEnriched`, `Guardrails`, `PublishWorks`; `elastic/sync_works` | `work_funders`, `work_awards` | `openalex_works`, the works index |

Funder Curations (19:00, oxjob #3033) is paused until users-api's views exist: see `FUNDER-CURATIONS-ROLLOUT.md`.

## What can hold or drop work

| Job | Limit | Over it |
|---|---|---|
| Tag Pdf | 25,000 tag texts or $8 of checks a run | the rest wait, oldest first |
| Tag Pdf | no answer for a name in 3 days (found by a PDF tag) or 14 days (the rest) | a tag's claim is **dropped**; the rest keep the name list's funder |
| Tag Pdf | 2,000,000 names found; over 5% of checks unanswered | stops |
| Tag Pdf | over 1,000 claims or decided works stuck for 5 days | saves, then fails as an alarm |
| AwardTopics | 2,000,000 grants; $10 topics, $20 keywords, $5 SDGs | extra grants wait; a step whose queue is estimated over its money scores nothing |
| ROR | over 1% shorter than the table, or under 100,000 records | stops; `ror` stays |
| Funders | 280 new funders (`max_mints`) | nothing is applied; waits for a person |
| Funder Names | 60,000 names, $25, 65 minutes; most-used names first, PDF-tag names last | the rest wait, and **the job still succeeds** |
| Claim Verdicts | 200,000 claims, $10, 240 minutes | saves what it judged, then fails |
| Awards | a file under its row floor, with bad or duplicate rows, or (unless `frozen`) failing the content gate | that source keeps its rows; the run then fails, naming it, and CORDIS's organisations aren't updated |
| Investigator Authors | 60,000 people, 30 minutes of judging; over 5% of rows changed | the rest wait; over 5%, stops |
| NIH PubMed Relinks | 50,000 new rows | stops |
| Work Funders | a staged name has no answer; PubMed's rows fall 5%, or grow 25% to over 1.5M | stops |
| Funder Reported | a list's links fall 5% or grow 25%, or over 1% of its grants are unknown | that list keeps its links; the run then fails |
| Nightly Grants | its checks, below | stops |
| End 2 End | 7.5M works changed | nothing is published until a person clears it |

## Rules the pipeline follows

- **The best record wins.** A grant with several records shows the highest-ranked one: the funder's own data; then a grant DOI,
  Crossref and DataCite alike; then an aggregator such as USAspending; then a number only papers mention. It keeps every
  record's paper links (Kyle, 19 Nov 2026; `nightly_grants/lib/award_source_rank.py`).

## Each stage

**Funders (ROR becomes the registry).**
- The job mints only ROR records typed `funder`, and holds one for a person when one of our funders has a near name. A person
  can approve a ROR record of another type in the `reviewed_ror_mints` list in `CreateOrUpdateFunders` (who, when, why). A
  record already held is decided again only when ROR changes it. Each decision is a row in `funder_decision`.
- A person's corrections are rows in `funders/edits.csv`, copied into the notebook: ROR ids, merges, and names or country (not
  for a funder minted from ROR, which keeps ROR's).
- A merge (a row there, or a successor ROR names) moves the loser's rows onto the winner in most paper-side tables, but not in
  Crossref's, PubMed's or raw. Grants follow only when a person updates `award_funders_basis`, the funder list Nightly Grants reads.

**Funder Names (one matcher for every source).** A Crossref funder DOI printed in a name is cut out first; it never picks the
funder. The answer for a name comes from, in order:
1. the record's own evidence (a ROR id, the funder's grant-DOI prefix, MEDLINE's agency code), or a person's reviewed answer;
2. when several funders share the name, the one whose records hold the grant number beside it, if the name has no answer or
   points to an unrelated funder;
3. in paper text found since 1 Dec 2026, a claim verdict, when several funders share the name or the matcher disagrees with our
   name list (`funder_names_keep`). The claim waits for it;
4. the matcher's stored answer (`funder_name_answers`). A new name the rules can't settle goes to an LLM, whose pick counts only
   when the rules back it;
5. the rules' strong answers (`FunderResolver`). Their weaker ones wait for the matcher.

If the matcher crashes, answers are still written from what is stored, and `FunderMatcherCheck` fails the job. A failed LLM ask
gets three tries, then only the rules can answer; nothing alarms.

**The reader jobs (one per paper source)** turn those answers into `(work_id, funder_id, award_ids)` rows.
- Crossref's and DataCite's keep a pair after its source drops it. PubMed's drops it, and covers only papers from before
  2000 that name a US health agency or the VA.
- Crossref makes a bare grant record (a "shell") in raw for every number it keeps, PubMed for a number raw doesn't have.
  DataCite links only to grants in the last served Nightly Grants run.
- Europe PMC's reader (EuropePMC Work Funders) has no schedule: it is run by hand on a frozen harvest.

**Funders' own lists.**
- Grants: the Awards job, one generated notebook for every source. It writes raw with one MERGE and never deletes.
- Papers: `CreateFunderReportedLinks` mirrors each list, removals included. `funder_reported_work_funders` only adds. It is mostly
  copies of Europe PMC's, DataCite's and PubMed's claims; the only funder lists it still takes are ANR's and Hakai's.

**Nightly Grants (every grant and funding claim, checked before any table is replaced).**
- It fixes each input in `config.prod.json` at one table version, then builds the grants, each with one stable `G` id
  (`openalex_awards`); paper to grant (`work_awards`); and every funding claim (`work_funding_links`).
- It merges records of one grant, and the losing `G` id redirects:
  - a paper's number that holds a grant DOI goes to the one grant carrying it, even under another funder of the same country;
  - one source's two records of a number merge if their details agree, for sources with `fold` 1 and `elect` in
    `identity/grant_keys.csv`;
  - yearly records in NIH's feed join one grant per project, but only for projects on a reviewed list
    (`award_migration_manifest`). About 132,000 projects that arrived in November aren't on it (NIH's own, and CDC's, the VA's
    and others'), so each of their yearly records is still its own grant (R01CA292649 has two).
- An NIH centre's sub-projects keep their own records, but their papers count for the centre.
- A night its checks stop still serves yesterday's tables. The main checks:
  - each grant source, and the served paper–funder pairs, hold at least 98% of the last good night's rows;
  - at most 5,000 grants disappear, and at most 500,000 are new;
  - grants with a US-dollar amount, recipients and grant-to-grant relations fall by at most 1%;
  - at most 5% of search documents are deleted;
  - the served grant links equal `work_awards`.
- Search comes last: if it fails, the tables are tonight's and the missing documents go out the next night.
- More: `notebooks/awards/nightly_grants/README.md`.

**`work_funding_links` and the `work_funders` view.**
- One row per claim: `work_id`, `target` (funder or award), `funder_id`, `award_id`, `source`, `evidence`, `status`.
- The view (`awards/nightly_grants/sql/NIGHTLY-DDL.sql`) holds the served paper–funder pairs, without funders the registry
  doesn't hold or has withdrawn.

**End 2 End and the API.**
- `CreateWorksEnriched` puts `funders` and `awards` on each work from the view and `work_awards`, moving a merged-away work's
  funders to the surviving work. `Guardrails` has no check on funders or awards, but works they change count towards its 7.5M.
- The API's `/works` reads the works index, `/awards` reads `awards-v4`, and `/funders` reads the funders index.

## How each funder's grant list is refreshed

The Awards job reads every row of `notebooks/awards/sources.csv` each night, but a list is only as new as its file on S3. Of 401
rows, 380 are `frozen`: one saved file, never refreshed. The other 21 read the newest file that has been fetched:

| Fetched | Lists |
|---|---|
| weekly, Monday | NSF, NWO, FWF, NIH. FCT too, but its row is frozen at the 6 Nov file |
| monthly, day 1 | Wellcome, CORDIS (one file, read by two rows: `erc` takes its ERC projects, `cordis` the rest), Gates, ARC, Taiwan's NSTC (`grb_nstc_projects`), TÜBİTAK |
| by a person, until its monthly fetch job ships (oxjob #3524) | `europepmc_grants`: the grant lists that funders register with Europe PMC |
| only when a person runs the fetch | KAKEN, Research Council of Norway, Gateway to Research, Illinois Campus Research Board, AEI, IATI (FCDO, Sida, Norad) |

Some rows' `fetch_cadence` says otherwise; the job only tells `frozen` from the rest. Nothing alarms when a fetch stops.

## Adding a source

**1. A new funder.** Only ROR makes funders. If ROR doesn't have it, ask ROR to add it. If ROR has it under another type, add it
to `reviewed_ror_mints`.

**2. A funder's own grant list** (the common case).
1. Save the file under `s3://openalex-ingest/awards/<funder>/`: a dated `.parquet`, or one frozen object.
2. Add a row to `notebooks/awards/sources.csv`, and its mapping, `notebooks/awards/sources/<source>.sql`.
3. If it gathers several funders' grants, say whose they are in `notebooks/awards/nightly_grants/owners/source_owners.csv`.
4. Run `python3 scripts/gen_awards_sql.py` and commit it all. CI runs it with `--check`.

The Awards job loads it that night. Don't write a new loader notebook. For finding and downloading a funder's data, see
`plans/awards/how-to-add-a-funder-v2.md`, steps 0–1; its later steps are out of date.

**A funder that registers its grants with Europe PMC** (many medical charities do) needs no new source. Set `load` to `yes` on its row
of the fetcher's `europepmc_grants_funders.csv` (in oxjob #3524's kit until the fetcher ships to `notebooks/awards/fetchers/lib/`), and add its id to the `europepmc_grants` row of `sources.csv`. If we
already load the funder's own feed, compare first: a better feed keeps its place through `COPIES_FOR_FUNDER` in
`award_source_rank.py`. A website copy of the same grants retires through the reviewed pair list (`feed_twin.py`).

**3. A funder's own list of the papers it funded.** In `notebooks/awards/CreateFunderReportedLinks`, add a `<source>_listed`
view, its line in `link_listed`, and a row in `link_sources`. Use the name its grants have in `sources.csv`, and load the grants
first, or the job fails. Nightly Grants serves its links with the source `funder_list`. A list with no grant numbers also needs
its source in `CreateFunderReportedWorkFunders` and in `SOURCE` (`nightly_grants/lib/funding_links.py`), as Hakai's has.

**4. A new paper source** (a new place papers name their funders).
1. **Stage its names.** Add a `notebooks/awards/Stage<Source>FunderMentions` notebook, and a task for it before
   `funder_resolver` in `jobs/funder_names.yaml`. Names are matched only there, never in the reader.
2. **Give it its own reader**, `jobs/<source>_work_funders.yaml`. Copy PubMed's (`CreatePubmedWorkFunders.sql`), but unless the
   source ties each number to one funder, use only the numbers Funder Names `kept`, as Crossref's reader does.
3. **Have Nightly Grants read that table.** In `notebooks/awards/nightly_grants/`, change `LEGS` in `lib/work_awards.py`;
   `SOURCE` and `PAPER_READERS` in `lib/funding_links.py`; `REQUIRED_INPUTS` in `lib/nightly_runtime.py`; and the inputs and
   `funding_links.direct_claims` in `config.prod.json`. If the reader makes shells, give them `priority` 0,
   and add it to `DEPOSITED` in `lib/work_awards.py` and every copy of that list (search for `'europepmc_work_funders'`), or
   they count as real grants.
4. **Don't add it to `funder_reported_work_funders`**, whatever that notebook's header says: the table never drops a link.

**Every new funding job** goes in `databricks.yml`'s include list, with the tags `area: funding` and `stage`
(`notebooks/awards/tests/test_funding_job_tags.py` checks them).

## Not finished, 14 Dec 2026

- DataCite's funder claims (not its grant links) still reach Nightly Grants through `funder_reported_work_funders`, so a dropped one
  stays served. Europe PMC's and PubMed's come from their own tables (`direct_claims`). DataCite waits for two things: its own table
  keeps dropped claims too, and some repositories blanked their whole funding field (the British Library's, 15 Sep 2026), which is
  no correction.
- Some funders are still loaded by their own notebooks, run by hand: ten in the job CreateFunderSourcedAwards, others in no
  job. Gateway to Research is one of the ten, and also has a row in `sources.csv`.
