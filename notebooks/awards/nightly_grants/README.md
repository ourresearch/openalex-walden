# Nightly grants job: what changed vs the deployed release chain (stableid-r1-prod)

Base = the deployed code (build/deployed/, exported 09-29 from /Workspace/Users/rohan@openalex.org/stableid-r1-prod).
build_awards.py and work_awards.py are generated from the deployed files by port_build_awards.py / port_work_awards.py
(anchored edits; a test fails if the lib files drift from the scripts). create_api.py: 5 anchored edits. sync_awards.py and
nightly_runtime.py are new (they replace the release wrapper).

## Removed (the wrapper)
- NightlyD0 pins, quiet window, legacy/registry producer lineage, protected-interval rechecks; CaptureD0 run-scoped copies; PrepareRelease manifest.
- Works receipt + wait on End-2-End (WaitAndReceipt, works barrier, missing-links ledger, rev2 revision). Awards/API can lag works by a day.
- award_runs 12-phase journal, tombstones, adoption, inject hooks, per-release table sets (~110/night), evidence Volumes, code-SHA pinning.
- Dead paths (no gtr_deferred / hrb_* outputs in the live release n20260925): GTR-deferral gates, HRB gates, award_key_conflicts logging.

## Kept unchanged (identity + linking)
Everything in deployed build_awards.py / work_awards.py except the edits listed in the port scripts: component grouping, collision
recovery, NATIVE keys, NATIVE/STAGING disagreement stop, funder canonicalisation, shell retirement, redirect traversal, reverse gate,
metadata election, DOI-pair metadata fill, embedded-link resolution, all nine link legs + election, API content-hash updated_date.
All ~95 deployed checks run, including NATIVE_CONTINUITY, OBSERVATION_CONTINUITY, ONE_BINDING_PER_OBSERVATION, ALLOCATION_FUSE, GONE_FUSE.
The migration-manifest retirement path stays, driven by an optional approved input (config extra_inputs.migration_manifest) for HRB-style cleanups.

## Replaced
| was | now |
|---|---|
| inputs pinned by NightlyD0, read by time travel, copied by CaptureD0 | each input read once at the version current at run start; views copied at start |
| D0 relations (crossref/datacite records, funder map, normalization, normalization_work) built per cohort | rebuilt each run from those inputs, same SQL; 17 identity-relevant D0 gates kept |
| funders fixed pin (v34) | current funders; a funder merge canonicalises through the map (ownership changes still need proof: DIRECT_CORRECTION_UNPROVEN) |
| receipts hard-coded true (CaptureD0.r1.py:219) | per-family completeness: today's observations >= 98% of the last successful run's, else the run stops |
| last_state / previous_bindings from the last ACCEPTED release | last_state = live awards table (public = ACTIVE) + registry; previous bindings in award_bindings_last, carried by each successful run |
| merge_doi_pairs from release outputs | award_merge_doi_pairs (seeded from n20260925) |
| registry lock + tombstones | award_nightly_lock (compare-and-set; taken over only if the holder's run row is finished or its Databricks run is terminated) + max_concurrent_runs 1 |
| award_runs journal | award_nightly_runs: one row per run (versions read, counts, check results, error) |
| ES full re-sync every release | only new/changed documents (updated_date >= last successful search publish, or missing from the index); redirects, deletes and all scan verifications as before |

## Added
- Links on merged-away works move to the surviving work, before the final (work, award) dedupe. The survivor comes from the
  one map End 2 End and the API's redirects use, openalex.works.merged_work_ids_map (#2006: one live winner per loser, chains
  followed; a loser that is live again is left out). A link moves only to a served survivor and never off a served work. Until
  2 Dec 2026 Nightly walked raw merged_work_ids itself, which disagreed with the map on about 779K losers (oxjob #2652).
- Never-public ACTIVE ids (minted by a run that failed before its swap) that nothing binds today become GONE (never served, nothing to renumber).
- Write fence: every write target must start with a configured prefix (dev: openalex_dev.rohan_lab.ngr_).
- Dates no grant can have are not served (`lib/award_dates.py`, config `date_guard`, oxjob #4162): a year below 1000 or above 2100,
  an end more than a year before the start (both go, unless the end is the 1900-01-01 / 1970-01-01 placeholder), an end more than 60
  years after the start. Runs after work_awards and before curations (a curated date wins); counts date_guard_range/order/span.

## Link curations (optional input, oxjob #2144)
`extra_inputs.link_curations` names End 2 End's Delta mirror of users-api work field curations
(`openalex.works.work_field_curations`, filled by `Sync_Work_Field_Curations` at 03:00 UTC; oxjob #2652: a grant link is the
works list field `awards`, beside `referenced_works`). Columns `curation_id, work_id, property, action, value, user_id, created,
updated_datetime`. Nightly reads `curation_id, work_id, property, action,
value, created` by name, so `user_id` reaches no scratch table, and only rows with `property` `'awards'` or `'funders'` and action
`'add'` or `'remove'` (other properties and actions are not read; funders rows become `funder_curations_keyed`, applied by
`funding_links.py` as rows of the funding links table). `value` is the award id; ids as numbers or OpenAlex ids/URLs.
Name the Delta table itself, not a view over it: `bind()` copies a non-Delta relation whole (every column) into scratch.
Each row moves to the surviving work and the award's current id. A work id that
cannot be read reads `NO_WORK` and does nothing. Per (work, award) one row decides: rows made on that work and award before rows
carried over by a merge or redirect, then the latest (`created`, then `curation_id`). A winning add is served with or without a
computed link; on a work that is not served it reads `NO_WORK` and is not linked. A winning remove takes the link out whatever
produced it, and a pinned ADD list's row for it reads `OUTRANKED`. Against a pinned SUPPRESS list the remove wins: the curated add
reads `OUTRANKED`. A grant remove keeps the work's funder, as SUPPRESS lists do: the funding links table keeps the link as a
`suppressed` row and `work_funders` serves its funder. A funder remove (`property='funders'`) is the one that takes the funder,
and that funder's grants on the work, off it.
One audit row per curation in `work_award_list_audit` (`list_name='curations'`, `source` = curation id): `ADDED`, `ALREADY_LINKED`,
`REMOVED`, `NOT_SERVED`, `SUPERSEDED`, `OUTRANKED`, `NO_WORK`, `UNRESOLVED`, `NO_DOCUMENT`. A funder curation's rows carry
`detail='funder'`: its own row (`funding_links.audit_funder_curations`, written once the funding links table says what it did) reads
the same words (a remove `REMOVED`, or `NOT_SERVED` when the paper doesn't carry the funder; an add `ADDED`, or `ALREADY_LINKED`
when another source serves it), and a remove has one more row per grant it took off (reason `funder_removed`); a grant add it
beat reads `OUTRANKED`. A row never stops the night, except
on a migration-manifest night (below).
No volume fuse here: users-api caps a researcher at 1,000 edits a day, and the Sync's own guards (an empty source; a decline of
more than 10 rows plus deleted accounts' rows) protect the mirror. A row reaches the API two nights after it is written: the Sync
copies it at 03:00 UTC, this job applies it at 00:00 UTC the next day, End 2 End serves it at 03:00 UTC.
Nightly keeps no state between nights for curations and needs no first-night override. Rollback: remove the config line.
On a night an award retires through the migration manifest, `UK_LINEAGE_MAPPED_LINKS_PRESERVED` (`uk_lineage`),
`REGISTRY_TWIN_MAPPED_LINKS_PRESERVED` (`registry_twin`) and `FUNDER_TWIN_MAPPED_LINKS_PRESERVED` (`funder_twin`) keep last night's link to the retired award only as a link to its target
that is still a candidate or was removed by a SUPPRESS row. A curated add passes them: one that still applies moves to the target;
an undo is a newer remove row (users-api never deletes a grant curation), so a SUPPRESS row; and a link last night's audit says
only a person's add made (`ADDED`), whose curation no longer applies (its row went with a deleted account, or its work left the
served set), is an explained removal (`list_legs.dropped_curation_pairs`). A computed link that is really lost still stops the
night. Not a curation gap:
`MIGRATION_PUBLIC_DOI_NO_PAPER_LINKS` (`build_awards`) refuses a public-DOI manifest pair whose loser has any live link, a
standing curated add the same as a computed or pinned one; it is a condition on approving the manifest.

## Grant curations (config `curations`, oxjob #3033; `lib/award_curations.py`)
Funders, researchers and staff fix grant records through users-api `POST /curations`; the Funder Curations job
(`jobs/funder_curations.yaml`, 19:00 UTC) mirrors the views and decides the checks, and this job applies them. The last
curation wins per slot and beats every source.
- **Facts and the funder** (`award_field_curations`, action `replace`): after `work_awards.run`, the winners are laid over the
  served record: `funder` (an F id claims the grant, `''` releases it), `amount`, `currency`, `title`, `description`, `start_date`,
  `end_date` (and their years), `funder_scheme`, `funding_type`, `lead_investigator` (A id or `{given_name, family_name, orcid}`).
  The registry identity, the id and the paper links do not move; `work_awards`' award struct is rebuilt for grants whose funder
  or title moved. An unreadable value is `INVALID` and never enters its slot.
- **Merges** (`merge_into`): a retirement like a rule or manifest one, admitted only when it passes every retirement gate
  first (else `HELD` with the reason). Off until `apply_merges` (after a check run).
- **A person on a grant** (`author_award_curations` `awards` add/remove, and served reported grants): linked to the slot that
  prints their ORCID or family name, else appended to `investigators[]`; a remove takes the profile off the award, the Award
  Investigator Authors job's link too (`award_investigators.links_relation`).
- **Curated grant rows** (`curated_awards_raw`): `funder_upload` (old number 3, rank 1: the funder's own data) and `researcher`
  (old number 0, rank 4, a checked report) join `raw_v` and go through identity like every raw row. Off until `new_records`
  (after a check run). Both families always have a receipt (0 rows on a night without any), so a grant one of them served is
  withdrawn, never left RENUMBER.
- One row per curation in `award_curation_audit` (published in the night's swap); CurationReceipts reads it.
- Guarded: every error is caught and counted (`award_curations_error_*`), no check row is written, and the night runs as it
  would without curations. Master switch `curations.enabled` (false in prod): off, none of this runs and the night's SQL is
  main's. Turning each switch on, the check runs and rollback: `docs/funding/FUNDER-CURATIONS-ROLLOUT.md`.

## Institution matching: country guard and affiliation-matcher answers (proposal, oxjob #1518 workstream D23)
`sql/api_payload.sql` builds `institution_awarded` from the affiliation names on the award (for the sources in `lead_organisation_sources`, the lead
organisation when none matched: see Organisation recipients below). Three changes:
- **Country codes.** `country/award_country_lookup.csv` maps each source's free-text `affiliation.country` to ISO 3166-1 alpha-2
  and says per source what the field means (its `*` row): the organisation's country, a US state (RWJF), the project's country
  (IDRC; NSF's place of performance), the investigator's own country (Kavli), or a constant the ingest notebook wrote. Only sources whose field is the organisation's country give a code; a source
  with no `*` row gives none. `lib/award_country.py` validates the file every run and inlines it into the query.
  NIH intramural awards (activity code Z..) with no country count as US.
- **Country guard.** A matched institution is dropped when the award's affiliation has a country code and the institution is in
  another country (territories count as their sovereign state). No code on either side never drops a match.
  `INSTITUTION_AWARDED_DROP_FUSE` stops the night if awards with an institution fall by more than `institution_drop_fuse` (10%).
- **Matcher answers (optional input).** With `extra_inputs.affiliation_answers` set, a name the affiliation matcher has answered
  (`openalex.institutions.affiliation_matcher_answers`, what works read since 09-28) takes its ids; other names keep the legacy
  lookup. Remove the config line and every name is back on the legacy lookup; the guard works either way.
Also: a NaN model score no longer passes the threshold (318 names were given the same five institutions).
New source with a country field: add its `*` row to the CSV (see `country/build_country_lookup.py` for the columns) or it gets no codes.


### Organisation recipients in the funding-flows release (#1570)

`CreateAwardRecipientsRaw` supplies `kind=organisation` from USAspending (four feeds), IDRC, generic IATI and Gates.
The generic IATI adapter keeps role 2 (`partner`) and role 4 (`implementing`), including partners on rolled-up child activities.
A publisher/extending agency's own role-2 row is not a recipient; an implementer that also co-funds remains a recipient.
The other feeds use `lead`. USAspending rows explicitly typed Individual (business type P) do not become organisations. The original organisation country is normalised independently of landing countries.

CORDIS and ERC organisations and countries come from `CreateCordisRecipients`, a task of the Awards job after every run, built from
the newest CORDIS object's `organisations_json` (every organisation CORDIS lists on the project). Roles keep CORDIS's label:
coordinator `lead`, participant `partner`, thirdParty `third_party`, associatedPartner `associated_partner`,
internationalPartner `international_partner`, and CORDIS's own MSCA `partner` `partner_organisation`. Country rows and their
EC-contribution shares come from the beneficiaries only (coordinator and participants), and so do organisation shares:
a lead or partner row's share is its EC contribution over the beneficiaries' total (#3291); the other roles' share is null.
`institution_awarded` stays the coordinator's.

Innovate UK's partners come from `CreateInnovateUKRecipients`, the task after that one, built from `organisations_json` in the object
`sources.csv` names: UKRI's lead participant `lead`, every other `partner`, each with its share of the project's award (#2014). The
award's amount is the project's total, so partner amounts are share x amount. A partner UKRI gives no figure for has no share.
Where that list names a project's lead, Gateway to Research's row for it gives way: it names the lead only, with no share.

Wellcome's organisations and countries come from `CreateWellcomeRecipients`, the task after that one, built from the newest Wellcome
object: the grant's organisation `lead`, and each place in the workbook's "Additional Location Data" sheet that Wellcome marks as
receiving funding `partner` (#4091). Wellcome gives no shares, so a grant's countries split equally.

`recipients[]` contains `{id, display_name, ror, country_code, role, share, basis, asserted_by}`.
It is sorted deterministically, capped at 100 for display, and uncapped in `recipients_full` for filters and hashing.
An unmatched organisation keeps its source name in `display_name`, with null `id` and `ror`.
Matches reuse an explicit ROR, an existing affiliation matcher answer, or an unambiguous exact institution name.
Empty matcher answers are final; multiple surviving institutions are ambiguous and leave the organisation unmatched.
The existing sovereign/territory country guard applies. Reviewed wrong name/id pairs in `recipients/match_exclusions.csv` stay unmatched; this does not modify the shared answers. No matching requests are sent.

`asserted_by=funder` describes the recipient assertion; `basis` is `ror`, `affiliation_matcher`, or `institution_name`
for an institution match, otherwise the source assertion's `funder_reported`. Organisation shares are retained only when
the source supplies them; they do not participate in the country/region allocation.
`institution_awarded` takes the matched `lead` organisation of a grant that names a person when no affiliation on it matched an
institution (`lead_organisations` in `sql/api_payload.sql`, oxjob #2032), for the sources in config `lead_organisation_sources`
(GtR; absent or `[]` = off). Partner and implementing organisations never count. The research classifier reads
`institution_awarded` as before.

Deploy the expanded producer and mapping with USD, recipient geography and research scope in one release.
The content hash adds an organisation wrapper only for nonempty arrays: other awards keep the previous release's hash exactly.
`clear_funding_flows` clears the organisation arrays along with the other fields, and with them the institutions that came from a lead
organisation. Missing source rows, ambiguous source
assertions, and unexpected losses in recipient awards, institution matches or memberships stop the nightly.
