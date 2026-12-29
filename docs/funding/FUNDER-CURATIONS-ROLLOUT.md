# Grant curations (oxjob #3033): turning each switch on, checking it, rolling it back

None of the grant-curation SQL had run on a warehouse when it was pushed. So every change to an **existing** job sits behind a
switch that is off in prod, and off each job runs exactly what it ran before #3033:

| Switch | Where | Changes (when on) | Check first |
|---|---|---|---|
| job `Funder_Curations` PAUSED | `jobs/funder_curations.yaml` | new job: mirrors users-api's views, writes the curated tables and exports | its own first run |
| `funder_names` | `notebooks/funders/curations/rollout.json` | Funder Names: alternate and excluded names, formats in number resolution | `notebooks/funders/FunderCurationsCheck.sql` |
| `curations.enabled` | `notebooks/awards/nightly_grants/config.prod.json` | Nightly Grants: facts, funder claims and releases, people on grants, the audit | a Nightly Grants check run |
| `curations.new_records` | same | Nightly Grants: reported grants and uploads become grant records | a check run with it on |
| `curations.apply_merges` | same | Nightly Grants: grant merges retire the merged record | a check run with it on |
| `curation_receipts` | `rollout.json` | End 2 End's CurationReceipts: receipts for grant curations and uploads | `notebooks/end2end/CurationReceiptsFundingCheck.ipynb` |
| `funders_api_description` | `rollout.json` | Sync Funders to Elasticsearch: a funder's curated description | `notebooks/funders/CreateFundersAPIDescriptionCheck.ipynb` |

Off-state proof: with `rollout.json` all false, `FunderResolver.sql`, `FunderResolverNumbers.sql`, `FunderResolverFunctions.sql`,
`CurationReceipts.ipynb` and `CreateFundersAPI.ipynb` are byte-identical to origin/main before #3033 (`git diff aa50aee3 -- <file>`
is empty); with `curations.enabled` false Nightly Grants issues no curation statement and builds main's receipts SQL
(`tests/test_award_curations.py`, `test_eu_fold.py`). A `rollout.json` switch takes effect by regenerating and pushing:
`python3 scripts/build_funder_resolver_notebook.py` and `python3 scripts/build_funder_curation_switches.py` (each has `--check`).
Every push here is Kyle's yes, as for any walden push.

## 0. Before anything: users-api

users-api's migrations 139 and 140 (and `decided_by` on `author_award_curations`) are live. On warehouse `3996dc0a9b183ce3`:

```sql
SELECT 'funder' v, count(*) FROM openalex_users.public.funder_field_curations
UNION ALL SELECT 'award', count(*) FROM openalex_users.public.award_field_curations
UNION ALL SELECT 'author', count(*) FROM openalex_users.public.author_award_curations
UNION ALL SELECT 'upload', count(*) FROM openalex_users.public.funder_upload_awards_export;
SELECT decided_by, count(*) FROM openalex_users.public.author_award_curations GROUP BY 1;   -- owner | funder | staff
```

## 1. Push walden with every switch off

Next morning, check nothing moved: Funder Names, Nightly Grants and End 2 End green, and

```sql
SELECT status, details_json:counts FROM openalex.awards.award_nightly_runs ORDER BY started_at DESC LIMIT 1;
-- no key starting award_curations_ or curations_unbound_
```

Rollback: revert the commits and push.

## 2. Funder Curations job

Unpause it (Jobs UI, or set `pause_status: UNPAUSED` and push), or run it once now:
`databricks jobs run-now --json '{"job_id": <Funder Curations job id>}' --no-wait --output json`. Then:

```sql
SELECT count(*) FROM openalex.funders.funder_field_curations;            -- = users-api's view
SELECT kind, property, outcome, reason, count(*) FROM openalex.funders.funder_curation_outcomes GROUP BY ALL;
SELECT status, checked_by, reason, count(*) FROM openalex.awards.researcher_award_checks GROUP BY ALL;
SELECT provenance, count(*) FROM openalex.awards.curated_awards_raw GROUP BY 1;
SELECT * FROM openalex.awards.funder_upload_loads ORDER BY changed_at DESC LIMIT 20;
SELECT kind, count(*), max(run_date) FROM openalex.curations.funder_exports GROUP BY 1;
SELECT * FROM openalex.curations.funder_export_runs ORDER BY run_date DESC LIMIT 1;
```

Nothing an existing job serves reads these until a switch below is on. Rollback: pause the job.

## 3. `funder_names` (Funder Names)

1. After a normal Funder Names night (19:30 UTC, about 2 hours), open `notebooks/funders/FunderCurationsCheck.sql` in the
   workspace's git folder at the pushed commit and Run all on warehouse `3996dc0a9b183ce3`. It copies tonight's names, lookup
   and answers to `openalex.funders.fcheck_*` and runs every statement the switch adds on the copies. Every cell must succeed.
   Its last cell's deltas are 0 until funders curate. After that they are the curated alternates and exclusions, the
   excluded answers and the numbers a format keeps.
2. Set `"funder_names": true`, run `python3 scripts/build_funder_resolver_notebook.py`, commit and push.
3. The next night:

```sql
SELECT count(*) FROM openalex.funders.funder_mention_resolution WHERE hold_reason = 'excluded_by_funder';
SELECT count(*) FROM openalex.funders.funder_mention_number_resolution WHERE reason = 'fits the funder''s own format';
SELECT rule, decided_by, count(*) FROM openalex.funders.funder_curated_names GROUP BY ALL;
```

   Also check that the readers at 23:00 UTC (Crossref, DataCite and PubMed Work Funders) ran green.

Rollback: set it to `false`, regenerate, push. The next run is main's SQL again, and the curated tables stay but are unread.

## 4. Nightly Grants: `curations.enabled`, then `new_records`, then `apply_merges`

A check run (`stop_before_apply`) stops before any grant changes state and before anything is published. It is refused unless everything it writes is in `openalex_dev`,
because a run gives new grants permanent ids before any gate. So copy the registry tables (`award_entities`, `award_keys` and the other
`award_*` state) to a dev prefix with shallow clones, and pass in `overrides_json`: `stop_before_apply` true, `registry_prefix` the copy,
`scratch_prefix` and `check_scratch_prefix` two other dev prefixes, `write_fence` those three, `legacy_lock` null, `sync.mode` none, and
`curations.enabled` true.

```sql
SELECT status, error, details_json:counts FROM <registry copy>award_nightly_runs ORDER BY started_at DESC LIMIT 1;
-- status CHECKED; no award_curations_error_* key; award_curations_<kind>_<status> counts as expected
SELECT kind, status, reason, count(*) FROM <check scratch>award_curation_audit GROUP BY ALL;
```

When it is CHECKED, set `"enabled": true` in `config.prod.json` and push. Then do a second check run with
`{"stop_before_apply": true, "curations": {"enabled": true, "new_records": true, "apply_merges": true}}`. It should be CHECKED,
with `curated_raw_rows`, `award_merges_merged` and `award_merges_held` in counts as expected, and a `curated_rows` row per
family in the check audit. Only then set `new_records`, and separately `apply_merges`, to true and push each.

Rollback:
- `enabled: false` is main's night from then on, unless curated grant rows were already served.
- If curated grant rows were served, keep `enabled: true` and set `new_records: false`. The curated families keep a 0-row
  receipt, so their grants are withdrawn (GONE), never stopping the night as RENUMBER. More than 5,000 such grants: give that
  night `{"gone_fuse": <n>}` in `overrides_json`.
- `apply_merges: false` stops new merges. A merge already applied is a registry redirect: undo it by hand (staff).

## 5. `curation_receipts` (End 2 End)

1. After an End 2 End night, run `notebooks/end2end/CurationReceiptsFundingCheck.ipynb` on warehouse `dbe304ffcfe49bf9`. It
   stages tonight's receipts with the grant part on into `openalex.curations.curation_receipts_check`; no MERGE and no run row.
   Its last cell must show `duplicate_ids` 0 for every kind (the notebook's guard).
2. Set `"curation_receipts": true`, run `python3 scripts/build_funder_curation_switches.py`, commit and push.
3. The next morning:

```sql
SELECT kind, outcome, reason, count(*) FROM openalex.curations.curation_receipts
WHERE kind IN ('funder_field','award_field','award_merge','author_award','reported_award','award_review','funder_upload') GROUP BY ALL;
SELECT * FROM openalex.curations.curation_receipt_runs ORDER BY run_date DESC LIMIT 1;
```

Rollback: set it to `false`, regenerate, push. The next run's MERGE deletes those receipts (`NOT MATCHED BY SOURCE`); users-api
keeps the fields it already stored.

## 6. `funders_api_description` (Sync Funders to Elasticsearch)

1. Run `notebooks/funders/CreateFundersAPIDescriptionCheck.ipynb` on warehouse `3996dc0a9b183ce3`. It builds the funders table
   with the switch on into `openalex.funders.funders_api_description_check`. Expect `rows_check = ids_check = rows_served`, and
   `descriptions_changed` = the funders with a curated description.
2. Set `"funders_api_description": true`, regenerate, commit and push.
3. After the next 02:00 UTC run:

```sql
SELECT a.id, a.description FROM openalex.funders.funders_api a
JOIN openalex.funders.funder_curated_descriptions d ON d.funder_id = a.id;
```

Rollback: set it to `false`, regenerate, push. The next run serves the registry's descriptions again.
