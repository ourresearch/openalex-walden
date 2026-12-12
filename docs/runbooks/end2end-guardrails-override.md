# Runbook: publish a bulk works change overnight with a Guardrails override

Use this when a walden change will re-stamp more than ~5M `openalex_works` rows in one End 2 End
run (Guardrails Check 1 fails at **7,500,000** `records_changed_by_run`), and you want the wave
published overnight without anyone rerunning the job by hand in the morning. Since 2026-09-23 the
normal way is a pre-cleared row that the scheduled run reads (section 2); the manual run with the
parameter is the fallback (section 3b).

## 0. Rules that do not bend

- **Whoever pilots a change owns its pre-clear (Jason, 2026-10-14).** For Jason's changes, the job
  session that owns the change sizes it, asks Jason for the write and the capped pre-clear in one
  question, and on his yes runs `scripts/preclear_e2e.py --by jason` itself, then tells Casey in
  #dev (informed, not a gate). Casey pre-clears his own changes with `--by casey`. Always with a cap
  (`--max-changed` / `--max-deleted`) sized from the planned change. Never route someone else's
  change through Casey: it piles work on him and makes him answer for changes he didn't make. This
  replaces the 2026-10-06 rule that Casey runs every pre-clear and agents never do.
- Never change the job-level parameter defaults (`guardrails_override` etc. must stay `"false"`).
  The override is a run parameter on one `run-now`, or a row in `openalex.works.e2e_overrides`
  whose window covers exactly one nightly.
- Bypass only the class that will fire: `guardrails_override` (quality gates incl. Check 1),
  `deleted_works_guard_override`, `deleted_locations_guard_override`, `wunpaywall_guard_override`.
- If the blast radius is genuinely unknown, do not override. Let the scheduled run trip, read
  `records_changed_by_run` and the diff in the morning, then decide.
- **Cap every pre-clear to the planned size** (Casey, 2026-10-06): `--max-changed N` for
  `guardrails_override` (Check 1's threshold becomes N), `--max-deleted N` for
  `deleted_works_guard_override` (TrackDeletedWorks and the ES delete abort above N or above their own
  0.5% line, ~2.25M works, whichever is larger: a row raises the line, never lowers it, since
  12 Dec 2026, oxjob #2871). N = the planned change plus a normal night's stamps plus headroom; recent unforced
  nights stamp 3–7M.
- **Name every planned loss: a row raises only the checks it names** (oxjob #2005, from the
  Thu 5 Nov 2026 run). `--max-loss works=N,abstracts=N,...` sets each loss check's threshold to N
  (Guardrails Checks 2–9 and the curation decline gates); a check the row doesn't name keeps its
  own line (2M works; citations 5%; curations 10 rows). Until 4 Nov a capped row raised Check 1 and
  switched every other check off, so 6 nights since 21 Sep accepted a failed loss check whose plan
  lived only in the row's prose. `--max-deleted N` also names `works=N`. A merge of N works can
  drop each "works with X" count by up to N: count the losers that carry X and name the ones over
  2M (on 7, 8, 12 and 24 Oct the merges' abstract losses were never named). Names: `works`,
  `abstracts` (both abstract checks), `affiliations`, `institutions`, `fulltext`, `citations`,
  `missing_author_ids`, `work_author_curations`, `location_curations`.
- **One row per flag per night.** The first change files it; every later change raises it in place
  with `--raise` and the night's new totals (preclear_e2e.py refuses a second row).

## 1. Size it (before merging)

Anything feeding `CreateWorkAuthorships` / `CreateWorksEnriched` fans out: institution ancestors,
author ids and **author display_name** (embedded in `authorships[].author.display_name`, which is
hashed), affiliations, topics, locations, types. Count works, not entities:

```sql
-- example: works touched by a set of changed authors
SELECT COUNT(DISTINCT work_id) FROM openalex.authors.author_works_staging
WHERE author_id IN (SELECT id FROM <changed_authors>);
```

Under ~5M: ship normally. 5M to 7.5M: ship, expect a pass, check in the morning. Over 7.5M: this
runbook, or the ramp in section 6. Over ~10M also drops ES replicas for the works sync (3h38m for
52M docs on 2026-09-22 vs ~20 min normally); say so in #dev.

## 2. Pre-clear the scheduled run (the normal path)

The nightly runs at its usual time and clears its own gate. No manual run, no pause, nothing to
cancel, no collision with the schedule, and a bundle deploy cannot undo it.

How it works (oxjob #2005): every capped gate in `walden_end2end` (each Guardrails check, the
curation decline gates in SyncWorkAuthorCurations and SyncLocationCurations, TrackDeletedWorks /
delete_works) asks one function, `openalex.works.e2e_cap(flag, metric)` /
`e2e_gate(flag, metric, amount, line, param)` (`notebooks/end2end/e2e_gate.sql`), how far tonight
may go on its metric: its own line, or the cap an open row in `openalex.works.e2e_overrides`
names for that metric (`max_changed` for stamps and deletions, `max_loss[metric]` for the rest;
several rows: the smallest cap). The job parameter `"true"` (a manual run) still opens everything.
On/off switches with no size (`keep_replicas`, `hash_rebaseline`, the locations and Wunpaywall
flags) keep `e2e_override_active(flag, param)`. BuildLakebaseWorksDocs' two "upstream looks
broken" floors open only on the parameter. `scripts/preclear_e2e.py` binds each row to one run:
the window opens at that run's 03:00 UTC start and closes 18 h later (the run and a same-morning
repair), so a row filed in the afternoon can't touch a repair of the night before. Guardrails
prints each open row and what it names, and records per metric the `threshold` it judged against
and the `preclear` rows that set it; `note = 'preclear'` when a named cap passed a check over its
line.

Evening sequence (all times UTC; nightly = 03:00 UTC = 21:00 CST / 22:00 CDT, since 24 Nov 2026, oxjob #2473):

1. **Land the change upstream** if it lives in a separate job (Authors, 63282467302934, ~25 min;
   scheduled 12:00 UTC, which is *after* the nightly reads it, so hand-run it now):
   ```
   databricks jobs run-now 63282467302934 --no-wait --output json
   ```
2. **Verify the upstream build.** Count what changed and spot-check ten rows. For #1297:
   `COUNT(*) ... WHERE updated_date >= '<today>'` on `openalex_authors`.
3. **Tell Casey in #dev**: what change, how many works, pre-cleared on purpose, replicas dropped
   if over ~10M, no action needed.
4. **The change's owner pre-clears** (from desk; `databricks` CLI authenticated), capped to the planned size:
   ```
   scripts/preclear_e2e.py --max-changed 12000000 --reason "oxjob #1309 fallback cleanup, 10.9M works" --by jason
   scripts/preclear_e2e.py --max-changed 22M --max-loss abstracts=6M --reason "#1800 stand-ins, ~6M lose an abstract" --by jason
   scripts/preclear_e2e.py --flags guardrails_override,deleted_works_guard_override --max-changed 21.5M \
       --max-deleted 7.5M --max-loss abstracts=7M,affiliations=3M,institutions=3M --reason ... --by ...
   scripts/preclear_e2e.py --raise --max-changed 34M --max-loss abstracts=7.2M --reason "+ #1528 ..." --by jason
   scripts/preclear_e2e.py --list      # open windows (max_loss shows what each row names)
   scripts/preclear_e2e.py --cancel --night <CT evening> [--flags X]   # close one run's rows (changed your mind)
   scripts/preclear_e2e.py --cancel --all                              # close every open window, every night
   # any of them with --dry-run prints the SQL instead
   ```
   Default target is the next 03:00 UTC; `--night 2026-09-24` (the CT evening date) targets a
   later one. Only the flag class that will fire; `guardrails_override` never authorises a mass
   delete or an oversized feed.
5. Go to bed. Task timeline from a 03:00 start (Nov 2026 runs): Works_Base ~06:45-08:05,
   Authorships ~10:15-11:50, Guardrails ~11:10-12:20, works ES sync to ~14:25, Full_Snapshot
   ~11:35 to ~13:50.

## 3. Morning checks

```sql
SELECT run_ts, metric, value, baseline, value - baseline AS change, threshold, preclear, accepted, note
FROM openalex.works.guardrails_history
WHERE run_ts = (SELECT MAX(run_ts) FROM openalex.works.guardrails_history) ORDER BY metric;
```
Expect `accepted = true`, `note = 'preclear'` when a named cap passed a check over its line
(`'override:param'` for a manual run; before 4 Nov `'override:table'`), the stamps ≈ your estimate
plus a normal night (1M to 3M), and each named loss within its `threshold`. Then confirm the defaults are still false:
```
databricks jobs get 616701029470182 --output json | python3 -c "import json,sys; print([(p['name'],p['default']) for p in json.load(sys.stdin)['settings']['parameters']])"
```
Spot-check one changed record through a list filter or Elasticsearch, not a single-entity GET
(`/works/{id}` is Lakebase-first and lagged the run's stamp by hours on 2026-09-23), and post
the outcome in the same #dev thread. The next scheduled nightly should show a normal count.

## 3b. Fallback: manual run with the parameter (only when it must publish before 03:00 UTC)

Worked example: 2026-09-22, oxjob #1297 author served names, 52.35M works. Override run
495961030777985 started 04:12 UTC, green at 11:04 UTC. The job id goes inside the JSON
(`--job-id` is not a flag on `run-now`):

```
databricks jobs run-now --json '{"job_id": 616701029470182, "job_parameters": {"guardrails_override": "true"}}' --no-wait --output json
```
Confirm the parameter took: `databricks jobs get-run <run_id>` shows `guardrails_override`
with `"value": "true"`. Then deal with the schedule:

- **Pausing the schedule with `databricks jobs update` does not hold.** The job is
  bundle-managed (`deployment.kind: BUNDLE`, `jobs/walden_end2end.yaml` says
  `pause_status: UNPAUSED`) and `deploy-databricks.yml` redeploys it on every push to `main`.
  Seen 2026-09-22: paused 18:35 CT, silently unpaused by an unrelated push at 22:32 CT, the
  scheduled run fired at 00:00 CT.
- `max_concurrent_runs: 1` does **not** skip the schedule because the job has `queue: enabled`.
  The queued run's five `*_Ingest_DLT` tasks start at 03:00 anyway and collide with the manual
  run's pipelines. Seen 2026-09-23: they timed out once at 06:00 UTC, the retries succeeded when
  the manual run ended, and the scheduled run went green at 13:22 UTC with a normal Guardrails
  count. Cost: a late public snapshot and one failure email to Casey. Seen 2026-09-22 (worse
  case): four hourly retries burned, run failed at ~11:20 UTC with everything UPSTREAM_FAILED.
- To avoid the collision: cancel the queued PERIODIC run right after 03:00 UTC
  (`databricks jobs list-runs --job-id 616701029470182 --active-only`, then
  `databricks jobs cancel-run <run_id>`; Jason's call), or commit `pause_status: PAUSED` to the
  yaml for the night and revert it in the morning. Otherwise pre-announce the red run in #dev.
- A one-shot waiter:
  ```
  until databricks jobs get-run <run_id> --output json | grep -q '"life_cycle_state":"TERMINATED\|INTERNAL_ERROR'; do sleep 120; done
  ```

## 4. If it goes wrong

- Run red at Guardrails despite the row: a check the row didn't name fired, or a named one went
  past its cap. Nothing is published: since night 2026-11-18 (oxjob #2052) Guardrails checks the
  candidate view before `Publish_Works` writes `openalex_works`, so the table and every reader keep the
  last accepted night until the repair passes. Read the Guardrails task output. If the loss is the planned change, name it and
  repair from Guardrails (it re-runs Guardrails, then Publish_Works, Optimize and everything after): `scripts/preclear_e2e.py --current-run --raise --max-loss <name>=<N>
  --reason "..." --by <who>` (Check 1: `--max-changed N`). If it is not planned, that is the bug the
  check exists for: find it before accepting anything.
- Run red at Publish_Works: `openalex_works` is untouched (the publish commits once); repair from
  Publish_Works.
- Run red elsewhere (ES sync, snapshot): the works Delta table is already written; rerun with
  "Repair run" from the failed task. A pre-cleared window still covers a same-morning repair; a
  manual run keeps its parameter.
- Forgot to pre-clear and the scheduled run tripped Check 1: the change's owner pre-clears now (on the same yes)
  (`scripts/preclear_e2e.py --current-run ...`, the window covers this morning's run) and repair-run from Guardrails; or
  repair-run with the parameter, the 2026-09-21 pattern (run 930976173247507, repaired 14:05 UTC).

## 5. Why this exists

Guardrails tripped on intended bulk work on 2026-06-25, 07-22, 08-21, 09-12 and 09-21. Each time
the data was written but nothing published, and every job waiting on "after the nightly" lost the
morning. Jason, 2026-09-21: "we should be doing that intentionally, not just making big changes,
messing up the E2E, and then having to ask Casey to cover our asses the next morning." The
pre-clear table (oxjob #1338, 2026-09-23) came from the next lesson: an evening manual run
collides with the schedule, and the schedule cannot be paused reliably, so the override had to
move into the scheduled run itself.

## 6. Alternative: self-advancing ramp, no override

Gate the change with `pmod(hash(<entity_id>), N) < DATEDIFF(CURRENT_DATE(), DATE '<merge date>')`
so 1/N of the entities flip per night; pick N so each night stays under ~5M works on top of the
normal load. No daily commits, no override, a skipped night catches up with two buckets. Remove
the gate once the ramp completes (it is a no-op by then). Sized for #1297: N=25, ~2.1M works per
night, 25 nights.
