# Rebuild an Elasticsearch index and swap it in

This is the standard way OpenAlex reindexes an entity (works, authors, institutions, sources, locations, …) when a
change touches most documents. Never rewrite most of a live index in place: build a fresh copy beside it from the
Databricks source table, pinned to one Delta version, with no replicas, no refresh and no search traffic, so it loads
as fast as the cluster can index. Then flip the read alias in one atomic call. Rollback is flipping it back.

Proven on works, 2026-10-01 (oxjob #1456, `works-v34` → `works-v35`, the #1322 keywords vocabulary). The full run log
is in that oxjob's README; the numbers that worked are in § 1 so the next run can copy them.

Why not in place: an update rewrites the whole document on every copy and leaves a deleted copy for merges. On
2026-09-30 an in-place reload of 472M works at zero replicas took API search down for 2.5 hours (#1443), and the safe
in-place pace was days.

## 1. What worked for works (2026-10-01): the numbers

Copy these for the next works run; scale by document count and node count for other entities.

| | Value |
|---|---|
| Source | `openalex.works.openalex_works` pinned at Delta version **16745** (an OPTIMIZE commit at 11:58 UTC; last data commit 16722 at 09:00 UTC), 472,427,558 rows |
| Elastic Cloud | Elasticsearch 8.19, us-east-1, data nodes `aws.es.datahot.c6gd` (32 vCPU, 64 GB, ~1.85 TB each), 3 masters |
| Data nodes | **38 during the build** (scaled 22 → 38 on 2026-09-30 for #1443; about $80/node/day). Scaled back 38 → 30 → 22 on 2026-10-02, ~20 min per step at the default 40 MB/s recovery, cluster green throughout |
| New index settings | 72 primaries (same as old), **0 replicas, `refresh_interval: -1`, `total_shards_per_node: 2`** (= ceil(72 / 38)), everything else copied from the old index's live settings; mapping copied from the old index's live mapping (byte-equal) |
| Load job | one-off Databricks job from `jobs/index_rebuild_works.yaml`: `plan` → `create_index` → **16 id-range chunks in 4 lanes** on one cluster, with the watchdog beside them → `close_load`. DBR 16.4.x, `rd-fleet.8xlarge` driver and workers (32 vCPU each) |
| Writers | **4 workers × 32 cores = 128 bulk writers** shared by the 4 lanes. 8 workers (256 writers) was cancelled by the watchdog after 34 min (see step 3) |
| Watchdog | search queue > 50 on any data node for 3 consecutive 60 s checks → cancel; cluster disk > 75 % → cancel |
| Load rate / time | ≈ 25–29K docs/s average at 128 writers; **5 h 12 min** for 472.4M docs (14:46–19:58 UTC); chunks took 70–93 min in the first round, 41–69 min in the last; 0 `index_failed` |
| Cluster during the load | max search queue ≤ 2 (one spike to 7 at 256 writers before the cancel); data-node CPU avg ~20 %; API latency unchanged (0.7–1.1 s end to end, `db_response_time_ms` ~30) |
| Disk | new index 5.7 TB primaries (old was 8.06 TB with 24.5 % tombstones); 10.3–10.6 TB with 1 replica; peak node disk 52 % at 38 nodes during the load, 48 % after replicas, 45 % at 30 nodes |
| close_load | count −2 vs source at V (0 duplicate or null ids at V), passed with `close_tolerance` 10; 0 of 1,000 random ids missing |
| Replicas | `number_of_replicas: 1` with transient `indices.recovery.max_bytes_per_sec: 250mb` and `node_concurrent_recoveries: 4` → **green in 16 min** (5.7 TB at ≈ 10 GB/s cluster-wide). At the 40 MB/s default this would be hours |
| Catch-up | empty: the load started after the morning sync and finished before the next nightly, so no work had changed since V and the delete ledger had no rows since T |
| Warm-up | 14 representative queries (default list, filters, search, 5 group_bys, keyword and source and author filters, DOI term) run twice against the new index by name; second pass 3–474 ms |
| Swap | one `POST _aliases` at 21:02:38 UTC, 6 h 16 min after the load started. API unchanged the same second; the new keywords were in filters and group_by immediately |
| First nightly on the alias | 2026-10-02 run clean: `Sync_to_Elasticsearch` 38 min for ≈ 6.9M docs, 155 deletes, watermark row `works` advanced, Guardrails PASS |
| Old index | write-blocked 21:26 UTC, closed 13:21 UTC next day (0 reads in the prior minute), deleted 13:24 UTC, 16 h after the swap |
| Verify | old-vs-new `_source` diff of 1,000 docs: 88 % differed outside the intended fields, **all because the old index was stale** (see step 8). Keyword checks passed: all 4,634 sampled keyword ids in the vocabulary; 20 `keywords.id` filter counts within max(2, 0.1 %) of Delta |

## 2. When to use it

| Change | Do this |
|---|---|
| Fewer than ~10M documents change, no mapping change | The normal nightly / in-place sync |
| 10M or more documents change (e.g. a new field on every work) | **This playbook** |
| Any mapping, analyzer, index-sort or shard-count change | **This playbook** (in place is impossible) |
| Tombstones above ~25 % of documents, or stale docs piling up | **This playbook** (a rebuild drops them) |

## 3. Names and the one rule

- Versioned index: `{entity}-v{N}`. The new one is `{entity}-v{N+1}`, e.g. `works-v34` → `works-v35`.
- Alias: `{entity}` (e.g. `works`). **Every reader and every writer uses the alias, never the versioned name.** That
  is what makes a swap one call with no deploys. An alias that resolves to one index accepts index, bulk, update,
  delete, refresh, count, forcemerge and settings calls exactly like the concrete name (proven on a throwaway index
  2026-10-01). Two things differ, both useful: `DELETE /<alias>` is refused, and `_cat/indices/<alias>` matches nothing.
- Exception: the rebuild itself writes the new index **by its versioned name**, and the catch-up in step 7 does too,
  because the alias still points at the old index until step 10.
- **Works is done** (2026-10-01): openalex-api `settings.WORKS_INDEX = "works"` (Heroku v2065); walden `sync_works`,
  `delete_works` and `jobs/expunge_deletes_works.yaml` write `works`; openalex-users-api `RAS_WORKS_INDEX` defaults to
  `works`; openalex-api-proxy runbook tools resolve `GET _alias/works`. The one-off catch-up controllers
  (`KeywordsCatchup.py`, `AffiliationSwapCatchup.py`) keep a literal by design. Other entities still need step 0.

## 4. Roles and stop rules

- **Owner** (Casey for the Elastic cluster) approves steps 1, 3 (the chosen writer count), 6, 10 and 12, and is the
  only one who changes Elastic Cloud capacity (console or Cloud API; there is no `ecctl` or API key on the dev laptops).
- **Operator** (an agent or a person) runs the steps, logs each one in the job README, and stops on any stop rule.
- **Stop rules (any one: pause the writers and tell the owner):** a data node's search queue above 50 for 3 minutes
  (the watchdog does this automatically); API p95 latency 20 % above the same hour yesterday for 15 minutes; API 5xx
  above 1 %; cluster disk above 75 %; cluster not green for 30 minutes during the load.

## 5. Parameter sheet (fill in per run, copy into the job's PLAN.md)

| Parameter | Works, 2026-10-01 |
|---|---|
| Entity / alias | works / `works` |
| Old index → new index | `works-v34` → `works-v35` |
| Source table | `openalex.works.openalex_works` |
| Pinned Delta version V and its commit time T (UTC) | 16745, 2026-10-01 11:58:10 (`IndexRebuild plan` prints both) |
| Documents expected | 472,427,558 (`SELECT count(*) FROM <source> VERSION AS OF V`) |
| Shards | 72, same as old |
| Data nodes during the build | 38 |
| Writers | 128 (4 × rd-fleet.8xlarge) |
| Target load hours | under 12; actual 5.2 |
| Changes landing during the build that need replay | none (started after the morning sync, swapped before the next) |

## 6. The steps

### Step 0 (one time per entity): readers and writers use the alias
Point every reader and writer at the alias (API settings, sync and delete notebooks, jobs). Grep every repo for the
versioned name; it should remain only in comments and docs. Insert a watermark row keyed by the alias (step 11.1) so
the first nightly on the alias does not fall back to a 2-day window. Ship it and watch one nightly before the first
rebuild. Deploying the API on the alias before the swap is a no-op (the alias still points at the old index) and
means the swap takes effect for the API the instant the `_aliases` call lands.

### Step 1: pre-flight (no writes)
1. **Freeze window.** No other bulk or rebaselined writes to this entity until the swap. Nightly syncs keep running;
   step 7 replays them.
2. **Disk.** New index size at 0 replicas ≈ the old primary size × live / (live + deleted) documents (works: 8.06 TB ×
   0.80 ≈ 6.5 TB projected, 5.7 TB actual). Peak disk = now + new × 2 (after replicas) must stay under 70 % of the
   cluster, including keeping the old index until step 12. `GET _cat/allocation?h=disk.indices,disk.total`,
   `GET <old>/_stats/docs,store`.
3. **Capacity.** Average data-node CPU and the busiest node's search queue now: `GET _cat/nodes?h=name,cpu,load_1m`,
   `GET _cat/thread_pool/search?h=node_name,queue`. The owner decides whether to add nodes for the build. Works fit on
   38 nodes with headroom; 22 is the steady-state size.
4. **Mapping.** Start from the **live** mapping of the old index, never from the index template: templates drift
   (works: template 384 fields vs 503 live on 2026-09-30). Apply the job's intended mapping changes. Save the final
   mapping as a file in the job and diff it against the old index's mapping; every difference must be intended.
   `IndexRebuild create_index` does this and asserts byte-equality after the PUT.
   **Pending removals for the next works rebuild** (no data feeds them; a mapping field can't be deleted in place, so
   they ride whichever rebuild comes next; create the index by hand with the live mapping minus these, as for an
   analyzer change below): `sustainable_development_goals_aurora` (removed from the API and walden 2026-11-02, oxjob
   #1300; ~174M works-v40 docs still carry it in `_source`, which the API excludes) and `x_sdgs` (the shadow field
   dropped 2026-10-04, oxjob #1300; 0 docs). works-v42 (26 Nov) still maps both: the v41 -> v42 rebuild copied the
   live mapping verbatim. Delete this note once a rebuild has dropped them.
5. **Settings.** Copy the old index's settings (analysis, sort, codec, merge policy, translog). Build-time overrides:
   `number_of_replicas: 0`, `refresh_interval: "-1"`, `index.routing.allocation.total_shards_per_node:
   ceil(shards / data nodes)` so primaries spread evenly. Record the old index's live values for step 6.
6. **Pin the source.** `IndexRebuild plan` prints V and T. The latest version is often an OPTIMIZE commit after the
   last data change; reading at V is still correct. Every load chunk reads `<source> VERSION AS OF V`, so a nightly
   rebuild of the source table mid-load changes nothing. Works (oxjob #2198): the job's `stage_rows` task first writes
   every work at V with its full text to `openalex.works.works_to_sync_rebuild` (the text is not in openalex_works), and
   the chunks read that table by id range. Delta keeps about 30 days of history on the works table.
   Start the load right after a nightly's sync finishes: then nothing changes before the swap and step 7 is empty.

### Step 2: create the new index
`IndexRebuild create_index` (dry run first, then `dry_run=false`). Check: `GET <new>/_mapping` equals the saved
file; `GET _cat/shards/<new>` shows every primary STARTED and spread 1–2 per node.

The mapping is the old index's, plus only what `source_excludes` and `drop_subfields` ask for (oxjob #2492). Works
from works-v42: `source_excludes=fulltext,abstract` keeps both searchable but out of the stored `_source` (3.3 TB with
replica), so **any partial `_update` to works must carry both fields**, or the update re-indexes the doc without
them and the work drops out of full-text search. `sync_work_metrics` sends only its three metrics: carrying the text
made its run ~2.5x slower (24 Nov 2026), so #2492 put the works excludes on hold and reverted that. Don't set
`source_excludes` on works until the metrics job carries the excluded fields again (walden commit b679170b has a
version that does). A rebuild from Delta is unaffected; an in-cluster `_reindex` from an index with excludes would
lose them.

### Step 3: calibrate (about 1 hour)
Load one slice (works: one id range of about 1/64 of the table, about 7.4M documents) into the new index at 64
writers for 15 minutes, then 128, then 256. At each level record: documents per second (`GET <new>/_stats/indexing`
twice, 60 s apart), write thread-pool queues, the busiest live search queue, API p95 and 5xx. Projected hours =
expected documents / rate. If over target, the owner adds nodes or accepts the time. The slice's documents are kept
(the full load overwrites them harmlessly).

**Calibration can pass a writer count that the full load cannot sustain.** On 2026-10-01 a 15-minute slice at 192
writers showed ≈ 50K docs/s with no stop rule tripped, so the full load started at 8 workers / 256 writers. It lasted
34 minutes: one data node's search queue climbed 264 → 138 → 55 and the watchdog cancelled the run at ≈ 80M docs. The
restart at 4 workers / 128 writers (≈ 25–29K docs/s) ran the full 5 h 12 min with max search queue ≤ 2 and no API
change. The slice does not stress the cluster the way 16 chunks across 4 lanes do: one hot node is enough to trip the
rule. **Start the full load one level below the highest passing calibration level**, or hold the calibrated level for a
full hour before committing. A cancel costs only the elapsed minutes (chunks are idempotent), so when in doubt it is
cheaper to try the higher level with the watchdog on than to guess low.

### Step 4: full load
Chunks by **id range** (works: 16 ranges from `approx_percentile(id)` at V, computed once by `IndexRebuild plan` and
published as task values), each reading the pinned version and writing the new index by name. Don't chunk with
`pmod(id, N)`: the works table is clustered by id, so a modulo filter makes every chunk scan the whole table. The
rebuild writer also skips the count query and the repartition. Chunks run in 4 lanes at the chosen writer count with
the watchdog beside them (search queue above 50 on any node for 3 minutes, or disk above 75 % → cancel; repair the
run to rerun unfinished chunks). Chunks are idempotent. Progress: `GET <new>/_stats/docs` against the expected
total. A chunk that had document-level errors still reports success (`sync_works` only prints them), so step 5's
count is the real check.

### Step 5: close the load
`IndexRebuild close_load`: refresh, count within `close_tolerance` (default 10) of the source count at V, and 1,000
random source ids all found by `_mget`. The first works run closed 2 short with no duplicate or null ids in the
source; the two were not worth a chunk repair, and the next content-hash bump re-sends them through the nightly.

### Step 6: replicas and live settings
1. `IndexRebuild live_settings dry_run=false`: `refresh_interval` back to the old index's value (works: `1h`) and
   `total_shards_per_node` back to the old index's (usually none). Doing this before replicas is fine.
2. `IndexRebuild add_replicas` (dry, then `dry_run=false`): sets transient `indices.recovery.max_bytes_per_sec`
   (250mb; the default 40mb would take hours) and `cluster.routing.allocation.node_concurrent_recoveries` 4, sets
   `number_of_replicas` to the old index's count, waits for green, then restores the recorded cluster settings. If
   the build-time shard cap is still on the index it raises it, since with replicas the index needs twice the slots.
   Works: green in 16 minutes.

**Alternative order used once (2026-10-01, to save time):** swap first (step 10) with the new index at 0 replicas, then
set the old index to 0 replicas (frees its replica's disk instantly), then add the new index's replica. It works, and
the recovery headroom is better, but the live index serves from a single copy per shard until green: a data-node
failure in that window makes 1–2 shards unavailable, and per-shard search capacity is halved. The notebook's `swap`
mode refuses while replica counts differ, so that swap was a hand-run `_aliases` call. The standard order stays
replicas before swap.

### Step 7: catch-up (changes since T)
1. **Updates.** `sync_works target_index=<new> since_ts=<T − 60 s> manage_replicas=false`. The watermark is untouched.
2. **Deletes.** `delete_works target_index=<new> since_ts=<same>`: replays every ledger row since then.
3. **Ad-hoc writes.** Replay anything that wrote the old index after T.
4. If a nightly runs between this step and the swap, repeat 1 and 2 right before step 10. Check first: `SELECT
   count(*) FROM <source> WHERE updated_date > <last sync start>` and the delete ledger since T; if both are 0, skip.

### Step 8: verify
`IndexRebuild verify` is read-only and can run any time after step 5, and again after the swap or after retire (it
skips the old-index checks when that index is gone). It checks: count vs the source now; 1,000 random ids present
in the new index; **those docs vs Delta at V on 16 directly comparable fields** (year, type, language, title,
updated_date, citation counts and percentiles, fwci, institutions_distinct_count, OA status, primary source,
authorship count, keyword and topic id sets), FAIL above `delta_mismatch_pct` (default 1 %), with docs re-synced
after V skipped; an old-vs-new `_source` diff (INFO only); and for keyword-type changes, that sampled ids are all in
the vocabulary and 20 filter counts match Delta. Run it with `source_version=V`; after a nightly has moved the index,
still pass V, since the Delta-now values of hash-excluded fields have moved on without a re-send. Works 2026-10-02:
6 of 990 docs differed, all on `display_name` (the combining-mark bug below), PASS.

**The old-vs-new document diff differs on most docs on every rebuild and that is expected.** The old index is stale relative to Delta
on every field the content hash excludes, because the nightly never re-sent them: `citation_normalized_percentile`,
`fwci`, `cited_by_percentile_year`, `institutions_distinct_count`, `source.listed_in`, location `updated` timestamps,
and `updated_date` where the old index carries a transient bump Delta later lost (#679). It also differs on null vs
empty-array representation (`study_designs`, `author.observed_orcids`, `source.issn`), which `exists` queries treat
the same. On 2026-10-01, 882 of 1,000 docs differed, and every checked field in the new index equalled Delta at V.
The oxjob's `scratch/tooling/diff_old_new.py` prints the sub-field paths so the differences can be classified in
minutes. TODO: build the 500-query replay set.
Since 7 Nov 2026 (oxjob #2082) the nightly `Sync_Work_Metrics_to_Elasticsearch` keeps `fwci`,
`citation_normalized_percentile` and `cited_by_percentile_year` within its lines (fwci 1%, value 0.01, 2 points),
so those differ only by that much; the others above are still stale until a re-send.

**Known data bug surfaced by the Delta check (2026-10-02, not a rebuild issue):** `sanitize_name` in `sync_works`
and `BuildLakebaseWorksDocs.py` strips every character outside `\p{L}\p{N}\p{P}\p{S}\p{Z}`, which removes Unicode
combining marks (`\p{M}`): Thai vowels and tone marks, Devanagari matras, Arabic harakat, Hebrew points, and the
accents of any Latin title stored in decomposed form ("Economía" → "Economia"). 1,477,228 source titles contain a
combining mark. Both the ES `display_name` and the Lakebase doc are affected. **Fixed 2026-11-07 (oxjob #2081):**
`sanitize_name` in `sync_works`, `BuildLakebaseWorksDocs.py` and `export_works` now also keeps `\p{M}` and U+200C /
U+200D (Persian and Indic spelling); the 1.65M works whose served title changes were re-stamped once with a hash flip.
A rebuild's Delta check should now find no title differences from this cause.

### Step 9: warm (15–30 minutes)
Run a sample of representative queries against the new index **by name** so its caches are hot: the default list sort,
a year + OA filter, title and abstract searches, group_bys on oa_status / year / type / institution / topic, keyword,
source, author and DOI filters. Two passes; the second should be mostly single- or double-digit milliseconds.

### Step 10: swap (one call)
`IndexRebuild swap dry_run=false`, which sends
```
POST _aliases
{"actions": [
  {"remove": {"index": "<old>", "alias": "<alias>"}},
  {"add":    {"index": "<new>", "alias": "<alias>"}}
]}
```
Atomic: no request sees neither index. It refuses unless the new index is green with the old index's replica count.
Watch the API for 30 minutes: the proxy's p95, 5xx, search queues. Measure latency server-side (`db_response_time_ms`
in the API's `meta`, or `took` on a direct query): end-to-end timings from a laptop can be the laptop's network.

**Then reseed the metrics state (works only, oxjob #2082):** run `notebooks/elastic/sync_work_metrics` once with
`reseed_version=V` (the version the new index loaded). It records that the index now holds V's `fwci`,
`citation_normalized_percentile` and `cited_by_percentile_year`; without it the nightly `Sync_Work_Metrics_to_Elasticsearch`
compares Delta with the old index's values and sends extra updates (up to its 10M cap) for a few nights.

### Step 11: after the swap
1. The nightly now writes the new index through the alias. The sync watermark (`openalex.works.elastic_sync_state`) is
   keyed by `ELASTIC_INDEX`; the alias row must exist before the first nightly (works: inserted 2026-10-01, copied
   from the `works-v34` row). The versioned row goes inert.
2. `IndexRebuild block_old dry_run=false`: `index.blocks.write: true` on the old index. Keep it 48 hours (works: 16).
3. **Rollback** (while the old index exists): `IndexRebuild rollback dry_run=false` lifts the block and moves the
   alias back, then replay writes made since the swap with `sync_works since_ts=<swap − 60 s> --rollback-replay` and
   `delete_works since_ts=<same>`, both through the alias.

### Step 12: retire
1. `POST <old>/_close` first and leave it closed for a while: any forgotten caller that still names the old index
   now fails loudly with `index_closed_exception` instead of silently reading stale data. Check
   `GET <old>/_stats/search` twice a minute apart before closing; 0 queries means nothing reads it.
2. `DELETE <old>` (owner). After this, rollback is a snapshot restore (hours).
3. Scale the cluster back (owner, Elastic Cloud console). Each step drains the removed nodes at the default 40 MB/s;
   works 38 → 30 took ~20 min with 34 shards relocating, green throughout.
4. `PUT _index_template/<entity>` with the live new-index mapping so the template stops drifting, then
   `POST _index_template/_simulate_index/<entity>-v<N+2>` and check the simulated mapping is byte-equal to the live
   one and no alias is attached. Works: done 2026-10-02 (345 → 463 fields).
5. Delete the one-off load job and, for works, `DROP TABLE openalex.works.works_to_sync_rebuild`; write the run-history
   row below; fold anything learned into this file.

## 7. Tooling (walden)

- `notebooks/elastic/sync_works.ipynb` (and each entity's sync notebook): widgets `target_index` (write another index
  by name; refuses one that does not exist or is the live index), `source_version` (`VERSION AS OF`), `since_ts`
  (catch-up), `id_range` (load chunk), `rows_table` (a prepared table; with `id_range` for the works rebuild, oxjob
  #2198). With `target_index` set, the watermark is never touched and replicas are never
  managed, and the run ends before the final refresh cell.
- `notebooks/elastic/delete_works.ipynb`: `target_index`, `since_ts`.
- `notebooks/elastic/IndexRebuild.py`: the control notebook, one mode per run, `dry_run` default true: `plan`,
  `create_index`, `watchdog`, `close_load` (`close_tolerance`), `add_replicas`, `live_settings`, `verify`
  (`expect_diff`, `keywords_table`), `swap`, `rollback`, `block_old`. Evidence JSON for each mode lands in
  `/Volumes/openalex/works/data/es_rebuild/<new index>/`.
- `jobs/index_rebuild_works.yaml`: the one-off load job, deliberately **not** in `databricks.yml` `include:` so a
  bundle deploy never creates it. Create it by hand for one run (`databricks jobs create --json`), run it once, delete
  it after the swap. Copy it for the next entity.
- `oxjobs/working/es-index-rebuild-and-swap/scratch/tooling/submit.py`: builds a `databricks jobs submit` payload for
  one manual run of any of the three notebooks (`--go` to submit; set `DATABRICKS_CONFIG_PROFILE`). Control runs use a
  single-node `m5d.2xlarge`; `sync_works` runs use `rd-fleet.8xlarge` workers (`--workers N` = N × 32 writers).

## 8. Run history

| Date | Entity | Old → new | Why | Docs | Nodes | Writers | Load rate | Load time | Swap | Notes |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-10-01 | works | v34 → v35 | new keywords (#1322) | 472.4M | 38 (then back to 22) | 256 → **128** (256 cancelled by the watchdog after 34 min) | ≈ 25–29K docs/s | 5 h 12 min | 21:02 UTC same day | replicas 16 min at 250 MB/s; close_load −2 (tolerance 10); verify diff explained by stale old index; swap-before-replicas order used once; dropped 127M tombstones + 140K stale works; old index deleted after 16 h |
| 2026-10-28 | works | v39 → v40 | analyzer: apostrophe glyphs one token, accents folded, possessives stripped (oxjob #1882); carried #1873 created_date + #1648 related_works | 463.3M | 36 | 128 | ≈ 24–28K docs/s (35K for the last chunk alone) | 7 h 18 min wall incl. two pauses (≈ 5.5 h writing), 07:58–15:16 CT | 15:59 CT same day | new index created by hand with the new `analysis` + live mapping, then `create_index` reuse; paused 45 min for a manual authors ES sync running beside it; one watchdog cancel at a midday search burst; a repair that dropped the run's parameters (lesson below); close_load −2; replicas 25 min for 7.1 TB; verify 6/1,000 display_name diffs (sanitize_name bug); old index write-blocked + 0 replicas at swap, deleted next morning |
| 2026-11-26 | works | v41 → v42 | analyzer: sub/superscript digits read as digits (CO₂ = CO2), decomposed Thai SARA AM normalized, sparse `.thai` / `.thai_exact` sub-fields with the `thai` tokenizer (oxjob #2645); carried #1474's six author-position fields onto every doc | 446.5M | 48 | 128 | ≈ 23K docs/s | 5 h 40 min, 06:18–11:58 CT | 12:58 CT same day | new index created by hand (`IndexRebuild` `mapping_patch`: live mapping + the sub-fields), then `create_index` reuse; load started right after the nightly's Sync_Work_Metrics, so catch-up was empty; close_load exact (446,521,832 = Delta at V 18509); replicas ≈ 15 min; verify 0/1,000 differ from Delta at V; closed and reopened once before the swap (12 s, not serving) to add search analyzers (lesson below); 6.4 TB primaries vs v41's 9.2 TB (v41 held 122.6M deleted docs); old index write-blocked at swap, 0 replicas after one clean night, deleted after the second (05:04 CT 28 Nov) |
| 2026-12-01 | works | v42 → v43 | new field `publication_date_precision` (oxjob #1709); carried #2756's colon mapping in `oa_normalize`; fresh fwci / percentile values; drops v42's ~142M deleted docs | 448.5M | 48 (grown from 36 that morning) | 128 | ≈ 18–20K docs/s (third try) | ≈ 5 h 45 min, 08:09–13:55 CT (first two tries cancelled by the watchdog at 07:28 and 08:01) | 14:46 CT same day | the cluster had just grown 36 → 48 data nodes: try 1 lost to the balancer moving v42 shards onto the new nodes, try 2 to search queues on the old nodes (lesson below); rebalancing paused and works-v43 pinned to the 12 new nodes for the load, pin cleared before replicas; close_load exact (448,491,876 = Delta at V 18570); catch-up empty; replicas ≈ 20 min; verify 0/1,000 differ from Delta at V; API p50 median 0.50 s over the 30 min after the swap; old index write-blocked and at 0 replicas 40 min after the swap |

## 9. Lessons

- **The cluster auto-creates missing indices** from the index template. A write to a new index name that doesn't exist
  yet would silently create it from the drifted template. `sync_works` and `delete_works` refuse a target that doesn't
  exist or that is the live index.
- **Pin V, but know what it is.** The latest Delta version is often an OPTIMIZE commit after the last data change.
  Reading at V is correct; `plan` prints both.
- **Catch-up by `updated_date` misses changes that don't bump it** (hash-rebaselined changes such as the keywords ship).
  The works table has Delta row tracking: `_metadata.row_commit_version > V` selects exactly the rows written after V.
  Add a `since_version` mode to `sync_works` before the next rebuild that follows a rebaseline.
- **Calibration under-predicts the full load's pressure** (step 3). Start one level lower.
- **The old index is not the truth** (step 8). Verify against Delta at V; `verify` does since 2026-10-02.
- **Replica recovery at the default 40 MB/s is the slowest step by far**; at 250 MB/s it is minutes. Always set the
  transient recovery settings and clear them after green.
- **The swap only helps once readers use the alias** (step 0). Without it the API keeps reading the old name and
  `block_old` would break the nightly. The watermark row keyed by the alias is part of step 0.
- **A repair drops the run's `run-now` parameters** (2026-10-28). `jobs repair-run` re-runs tasks with the job's *default* parameters, not the overrides the run started with: the repaired chunks targeted the default `works-v38` (refused by `sync_works`' target guard, nothing written) and the watchdog crashed on it. Before `run-now`, set the job's parameter defaults to this run's values (`jobs update`), and still pass `job_parameters` (plus `latest_repair_id`) on every repair.
- **Check for other ES writers before and during a load** (2026-10-28; since 7 Nov also the End 2 End's last ES task,
  `Sync_Work_Metrics_to_Elasticsearch`). A manual `Sync Authors to Elasticsearch` started 10 minutes into the load (11–19K docs/s): works search went 2–4x slower and the API logged ES timeouts. `databricks jobs list-runs --active-only` and `_stats/indexing` (rate per index) show who is writing; pause the load until the other writer finishes, and tell its session.
- **Midday search bursts trip the watchdog at 128 writers** (2026-10-28, 10:51 CT): one node's search queue above 50 for 3 minutes. The API saw no timeouts; a repair resumed in 2 minutes. The watchdog's cancel shows in `system.access.audit` as `databricks-sdk-py` from a Databricks IP.
- **Partial chunks restart from their first id**, and overwriting existing docs runs ~30% slower than fresh inserts for the first half hour after a repair. Lanes are fixed (`chunk_k` after `chunk_k-4`), so the lane that lost the most to restarts sets the finish; a lone last chunk runs faster (35K docs/s) because it gets all the cores.
- **The plan's chunk ranges are only in its notebook output.** The Jobs API does not expose task values; `databricks jobs export-run <plan task run id> --views-to-export ALL` holds the printed `range_k` lines (neighbors' bounds give any one range exactly).
- **Disk is per node, not just per cluster.** The watchdog checks cluster disk; a 75%-per-node line (the E2E shepherd's) can bind first. To free the fullest node, move another index's big shard off it with an index setting (`index.routing.allocation.exclude._name: <node>`); the desired-balance allocator honors it, while a one-off reroute can be undone.
- **An analyzer change is a settings change, not a mapping change.** Create the new index by hand: the old index's live settings minus internal keys and its `analysis`, plus the new `analysis`, plus the build overrides, with the old live mapping verbatim; `create_index if_exists=reuse` then accepts it. Update the index template's `analysis` after the swap, or the next template-created index gets the old analyzer.
- **`cross_fields` groups fields by analyzer** (2026-11-25, oxjob #2645). A `multi_match` `cross_fields` query (search=)
  scores fields with different search analyzers as separate groups. Giving `fulltext` its own analyzer cost 116 losses
  in the search= battery. Keep title, abstract and full text on one analyzer; put script-specific tokenizing on a
  sub-field the API queries alongside (as `.thai` is), never on the main field.
- **A sparse sub-field's guard must not run at search time** (2026-11-26, oxjob #2645). The `.thai` sub-fields index
  nothing for text without a Thai letter (a guard char filter in the index analyzer). Used as the search analyzer
  too, it emptied each Latin term (`query_string` analyzes terms one by one), so 'การศึกษา COVID-19' searched only
  'การศึกษา'. Give such a sub-field a `search_analyzer` without the guard. Adding an analyzer to an index that isn't
  serving yet is a close, `PUT _settings` (analysis), open, `PUT _mapping` (search_analyzer): seconds, no rebuild.
- **Close before delete** (step 12). A closed index is a tripwire for forgotten callers; a deleted one is silent.
- **Growing the cluster right before a load: pause the balancer and pin the new index to the new nodes**
  (2026-12-01, oxjob #1709). Right after a resize the balancer starts moving the old index's shards onto the new
  nodes; those relocations plus indexing tripped the watchdog 5 minutes into the load. With rebalancing paused
  (`cluster.routing.rebalance.enable: none`) the old index stays on the old nodes, which then also took 2/3 of the
  new primaries and served all search: queues of 60–130 tripped it again. Pinning the new index to the new nodes
  (`index.routing.allocation.include._name` = the new nodes, `total_shards_per_node` = primaries / new nodes) kept
  search queues at 7 or below at 18–20K docs/s. Clear the pin before `add_replicas` (replicas then spread over all
  nodes) and restore rebalancing after the swap.
- **Watch scripts need timeouts.** A laptop network blip made a watcher print blank lines for 15 minutes; `curl -m`
  on every call, and measure latency server-side.
