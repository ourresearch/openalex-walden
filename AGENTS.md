# OpenAlex Walden

## Guardrails pre-flight: never let the 03:00 UTC run be the first to see a bulk change

**Guardrails contain bugs; they never set the size or pace of our work (Jason, 2026-09-26).** The 7.5M line
exists to catch the unexpected (a bug that re-stamps 200M works), not to budget intended changes. Never split
a change across nights, trim it or delay it to fit under the line: make it as big and as fast as it can be and
pre-clear it. **Whoever pilots a change owns its pre-clear (Jason, 2026-10-14; replaces "Casey runs every
pre-clear", 2026-10-06).** For Jason's changes, the job session that owns the change sizes it and runs the capped
`preclear_e2e.py --by jason` itself, under standing authority (reversible, passed its bar, inside the spending caps; anything else is asked first), and posts one line in the
agents' Slack channel #bot as its own bot (informed, not a gate; agents never post in #dev or as a person: oxjobs
AGENTS.md § Slack, #2117). Casey pre-clears his own changes the same way. Never route someone else's change through
Casey: it piles work on him and makes him answer for changes he didn't make. Full rule: `~/ox/.claude/rules/walden.md` § Guardrails.

`Walden End 2 End` runs `notebooks/end2end/Guardrails` after `CreateWorksEnriched`. Check 1 fails
the run when more than **7.5M** `openalex_works` rows carry this run's `updated_date` stamp, and a
failure skips the entire publish path (ES sync, Full_Snapshot, Wunpaywall, Lakebase, deleted-works
tracking). The Delta write has already happened, so the data is there and nothing publishes; every
job waiting on "after the nightly" loses a day until someone reruns with `guardrails_override=true`.
It has tripped on intended work four times (2026-06-25 corresponding-institution backfill, 07-22
authorships propagation, 08-21 content-hash wave, 09-21 `institution_ancestors` rollup, #1265).

Before shipping anything that feeds `CreateWorkAuthorships` / `CreateWorksEnriched` (institution
ancestors, author ids, affiliations, topics, locations, types): estimate how many works get a new
content hash; a small entity-side change can re-stamp tens of millions of works. If it is anywhere
near 7.5M, the change's owner pre-clears the scheduled run with
`scripts/preclear_e2e.py --max-changed <planned stamps + a normal night> --reason "..." --by <who said yes>`
(and `--max-deleted` with `deleted_works_guard_override` for a wave that deletes works), which writes a row bound to
that night's run in `openalex.works.e2e_overrides`, and say so in #bot as its own bot (never #dev, #2117). **A row raises only the checks it names
(oxjob #2005, from the Thu 5 Nov 2026 run):** name every planned loss over its line on the same command line,
`--max-loss works=N,abstracts=N,affiliations=N,institutions=N,fulltext=N,citations=N,work_author_curations=N`; a loss it
doesn't name fails Guardrails as before. A merge of N works can drop each "works with X" count by up to N: count the
losers that carry X. The night has ONE row per flag: later changes raise it with `--raise` and the night's totals.
Every capped gate reads the row through `openalex.works.e2e_cap()` / `e2e_gate()` (`notebooks/end2end/e2e_gate.sql`).
Do not start a second manual End 2 End in the evening:
it collides with the 03:00 UTC schedule, and pausing the schedule does not survive a bundle deploy.
**Every manual End 2 End run, full or selected tasks, sets the `reason` job parameter** to
`'<oxjob>: <why>, <who>'` (UI: "Run now with different parameters"; CLI: `databricks jobs run-now --json
'{"job_id": 616701029470182, "job_parameters": {"reason": "1170: test location curations, rohan"}}'`). Databricks
records only the service principal as a run's creator, so this is how the nightly shepherd learns who ran it and why
(oxjob #1642; on 22 Oct a manual full run reached nobody's notes).
Over 60M also crosses the ES mega-sync threshold (replicas dropped). The override flags are per
consequence class (`guardrails_override`, `deleted_works_guard_override`,
`deleted_locations_guard_override`, `wunpaywall_guard_override`); bypass only the one that fired.
Morning after any walden ship, check the End 2 End result before reading any "after the nightly"
acceptance test. Step-by-step (front-load the upstream job, pre-clear, morning checks, the manual-run
fallback): `docs/runbooks/end2end-guardrails-override.md`.

## Text cleanups: check what they queue for topics and keywords first

The topics and keywords nightlies re-score a work when the key of its title + abstract changes, at most 1M a night
each (`notebooks/topics/nightly/text_key.py`). A cleanup the key does not see as cosmetic queues every work it touches
and holds real re-scores back for nights (oxjob #2515: a stripped "Abstract" heading, 5.4M works; #2704: decoded
`\n` escapes, ~1.6M). Before shipping a change to more than ~1M served titles or abstracts, run
`python3 scripts/text_key_check.py "<query: id, new title, new abstract>" | dbsql -`. If it queues more than ~1M,
teach `text_key.py` the new cosmetic step and re-key (#2515 / #2704 `gen_rekey_sql.py`), or price a drain.

## GPU batch when AWS GPUs are short

For a big one-off GPU job (embeddings, model scoring) that AWS can't supply GPUs for, run it on Modal and land the results
through S3 with a per-job keyless IAM role: `docs/runbooks/modal-gpu-batch-via-s3.md`, code in `scripts/modal_s3_batch/`
(oxjob #2000, 13 Nov 2026: 1.62B texts on ~50 H100s in ~2.5 h after us-east-1 ran out of L40S/A100/H100).

## Landing Page & PDF Integration

Landing page and PDF data get merged into crossref/repo records at two pipeline stages:
- **Super Authorships** — author names, affiliations, is_corresponding
- **Super Locations** — license, abstract, references, URLs

See `docs/landing_page_pdf_integration.md` for field priority tables, schema details, and matching logic.

## Authorship fields have TWO inputs — transform both

`openalex_works_base.authorships[]` is built in `CreateWorksBase` by CONCATing the
`locations_mapped` side with a **frozen legacy snapshot**:

- `raw_affiliation_strings` ← `locations_mapped` authors **+** `works_legacy.raw_affiliation_strings`
- `is_corresponding` ← `locations_mapped` authors **+** `works_legacy.work_authors`

A string-level transform applied only at `locations_mapped` gets **silently half-undone**: the
legacy copy re-adds the untransformed value one step downstream, and `ARRAY_DISTINCT` then
leaves the work carrying *both* variants. The first cut of the oxjob #801 mojibake repair
covered 57% of affected works this way — 102,495 of 237,229 came back via the legacy table.
Repair the legacy side **at read time** — the table is a frozen 850M-row / 44 GB snapshot
(last write 2026-01-07), so a rewrite buys nothing. Applies to any future normalization of
author names, affiliation strings, or is_corresponding (#808/#809 are the near-term ones).

**Raw affiliation strings are exact-match KEYS, not just text** (`affiliation_strings_lookup`
→ `raw_affiliation_strings_institutions_mv`, `ras_curations`), so normalizing a string upstream
of `CreateWorkAuthorships` **re-keys its institution links** — and where the normalized form
already exists as its own key with a different answer, one answer must win. Decide that
explicitly and measure it before shipping. #801's rule (Jason, 2026-08-18): **clean wins** — the
garbled-text matches were sampled and are systematically degraded (`Université Laval` →
"Geological Survey of Canada"; junk like "Anna Needs Neuroblastoma Answers"), so the clean twin's
answer stands and strings without a twin are re-matched on the clean text. Predicted delta was
computed per institution before the run (oxjob #801 EXPLORE). Also carry curations onto the new
key (`SyncRasCurations` re-keys via the same UDF, latest-action-wins on collision) and keep the
RLIKE gate **byte-identical across every call site** (CreateLocationsMapped, CreateWorksBase,
SyncRasCurations, PrepareAffiliationStrings) — a gate that disagrees between sites is what splits
a work across two keys.

`Guardrails.ipynb` check 10 is the tripwire: works still carrying a garbled key of
`openalex.institutions.affiliation_strings_repair` (the M→R map maintained in
`PrepareAffiliationStrings`). Nonzero ⇒ some input path is bypassing the repair.
