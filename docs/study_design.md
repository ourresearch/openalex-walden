# Study design (oxjob #1312)

`study_design` says how the research inside a work was done; `type` says what
kind of document it is. An editorial has no study design; an RCT preprint has
one; a systematic review is `type: review` with `study_design: systematic-review`.

## Values

Seven values, multi-valued with implied parents (RCT ⇒ Clinical Trial;
Meta-Analysis ⇒ Systematic Review). They are the MeSH V03 "Study
Characteristics" half of PubMed's `PublicationType`; the V02 "Publication
Formats" half (Editorial, Letter, Review, Guideline …) already lives in `type`.

| value id | PubMed tags mapped in | tagger class |
|---|---|---|
| `randomized-controlled-trial` | Randomized Controlled Trial (+ Veterinary), Pragmatic Clinical Trial, Equivalence Trial, Adaptive Clinical Trial | `rct` |
| `clinical-trial` | Clinical Trial, Controlled Clinical Trial, Clinical Trial Phase I–IV, Clinical Study, Clinical Trial Veterinary | `nonrandomized_trial` or `rct` |
| `observational-study` | Observational Study (+ Veterinary), Twin Study | `observational` |
| `case-report` | Case Reports | `case_report` |
| `systematic-review` | Systematic Review | `systematic_review` or `meta_analysis` |
| `meta-analysis` | Meta-Analysis, Network Meta-Analysis | `meta_analysis` |
| `study-protocol` | Clinical Trial Protocol | `protocol` |

Only PubMed's vocabulary is served (Jason, 2026-09-25). The tagger still has an
`other_primary_research` class; its value stays in `works_study_design.tagger_values`
but never reaches `study_designs` (`sd.SERVED_CLASSES`). A primary-research flag is
oxjob #1362.

Out: Scoping Review, the modifier tags (Comparative / Multicenter / Evaluation /
Validation Study), funding tags, and "Evidence Synthesis" (54 records, a
grouping term).

## Provenance

Wherever the tagger ran (works with an abstract), the tagger's values are
served. Only where it did not (no abstract) does a **MEDLINE-indexed** PubMed
record (`openalex.pubmed.pubmed_exploded`, latest revision per PMID,
`MedlineCitation._Status = 'MEDLINE'`) supply the value. This replaced "PubMed
wins" on 2026-09-26: on a judged sample PubMed was right 279/280 where the two
agree but only 21-43% where they disagree (oxjob #1312 EXPLORE § 11).
`works_study_design` holds both columns so disagreement stays measurable. There is no provenance field in
the API; the tagger is described as "automated tagging", never by name.

## Tagger

`utils/study_design.py` is the single source: one Jev request per work
(`jev-1.13.0`, pinned) over `rule_design + title + venue + abstract[:6000]`,
a 13-option Choice plus two one-clause Nouls (`is_rct`, `human_subjects`);
eight derived scores (`derive()`), three code-side text gates on RCT
(stated-random regex in ten languages, simulation/manikin title,
secondary-analysis title), per-class thresholds fixed on the dev split,
parents expanded. ~1,500 input tokens per work, $0.00006 at Jev's rate.

Certified 2026-09-22 on 5,069 Opus-judged works under the schema's own rubric
(oxjob #1312 EXPLORE § 5b; `scratch/prod_check.py` reproduces it from this
module): RCT 1.000 precision (0 FP in 555) at 0.83 recall, one-sided 95% lower
bound 0.995; every class clears its bar (RCT ≥ 0.99, MA ≥ 0.98, SR and Protocol
≥ 0.97, the rest ≥ 0.95). `tagger_version = r2_gate4/jev-1.13.0` is the
checkpoint key: change the request, the gates, the thresholds or the Jev
snapshot and you must bump it (which re-queues everything) and re-certify.

Rules learned the hard way: never batch works into one request (7% of answers
flip at N = 8); never add a Noul without re-certifying (four times an extra
gating Noul perturbed every other answer); keep Nouls to one clause (long ones
cost 10–16 points of RCT recall).

## Tables (all `openalex.works`)

| table | role |
|---|---|
| `works_study_design_queue` | tagger inputs, rebuilt every run by `BuildStudyDesignQueue`; partitioned by `chunk_id` (priority × 1e6 + hash bucket) |
| `works_study_design_tagger` | append-only tagger output: `tagger_values`, `scores`, `probabilities`, `is_rct`, `human_subjects`, gates, tokens, `tagger_version`; latest `updated_at` per work wins |
| `works_study_design_errors` | failed Jev calls (the work stays queued) |
| `works_study_design_progress` | finished chunks per queue build; a retried run skips them |
| `works_study_design` | **served**: `work_id`, `study_designs[]`, `source` (pubmed / tagger), `pubmed_values[]`, `tagger_values[]`; full rebuild by `BuildStudyDesignServed` |

`works_study_design` is not yet merged into `openalex_works` or ES (oxjob #1312
step 6). Until that lands nothing downstream reads it, so this job never
re-stamps works and cannot trip Guardrails.

## Job `Study Design` (jobs/study_design.yaml)

Nightly 19:00 UTC (after End 2 End): build_queue → tag → build_served.
**Since 2026-09-26 Jev tags every work; the student task is out of the job**
(Jason: accuracy over cost, Jev on every new work is ~$2.5K a year; oxjob
#1335). Student rows already in the tagger table stay served. To bring the
student back, restore the task and GPU job cluster from git history (commit
079f71b7) and set `jev_residual_only` to true. Job parameters cap each run:
`max_works` (400K, Jev), `max_usd` ($40), `max_minutes` (150), `rps` (250 of
the 400 req/s account cap), `concurrency` (64), `dry_run`. Queue priority:
works created in the last 30 days, then works with a PMID, then no-PMID works
from 2000 on, then the rest; so the nightly stream is always tagged first and
the backfill drains behind it.

**Spend guards** (added 2026-09-24 after the student stage stopped early and
Jev tagged 17M student-eligible works for ~$900): `max_total_usd` (7,000 since 2026-12-18; was 4,000, then 5,500) is a
ceiling on Jev spend summed over `works_study_design_progress` across every
run; the tag task fails at it instead of starting, so raise it on purpose.
`jev_residual_only` (false since 2026-09-26; true when the student runs) makes Jev tag only works the student routed to it
(`works_study_design_student.route = 'jev'` at the current `STUDENT_VERSION`);
anything the student has not seen stays queued for the next run.

**Widget names are job-parameter names.** Databricks pushes a job parameter
down to every notebook widget with the same name, and that beats a task's
`base_parameters`; the student's cap widget is therefore `student_max_works`,
not `max_works` (which would receive the Jev cap).

**Backfill** (~155M no-PMID + ~24M PMID works with abstracts, ≈ $11K, approved
2026-09-22): run the same job by hand with big caps, e.g.

```
databricks jobs run-now --json '{"job_id": 552446330684613, "job_parameters": {"student_max_works": "200000000", "max_works": "30000000", "max_usd": "1800", "max_minutes": "1380", "rps": "300"}}'
```

At 300 req/s a 23-hour run tags ~25M works (~$1.5K); the whole corpus is about
a week of such runs. With `max_concurrent_runs: 1` the 19:00 nightly queues
behind a running backfill and starts when it ends. A run that dies resumes:
finished chunks are in `works_study_design_progress`, and the first unfinished
chunk is anti-joined against the tagger table before any Jev call.

Health checks after a run: the tagger task's last line (`run done: … tagged, …
failed`), `works_study_design_errors` for the run's `build_id`, and the
PubMed-vs-tagger table `build_served` displays (`both` / `pubmed_only` /
`tagger_only` per value). Expected: PubMed's RCT tag is only ~0.63 precise
against the judge (secondary analyses, sub-studies), so `pubmed_only` on
`randomized-controlled-trial` is mostly PubMed's over-tagging, not the tagger
missing trials.

## Student (oxjob #1335)

Jev's labels are also a training set. `utils/study_design_student.py` runs a
fine-tuned `multilingual-e5-small` (512 tokens over title + venue +
abstract[:6000], soft-trained on 1.5M of the backfill's Jev outputs) that
emits the same 13 probabilities and two Nouls, so `derive()`, the gates and
the served values are unchanged. Weights: `sd.STUDENT_MODEL_DIR`
(`/Volumes/openalex/works/models/study_design/<arm>/`).

Per class the student has a certified positive threshold (`STUDENT_TAU_POS`,
chosen on the judged dev split at the class bar; oxjob #1335 EXPLORE § 3) and
a negative cut (`STUDENT_TAU_NEG`, under which it loses ≤ 2% of Jev's own
positives on 78K held-out labels; RCT 0.5%). A work is the student's when no
class score sits in its band (`student_route`); the rest go to Jev. The
student never emits RCT (its false positives are the rubric's hard cases:
protocols, non-randomised trials and secondary analyses with "randomised" in
the text) and, in v1, not Observational (recall 15 points under Jev's).
Measured on a uniform 100K slice: 13.7% of works reach Jev, $7.4 per million
works instead of $54; the student's value set equals Jev's on 97% of the works
it owns.

Job order: `build_queue` → `student` (GPU job cluster, `mapInPandas`, every
prediction kept in `works_study_design_student`, owned works appended to
`works_study_design_tagger` at `STUDENT_VERSION` with `jev_model` NULL) →
`tag` (Jev, every chunk anti-joined on both versions) → `build_served`. To
re-threshold, change the tau tables, bump `STUDENT_VERSION`, and rebuild from
`works_study_design_student`; no GPU pass needed. A new student (weights or
window) is a new `STUDENT_ARM`, re-certified with `oxjobs #1335
scratch/score_student.py` and `cascade.py` before it ships.

## Served thresholds (2026-09-28, oxjob #1312 step 12)

`works_study_design.study_designs` applies stricter served thresholds than the tagger's own (`sd.SERVED_THRESHOLDS`,
`sd.STUDENT_SERVED_THRESHOLDS`): RCT 0.95 (was 0.90), Clinical Trial 0.97 (Jev 0.90, student 0.86), Study Protocol
0.95 (Jev 0.90, student 0.65); the other values are unchanged. `BuildStudyDesignServed` computes them from the stored
`scores` (`sd.sql_served_values()`), so nothing is re-tagged and `TAGGER_VERSION` is unchanged; `tagger_values` keeps
the tagging output. Why: the development set (mostly biomedical, pools picked by Jev's own predictions) overstated
precision on the works we tag; a population-weighted benchmark (7,742 works, Opus 5.5 judge) found Clinical Trial 0.92,
Study Protocol 0.81 (the student's protocol tags outside MEDLINE 0.72), RCT outside MEDLINE 0.985. Effect: 1,347,097
works change (RCT 840K -> 629K, Clinical Trial 2.93M -> 1.88M, Study Protocol 200K -> 107K); 1,143,253 lose every value.
Public benchmark and code: github.com/ourresearch/openalex-study-designs.

## RCT check (2026-09-28, oxjob #1312 step 12)

`openalex.works.works_study_design_rct_check` (one row per work: `own_trial_report`, `reason`, `model`, `checked_at`)
holds a second opinion from Claude Sonnet 5 on every work served as a randomized controlled trial: is this the trial's
own report? Where it says no, `BuildStudyDesignServed` drops RCT and Clinical Trial. Measured on 2,119 judged
RCT-tagged works: it removes 43 of 58 wrong tags and 11 of 2,054 right ones. Written from desk (plexus task
`study-design-rct-check.sh`, hourly: works served as RCT with no check row); unchecked works are served as tagged
until the next rebuild. Prompt and CLI: github.com/ourresearch/openalex-study-designs `tagger/rct_check.py`.

## No PubMed fallback (2026-09-28, Jason)

Works with no abstract (the tagger never runs on them) no longer get PubMed's tags: judged on title + open-access full
text, PubMed-only tags were right RCT 17/46, Clinical Trial 21/41, Meta-Analysis 49/112, Observational 76/89, Protocol
42/50, SR 103/115, Case Report 81/86 (where the judge could decide). 642,057 works lose study_designs (579,374 case
reports). `works_study_design` now holds tagger rows only (`source` is always 'tagger'); `pubmed_values` stays on them.
