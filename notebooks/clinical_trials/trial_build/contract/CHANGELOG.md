# Clinical-trials schema contract: changes

One dated line per change (CT). The build lanes (#3255) code against `fields.json` and `golden/`; the design and
the reasons are in [SCHEMA.md](../SCHEMA.md). Rebuild with `work/build_contract.py` then `work/build_fields.py`.

- 2026-12-10 17:05 CT: first cut. 247 fields; 50 golden ClinicalTrials.gov trials plus 2 left out (expanded access); works-side fields `clinical_trials`, `cited_by_clinical_trial_count`. Shape rhymes with Works and Awards (SCHEMA.md § 0).
- 2026-12-10 16:40 CT: **v1**, from both outside reviews and the lanes' first questions. Breaking for lanes:
  - `fields.json` is now normative and the serving allowlist: nullability declared (lists never null), enums, list
    order, `nested`, provisional list-view caps, `ctgov_path`, a `text_call` for every label field, `virtual`
    (has_posted_results, has_doi, date ranges, outcomes.search, author.id, author.orcid, cites), `never_served`, and
    works-side subfields. New `contract/schema.json` (JSON Schema 2020-12); every golden and example file validates.
    SCHEMA.md § 10's lists are generated from fields.json.
  - Works side: `clinical_trials[]` is `{id, registration_numbers, link_type}`, one entry per (trial, link type);
    `registration_number` (single) is gone.
  - `eligibility` is null when the registry gives none (withheld records); new `accepts_children`, `accepts_adults`,
    `accepts_older_adults` (match ClinicalTrials.gov's own age groups on all 49 golden trials).
  - `doi`: the primary registration's, else the earliest registration's with one; also `ids.doi`.
  - `ids.ctis` keeps the full EU CT number with its suffix (`2020-001113-21-00`).
  - Registrations: added `first_posted_date`, `primary_completion_date` (+ `_precision`, `_is_estimated`),
    `start_date_is_estimated`, `completion_date_is_estimated`; `source` is the full dehydrated source works use
    (ClinicalTrials.gov = S4306506416, retyped repository by the build).
  - Investigators: added `raw_orcid` (works authorship field; ISRCTN ORCIDs go here).
  - `cited_by_count` = distinct works linked as citation, results or protocol; `counts_by_year` sums to it.
  - `sites[].institution` is null when the site has no facility name; a person sponsor (INDIV) never drops the
    same-named PI. Lists have a fixed order (institutions: lead-sponsor, collaborators, investigators, sites).
  - SCHEMA: § 2.3 redirects are temporary (a split can end them); § 3.11 what empty values mean; § 5.1 boundary
    cases for link types; § 5.3 name matches before registration are dropped; § 6 funders as works (one per explicit statement)
    and NIH institute codes; § 11 grouping guards (registry numbers only; master protocols group
    nothing; groups over five registrations or with two from one registry held for review), EU status only when
    trial-wide, ISRCTN mapping.
- 2026-12-10 16:49 CT: SCHEMA § 11 ISRCTN: Stopped = terminated only when final enrolment > 0, else null (ISRCTN prints 0 until a count is reported; #3265).
- 2026-12-10 16:50 CT: funders: no ancestor step (works' funding links expand no lineage; #3260 checked). CATT and PRE-DETERMINE examples back to one funder each.
- 2026-12-10 17:08 CT: `display_name` and `scientific_title` drop one closing full stop (EMPA-REG's brief title ends in one; #3263 saw it on the page). `registrations[].display_name` keeps the registry's text.
- 2026-12-10 17:10 CT: `ids` gains keys `omon` (NL-OMON numbers, separate from `ntr`, which keeps NTR and NL numbers), `slctr`, `repec`, `lbctr`, `itmctr`, `rpcec`, `japic`, `jma`, `chinadrugtrials` (#3258); the renderer recognizes them in ClinicalTrials.gov secondary IDs.
