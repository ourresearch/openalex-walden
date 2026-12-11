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
- 2026-12-10 17:22 CT: new `contract/vocabularies.json`: values, descriptions and standard terms for /trial-phases (5), /trial-statuses (8), /intervention-types (11) and the 5 new /contributor-roles (#3262 serves them). SCHEMA § 10: default sort -cited_by_count, -registration_date, id.
- 2026-12-10 17:20 CT: vocabularies.json: "Early Phase 1" (ClinicalTrials.gov's capitals, as the records have it), not "Early phase 1" (#3262). build_fields.py now fails if any record's vocabulary display_name differs from vocabularies.json.
- 2026-12-10 17:28 CT: list-view caps set from #3261's profile: investigators, primary_outcomes, secondary_outcomes, other_outcomes cap at 100 like sites and institutions; new fields `investigators_count`, `primary_outcomes_count`, `secondary_outcomes_count`, `other_outcomes_count` (never null). works `clinical_trials` uncapped.
- 2026-12-10 17:40 CT: `golden/isrctn/`: 23 ISRCTN trials rendered by `parse_isrctn.render` (walden branch oxjob3265-isrctn), one per edge case (`picks.json`), all from CC0 records (applied 2019 or later); validated by build_fields.py with the rest (#3265). Their outcomes are empty and `*_outcomes_count` 0: ISRCTN licenses outcome measures CC BY.
- 2026-12-10 17:33 CT: DOIs in lower case everywhere, as works (`https://doi.org/10.1186/isrctn50189673`; #3265). SCHEMA: ISRCTN's first-listed sponsor as `lead_sponsor` is a stated convention; a record citing two numbers of one registry keeps the first in `ids` and is held for review.
- 2026-12-10 17:40 CT: (a) countries: "Palestinian Territories" = PS, "The Gambia" = GM; countries that no longer exist (Serbia and Montenegro, Yugoslavia, Netherlands Antilles) give `country_code` null. (b) Officials: new `is_person_official()` drops names with no person (fewer than two words, digits or @, or role and organization words such as Study, Coordinator, Director, Clinical, Trials, Pharmaceuticals; CJK names without spaces kept); golden NCT04482725 loses "Clinical Reporting Anchor and Disclosur (1452)". (c) Renderer no longer crashes on a site with no country (NCT00065468). (d) New `contract/match_keys.md` and `match_key()`: matches join by (registration, kind, printed name, context), never position or role (#3257, #3260).
- 2026-12-10 17:48 CT: `is_person_official()` v2 from #3257's check over all of silver: keeps surname + initial ("Kuritzkes D"), sets aside a role or degree after the first comma (", Medical Doctor", ", Study chair"), drops names with & and company names that aren't the sponsor's exact name (Novartis, AstraZeneca, Boehringer, Biogen…; surnames Roche, Janssen, Lilly, Otsuka, Takeda, Merck, Bayer kept). On #3257's lists: 864 of ~1,000 wrongly dropped person rows now kept; 1,165 of 1,354 slipped org rows now dropped.
- 2026-12-10 17:58 CT: `is_person_official()` v3 from #3257's v2 run: only the name before the first comma is tested unless what follows marks a company (Inc., Ltd., Clinical Trial); "Surname, Given" read whole; pharm* no longer catches PharmD, pharmacist, pharmacology or pharmacy; & tested only before the comma. On #3257's list of v2's new drops (990 names, 4,199 rows) v3 keeps 867 names / 1,176 rows (pharmacists, degree strings) and still drops the companies (Bristol-Myers Squibb, Boehringer, Novartis…).
- 2026-12-10 18:00 CT: match_keys.md: a site's context is exactly (city or "") + ", " + (country or ""), never concat_ws; investigator output rows carry `institution_ids` (#3260).
- 2026-12-10 18:08 CT: `is_person_official()` v4 from #3257's v3 run: titles (Professor, A/Professor, Associate/Assistant Professor, Dr., Dr. med., Doctor, Mr/Mrs/Ms) are set aside anywhere in the name before the test; Brand and Leader count as roles only as a name's first word ("Jennie Brand Miller", "Arthur Leader" kept); Project and Clinic added. On #3257's list of v3's new drops (597 names, 3,574 rows) v4 keeps 401 names / 427 rows, all people; no change on the earlier lists beyond two more people kept. Golden files unchanged.
- 2026-12-10 18:14 CT: `render(d, m)` looks up sponsor, investigator and site matches by `match_key` first, then by printed name, so a facility name repeated across cities gets each city's own match (#3257: NCT01229813, NCT07019857). Golden files unchanged.
- 2026-12-10 18:47 CT: SCHEMA `funders` row: ISRCTN gives funder names only (its Crossref funder IDs are dropped at fetch, #3265); funders are matched by name or ROR (#3260). No field or golden file changes.

- 2026-12-10 19:40 CT: fields.json legend `api_flags` and SCHEMA § 10: group_by = false means not a documented facet, not a ban; as on works the API groups any field its type allows and refuses only free text (display_name, acronym, registration_number) with a clear error (#3262).
- 2026-12-11 04:52 CT: ISRCTN's reuse condition (#3243 R6, 04:31 CT): every ISRCTN registration names ISRCTN as `source` and carries `landing_page_url` https://www.isrctn.com/ISRCTN…, never null. New `registry_conditions` in fields.json; build_fields.py fails a golden or example file that breaks it (all 23 ISRCTN golden registrations and RECOVERY's pass). SCHEMA § 7 and § 3.7.
- 2026-12-11 12:00 CT: first schema call settled: clinical trials are their own entity type, not a work type (RULINGS.md § 3). No contract change.
- 2026-12-11 12:05 CT: from a pass over Dimensions' trials schema and change history (SCHEMA § 13): new fields `secondary_ids` [{id, type, domain}] (§ 3.1), `design_details` {allocation, intervention_model, primary_purpose, masking, observational_model, time_perspective} as plain words (§ 3.2, un-reserving § 3.8), `conditions_mesh` (§ 3.5); search on investigators[].raw_author_name, investigators[].raw_affiliation_strings, lead_sponsor/collaborators/sites raw_institution_name. ISRCTN golden files and LOTUS carry empty values until #3265 fills them. fields.json: 333 fields, all 78 files pass.
- 2026-12-11 12:24 CT: `design_details.masking` value for no masking is `open-label` (ClinicalTrials.gov's "None (Open Label)"), not `none`, which the API's filters reserve for null (#3262). No other design_details value collides.
- 2026-12-11 12:35 CT: `golden/isrctn/`: the 23 ISRCTN golden files now carry `secondary_ids` and `design_details` as `parse_isrctn.render` fills them (walden branch oxjob3257-dimensions-fields; #3257 for #3265). ISRCTN's typed secondary numbers plus its fixed NCT/EudraCT/IRAS fields, issuer named for ISRCTN's own codes (IRAS, CPMS, NIHR, ClinicalTrials.gov, CTIS...); design details in ClinicalTrials.gov's words only where ISRCTN states the same thing (no masking = `open-label`; "Blinded" without a count stays null). `conditions_mesh` stays [] (ISRCTN gives no MeSH). LOTUS (built from ICTRP, no parser) keeps empty values. No field change; walden needs no re-vendor (its pin 703500d96e has every field).
- 2026-12-11 15:57 CT: **contract v2**, from Jason's answers (15:45 CT; evidence/jason-2026-12-11-feedback.md; SCHEMA § 12, § 14). BREAKING:
  - `lead_sponsor` + `collaborators` → `sponsors[]` `{institution, raw_institution_name, is_lead}`, the lead first; virtual filters `lead_sponsor.id`, `lead_sponsor.type`.
  - `phases` → integers 0-4 (EARLY_PHASE1 0 ... PHASE4 4), ascending; `/trial-phases` retired.
  - `design_details` → `masking` integer 0-4 (NONE 0 ... QUADRUPLE 4) or null; allocation, purpose, models, time perspective dropped (no enum strings).
  - `secondary_ids` → list of strings as printed (no type, no domain).
  - `institutions[].roles` dropped; `arms[].type` dropped.
  - `registration_works`, `registration_works_count` and link type `registration` dropped: registry-copy works leave works (SCHEMA § 1).
  - New: `registrations[].license` (`cc-by` for ISRCTN, null for ClinicalTrials.gov); `has_content.markdown` (false) and `content_urls` (null) until content.openalex.org serves trial documents (SCHEMA § 7).
  - Kept: eligibility age-group booleans; `conditions_mesh`; the five raw-name searches. match_key kinds unchanged.
  - Golden: 50 rendered, 2 excluded; 23 ISRCTN golden files migrated (masking null; licence cc-by); fields.json 315 fields from 78 files, all pass.
