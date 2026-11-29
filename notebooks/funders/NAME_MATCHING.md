## Lookup tables the matchers read, and who builds them

- `funders.funder_name_lookup` (Crossref and DataCite readers, CreateFunderReportedWorkFunders): rebuilt by the Funders job
  (`CreateOrUpdateFunders`) when names change; first published by hand with Funders Name Release (`PublishFunderNameRelease`).
- `common.funder_names_keep` (TagPdfAwardsIncremental, End 2 End's serving filter): no builder in walden. A file Artem uploaded
  through the Databricks UI on 7 Oct 2025, rows Rohan added by hand on 1 Oct 2026, some removed by hand on 16 Oct 2026; since then only
  the Funders job's merge step rewrites funder ids in it.
- `funders.funder_match_policy` (DataCite reader, CreateDataCiteAwards, Awards): no builder in walden. Made by hand by Rohan on
  9 Sep 2026 from the legacy common funder list, one hand change on 16 Oct 2026; since then only the Funders job's merge step.
- `s3://openalex-ingest/awards/europepmc/nih_funder_map.json` (CreateEuropePmcWorkFunders, CreatePubmedWorkFunders): no builder
  in walden; written once on 18 Jun 2026 for the Europe PMC links (oxjob #477).

When a builder moves into walden (the name matcher, oxjob #2373), change its line here.

## The 16 Oct name switch, as shipped (the registry job has run daily since 16 Oct)

Owner Rohan. Current switch: registry package A, no-DOI-forward readers, 204 reviewed aliases, hierarchy/name rules and catalogue-bound lookup. **Zero active merges.** The 59 reviewed twin decisions are audit-only in `deferred_merges.csv`; NICHD is separately deferred in `DEFERRED.md`. `edits.csv` has only its header, and all executable merge mirrors are typed empty relations.

`CreateOrUpdateFunders` is the daily registry loop in plain SQL (production parameters in jobs/create_or_update_funders.yaml); it publishes compat and re-signs the signed name lookup. `name_aliases.csv` contains 183 reviewed and 21 programme aliases, mirrored byte-for-byte in PublishFunderNameRelease's SQL. Aliases do not edit descriptive fields or stored DOIs. Existing registry, identifier and compatibility rows remain byte-identical in this switch. Run `python scripts/validate_funder_name_fixes.py` after changing these files.

Crossref/DataCite behavior is specified in `NODOI_FORWARD.md`. Existing published pairs and award arrays are retained. New references follow ROR/exact-name precedence, then hierarchy leaf, reviewed alias, twin fallback (empty in this release), programme alias. Hierarchies use the final pipe segment, first its normalized full leaf, then its parenthesis-stripped leaf, requiring unique ownership. Broad normalization and all-ROR names apply only to hierarchy leaves. The existing ambiguity, eligibility, served-target and same-run award-map gates remain. DOI bytes can remain metadata but do not drive new matching.

`PublishFunderNameRelease` stages immutable catalogue/registry/identifier before and after images, the 204 aliases, an empty merge table and a signed lookup. Activation verifies zero merges and exact unchanged rows, then publishes only the lookup. The served name is a VIEW after registry cutover; activation does not issue DML through it. Readers fail closed without an active lookup matching the catalogue signature. Source writers remain paused throughout deployment and SQL cutover; use the lane's `push-switch.sh` and `ROHAN-LINES.md` for both forward and inverse deployment.

The reported-funder source UNION has no active redirects. Retained funder entities continue to own their awards and remain eligible for API/ES publication. This release does not implement HTTP funder redirects, refresh the award basis, run readers, mint historical IDs or unpause jobs. The registry job stays PAUSED with dev defaults. The unscheduled name-release job's shared warehouse is dev-only; production uses separately approved serverless SQL bytes.

The one-time seed (`SeedFunders.ipynb`, run by hand; the daily `CreateOrUpdateFunders` has no mode) uses explicit `seed_source` and `seed_version` for a Delta table, independent of whether the served name is a VIEW. The release packet includes recovery for before rename, renamed/absent served name, served compat VIEW, and activated lookup. Full rollback disables the lookup and renames the original retained TABLE back; its history, owner and grants are preserved. No registry/identifier/compat DML is needed in the zero-merge inverse. Eligibility and input barriers must pass before inverse deployment. After any downstream writer advances, this early inverse is forbidden.

The intended switch window is Wed 2026-10-14 daytime after fold-ship rebuilds the m2 baseline, before freeze 00 and the 19:00 PT reader cutoff. Re-certify against the rebuilt baseline, run live s0b and pin/read back its measured no-merge hashes, and include the refreshed first-night count in Casey's confirmed pre-clear. See `GOFIX2.md` and the ordered operator lines in the lane for exact stop rules. A local readiness result is not production authorization.

Jev residuals (`nm1012_jev_*`) remain excluded. After a separate review and gate, accepted aliases would enter `name_aliases.csv` and the explicit release stage; broader residual matching would enter only for unresolved references before conflict/eligibility/served checks. The previously approved frozen cr1303 input remains unchanged.
