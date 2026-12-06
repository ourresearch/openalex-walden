- **Grant curations** (oxjob #3033; users-api `funders`, `awards` and `authors` awards / reported_awards / award_reviews, and
  funders' grant uploads): read from what the Funder Curations job and Nightly Grants decided, never re-derived. Kinds
  `funder_field`, `award_field`, `award_merge`, `author_award`, `reported_award`, `award_review`, `funder_upload`. New outcomes:
  `served` (a reported grant now public), `held_unchecked` (a reported grant no check has passed yet, or a merge waiting for
  staff or held by a gate: the reason says which), `rejected` (a value walden can't use). A grants upload (curation_id the
  upload id) is `applied` when loaded and `rejected` when not; users-api sets the upload loaded or failed. `effect_live` is
  true for applied and served.
