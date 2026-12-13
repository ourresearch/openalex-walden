# Match keys: joining a parsed record to the matchers' output

Part of the #3244 contract. The ingest (#3257) parses each registry record; the matchers (#3260) decide which
OpenAlex institution or author each printed name is. Both sides find a match by the same key, computed by
`match_key()` in [work/render_ctgov.py](../work/render_ctgov.py). Import it or copy it exactly.

```
match_key(registration_id, kind, raw_name, context) = sha1( norm(registration_id) 0x1F kind 0x1F norm(raw_name) 0x1F norm(context) )
norm(x) = NFKC, whitespace runs to one space, strip " ,.;" at both ends, casefold
```

| kind | raw_name | context |
|---|---|---|
| `investigator` | `raw_author_name` as printed (degrees kept) | the raw affiliation string, or "" |
| `lead_sponsor` | `raw_institution_name` | "" |
| `collaborator` | `raw_institution_name` | "" |
| `site` | `raw_institution_name` (the facility) | exactly `(city or "") + ", " + (country or "")`, the registry's country name; never `concat_ws` (a site with no city gives `", United States"`, which `norm` turns into `united states`) |

`registration_id` is the registration's `id` (`nct:NCT01131676`, `isrctn:ISRCTN50189673`).

**Why these parts.** Position and role are left out: registries reorder officials and change roles between
updates, and neither changes who the person is, so a match keyed on them would be lost for no reason. The name and
its context are in: when either changes, the key changes and the matcher matches the new key afresh, so a stale
match never sticks to a changed name. Two entries with the same name and context in one record are the same person
or place and share one match.

**Output rows** (the matchers write, the ingest joins): `{match_key, kind, registration_id, raw_name, context,
id, score, method, matched_at}`, plus `institution_ids` for an investigator (the affiliation's institutions, beside
the author), one row per key; `id` null means "processed, no match cleared the bar" (SCHEMA
§ 3.11). A key with no row has not been processed yet: the build doesn't serve the field until every key has a row.

**In the reference renderer.** `render(d, m)` takes `m["sponsors"]`, `m["investigators"]` and `m["sites"]` keyed by
`match_key` (what the build passes), falling back to the printed name (hand-made inputs, as in the examples). Keyed
by name, a generic facility repeated across cities ("University Hospital" in Odense and Linköping, "Research Site"
hundreds of times in one industry trial) would collide; by key, each slot gets its own match.

**Contract v2 (11 Dec 2026):** the record's `lead_sponsor` and `collaborators` became one `sponsors` list with `is_lead`. The match_key `kind` values are unchanged (`lead_sponsor` for the lead, `collaborator` for the rest), so every key computed so far still holds.
