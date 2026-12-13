#!/bin/bash
# Copy #3244's contract at one oxjobs commit into trial_build (oxjob #3257): fields.json, schema.json, the vocabularies
# and the registries' word mappings the parsers read, CHANGELOG, match keys, the ClinicalTrials.gov golden files, and the raw
# API records those were rendered from.
# Usage (from the walden checkout): notebooks/clinical_trials/trial_build/tests/revendor.sh <oxjobs commit> [contract folder]
# The folder is contract/ (final) unless named: contract-v3-draft while v3 is a draft.
# The renderer (lib/render_ctgov.py) is written here from contract v3 on; #3244 keeps a copy for its examples.
set -euo pipefail
C=$1; F=${2:-contract}; R=~/ox/oxjobs; S=working/clinical-trials-schema; B=notebooks/clinical_trials/trial_build
git -C $R show $C:$S/work/country_names.json > $B/lib/country_names.json
mkdir -p $B/contract/mappings
for f in fields.json schema.json match_keys.md vocabularies.json mappings/trial-statuses.json mappings/intervention-types.json; do
  git -C $R show $C:$S/$F/$f > $B/contract/$f; done
if [ $F = contract ]; then git -C $R show $C:$S/$F/CHANGELOG.md > $B/contract/CHANGELOG.md; fi
rm -f $B/tests/golden/*.json $B/tests/golden/*.md
# ClinicalTrials.gov's only (top level): other registries' golden files stay in oxjobs (this repository is public)
for f in $(git -C $R ls-tree $C $S/$F/golden/ | awk '$2 == "blob" {print $4}'); do git -C $R show $C:$f > $B/tests/golden/$(basename $f); done
cp ~/ox/oxdata/clinical-trials-schema/golden_raw/*.json $B/tests/golden/raw/
git -C $R rev-parse --short=10 $C > $B/contract/PINNED_COMMIT
echo "pinned $(cat $B/contract/PINNED_COMMIT) ($F); now run the tests"
# Can the live index take this contract in place (#3261)? ADDITIVE: the nightly sync puts the new paths itself.
# NOT_ADDITIVE (exit 2): rebuild the index before this contract lands. Read-only; needs ES_URL_WALDEN (desk has it).
~/.local/bin/python3 notebooks/clinical_trials/index/upgrade_trials_mapping.py --fields $B/contract/fields.json
