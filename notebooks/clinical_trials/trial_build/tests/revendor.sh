#!/bin/bash
# Copy #3244's contract at one oxjobs commit into trial_build (oxjob #3257): renderer verbatim, country names,
# fields.json, schema.json, CHANGELOG, golden files, and the raw API records the golden files were rendered from.
# Usage (from the walden checkout): notebooks/clinical_trials/trial_build/tests/revendor.sh <oxjobs commit>
set -euo pipefail
C=$1; R=~/ox/oxjobs; S=working/clinical-trials-schema; B=notebooks/clinical_trials/trial_build
git -C $R show $C:$S/work/render_ctgov.py > $B/lib/render_ctgov.py
git -C $R show $C:$S/work/country_names.json > $B/lib/country_names.json
for f in fields.json schema.json CHANGELOG.md match_keys.md; do git -C $R show $C:$S/contract/$f > $B/contract/$f; done
rm -f $B/tests/golden/*.json $B/tests/golden/*.md
for f in $(git -C $R ls-tree --name-only $C $S/contract/golden/); do git -C $R show $C:$f > $B/tests/golden/$(basename $f); done
cp ~/ox/oxdata/clinical-trials-schema/golden_raw/*.json $B/tests/golden/raw/
git -C $R rev-parse --short=10 $C > $B/contract/PINNED_COMMIT
echo "pinned $(cat $B/contract/PINNED_COMMIT); now run the tests"
