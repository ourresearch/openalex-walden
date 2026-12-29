"""Do our two borrowed lists still match their sources (oxjob #3257, contract v3)? For CheckRegistryWords, after each build.

ClinicalTrials.gov publishes its lists for machines. Trial statuses and intervention types mirror them, so a value it
adds, drops or renames is a decision for our schema. The display names are compared for statuses only: the API prints
short names for types ("Biological"), while the site and our names have the long ones ("Biological/Vaccine").
"""
import json
import urllib.request

import render_ctgov as rc

ENUMS = "https://clinicaltrials.gov/api/v2/studies/enums"
LISTS = {"trial-statuses": "Status", "intervention-types": "InterventionType"}


def fetch():
    req = urllib.request.Request(ENUMS, headers={"User-Agent": "openalex-clinical-trials/1.0 (+https://openalex.org)"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def standard_changes(enums):
    """[what changed] in ClinicalTrials.gov's two lists against the contract's mapping; [] = the same."""
    out = []
    for vocabulary, name in LISTS.items():
        live = {v["value"]: v.get("legacyValue") for e in enums if e["type"] == name for v in e["values"]}
        ours = rc.WORDS[vocabulary]["nct"]
        if not live:
            out.append(f"{vocabulary}: ClinicalTrials.gov no longer publishes a {name} list")
            continue
        out += [f"{vocabulary}: ClinicalTrials.gov has a new value {v}" for v in sorted(set(live) - set(ours))]
        out += [f"{vocabulary}: ClinicalTrials.gov dropped {v}" for v in sorted(set(ours) - set(live))]
        if vocabulary == "trial-statuses":
            out += [f"{vocabulary}: ClinicalTrials.gov now prints {v} as {live[v]!r}, we say {rc.NAMES[vocabulary][slug]!r}"
                    for v, slug in ours.items() if slug and v in live and live[v] != rc.NAMES[vocabulary][slug]]
    return out


def new_word_lines(rows):
    """One line for each row of registry_new_words."""
    return [f"{r['vocabulary']}: {r['registry']} says {r['word']!r} on {r['registrations']} records (such as {r['example']})"
            for r in rows]
