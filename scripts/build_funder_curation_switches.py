#!/usr/bin/env python3
"""Writes the oxjob #3033 (grant curations) additions into two EXISTING notebooks, only when their switch is on, and their
check notebooks always. The switches are in notebooks/funders/curations/rollout.json (all false in prod until each check has run
clean; docs/funding/FUNDER-CURATIONS-ROLLOUT.md). Off, each notebook is byte-for-byte what it was before #3033.

  curation_receipts         notebooks/end2end/CurationReceipts.ipynb: the receipts of grant curations and grant uploads
                            (curation_receipts_funding/: inputs.sql, a cell creating the inputs empty; funding.sql, the CTEs;
                            readme.md, the markdown line). Check: notebooks/end2end/CurationReceiptsFundingCheck.ipynb.
  funders_api_description   notebooks/funders/CreateFundersAPI.ipynb: a funder's curated description over the registry's.
                            Check: notebooks/funders/CreateFundersAPIDescriptionCheck.ipynb.
The Funder Names switch ("funder_names") is scripts/build_funder_resolver_notebook.py's.

Run: python3 scripts/build_funder_curation_switches.py [--check]   (--check fails if a committed notebook is stale)
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ROLLOUT = ROOT / 'notebooks' / 'funders' / 'curations' / 'rollout.json'
RECEIPTS = ROOT / 'notebooks' / 'end2end' / 'CurationReceipts.ipynb'
RECEIPTS_CHECK = ROOT / 'notebooks' / 'end2end' / 'CurationReceiptsFundingCheck.ipynb'
PARTS = ROOT / 'notebooks' / 'end2end' / 'curation_receipts_funding'
API = ROOT / 'notebooks' / 'funders' / 'CreateFundersAPI.ipynb'
API_CHECK = ROOT / 'notebooks' / 'funders' / 'CreateFundersAPIDescriptionCheck.ipynb'
API_DDL = ROOT / 'notebooks' / 'funders' / 'curations' / 'funders_api_description.sql'

STAGING = 'CREATE OR REPLACE TABLE openalex.curations.curation_receipts_tonight AS\nWITH\n'
UNION = 'UNION ALL SELECT * FROM funding\n'
UNION_AT = 'UNION ALL SELECT * FROM grants;'
INPUTS_ID = 'cell-grant-curation-inputs'
README_AT = '- **Grant curations** (oxjob #3033'
API_DDL_ID = 'curated-descriptions-ddl'
DESC_OFF = '  f.description,\n'
DESC_ON = ("  -- oxjob #3033: the funder's own description, when its curator wrote one (FunderCurations; '' clears it); else the registry's\n"
           "  CASE WHEN fcd.funder_id IS NOT NULL THEN NULLIF(TRIM(fcd.description), '') ELSE f.description END AS description,\n")
JOIN_AT = 'LEFT JOIN funder_counts_by_year fcby ON f.funder_id = fcby.funder_id\n'
JOIN = ("LEFT JOIN (SELECT funder_id, MAX_BY(description, created) AS description FROM openalex.funders.funder_curated_descriptions\n"
        "           GROUP BY funder_id) fcd ON fcd.funder_id = f.funder_id   -- one row per funder, whatever the table holds\n")


def rollout():
    return json.loads(ROLLOUT.read_text())


def dump(nb, like):
    return json.dumps(nb, indent=1, ensure_ascii=False) + ('\n' if like.endswith('\n') else '')


def lines(text):
    return text.splitlines(keepends=True)


def code_cell(cell_id, text, like):
    cell = {"cell_type": "code", "execution_count": None, "metadata": dict(like.get('metadata', {})), "outputs": [], "source": lines(text)}
    if 'id' in like:
        cell['id'] = cell_id
    return cell


def receipts(text, on):
    """CurationReceipts with the grant-curation receipts in (on) or out (off); either way from either state."""
    nb = json.loads(text)
    funding, inputs, readme = (PARTS / 'funding.sql').read_text(), (PARTS / 'inputs.sql').read_text().rstrip('\n'), (PARTS / 'readme.md').read_text()
    nb['cells'] = [c for c in nb['cells'] if c.get('id') != INPUTS_ID and not ''.join(c['source']).startswith('%sql\n' + inputs.split('\n')[0])]
    for c in nb['cells']:
        src = ''.join(c['source'])
        if STAGING in src:
            src = src.replace(STAGING + funding, STAGING).replace(UNION + UNION_AT, UNION_AT)
            if on:
                src = src.replace(STAGING, STAGING + funding).replace(UNION_AT, UNION + UNION_AT)
        elif c['cell_type'] == 'markdown' and "## Tonight's receipts" in src:
            if README_AT in src:
                src = src[:src.index(README_AT)].rstrip('\n')
            if on:
                src = src + '\n' + readme
        c['source'] = lines(src)
    if on:
        at = next(i for i, c in enumerate(nb['cells']) if STAGING in ''.join(c['source']))
        nb['cells'].insert(at, code_cell(INPUTS_ID, '%sql\n' + inputs, nb['cells'][at]))
    return dump(nb, text)


def receipts_check(text):
    """The grant-curation part of tonight's receipts, staged in a check table: CurationReceipts with the switch on, its inputs
    cell and its staging statement only, the target renamed. No MERGE, no run row: nothing users-api reads changes."""
    nb = json.loads(receipts(text, True))
    keep = [c for c in nb['cells'] if c.get('id') == INPUTS_ID or STAGING in ''.join(c['source'])]
    stage = ''.join(keep[-1]['source']).replace('openalex.curations.curation_receipts_tonight', 'openalex.curations.curation_receipts_check')
    keep[-1]['source'] = lines(stage)
    md = {"cell_type": "markdown", "metadata": {}, "source": lines(
        "# Curation receipts, grant curations: check run (oxjob #3033)\n\n"
        "Written by `scripts/build_funder_curation_switches.py`. Stages tonight's receipts with the grant-curation part on, into\n"
        "`openalex.curations.curation_receipts_check`; the receipts table and its run rows are untouched. Switch `curation_receipts`\n"
        "on only after this ran clean and the query below shows one receipt per curation id.")}
    if 'id' in keep[0]:
        md['id'] = 'check-0'
    verify = code_cell('check-verify', "%sql\nSELECT kind, outcome, count(*) n, count(*) - count(DISTINCT curation_id) duplicate_ids\n"
                       "FROM openalex.curations.curation_receipts_check GROUP BY ALL ORDER BY 1, 2", keep[-1])
    nb['cells'] = [md] + keep + [verify]
    return dump(nb, text)


def funders_api(text, on):
    nb = json.loads(text)
    ddl = API_DDL.read_text().rstrip('\n')
    nb['cells'] = [c for c in nb['cells'] if c.get('id') != API_DDL_ID and ''.join(c['source']) != ddl]
    for c in nb['cells']:
        src = ''.join(c['source'])
        if 'CREATE OR REPLACE TABLE openalex.funders.funders_api AS' in src:
            src = src.replace(DESC_ON, DESC_OFF).replace(JOIN_AT + JOIN, JOIN_AT)
            if on:
                assert src.count(DESC_OFF) == 1 and src.count(JOIN_AT) == 1, 'CreateFundersAPI changed: update the anchors'
                src = src.replace(DESC_OFF, DESC_ON).replace(JOIN_AT, JOIN_AT + JOIN)
            c['source'] = lines(src)
    if on:
        nb['cells'].insert(1, code_cell(API_DDL_ID, ddl, nb['cells'][1]))
    return dump(nb, text)


def funders_api_check(text):
    """CreateFundersAPI's rebuild with the description on, into openalex.funders.funders_api_description_check (the served table
    is untouched), and what would change. Switch funders_api_description on only after it ran clean: one row per funder, and
    only descriptions differ."""
    nb = json.loads(funders_api(text, True))
    keep = [c for c in nb['cells'] if c.get('id') == API_DDL_ID or 'CREATE OR REPLACE TABLE openalex.funders.funders_api AS' in ''.join(c['source'])]
    build = ''.join(keep[-1]['source']).replace('CREATE OR REPLACE TABLE openalex.funders.funders_api AS',
                                                'CREATE OR REPLACE TABLE openalex.funders.funders_api_description_check AS')
    keep[-1]['source'] = lines(build)
    verify = code_cell('check-verify', "-- one row per funder, and only descriptions differ from the served table\n"
                       "SELECT (SELECT count(*) FROM openalex.funders.funders_api_description_check) rows_check,\n"
                       "  (SELECT count(DISTINCT id) FROM openalex.funders.funders_api_description_check) ids_check,\n"
                       "  (SELECT count(*) FROM openalex.funders.funders_api) rows_served,\n"
                       "  (SELECT count(*) FROM openalex.funders.funders_api_description_check c JOIN openalex.funders.funders_api a ON a.id = c.id\n"
                       "   WHERE NOT (a.description <=> c.description)) descriptions_changed", keep[-1])
    nb['cells'] = keep + [verify]
    return dump(nb, text)


def texts():
    on = rollout()
    r, a = RECEIPTS.read_text(), API.read_text()
    return {RECEIPTS: receipts(r, on['curation_receipts'] is True), RECEIPTS_CHECK: receipts_check(r),
            API: funders_api(a, on['funders_api_description'] is True), API_CHECK: funders_api_check(a)}


if __name__ == '__main__':
    out = texts()
    if '--check' in sys.argv:
        for path, text in out.items():
            assert path.exists() and path.read_text() == text, f'{path.relative_to(ROOT)} is stale: run scripts/build_funder_curation_switches.py'
        print('PASS: CurationReceipts, CreateFundersAPI and their check notebooks match rollout.json')
    else:
        for path, text in out.items():
            path.write_text(text)
            print('wrote', path.relative_to(ROOT))
