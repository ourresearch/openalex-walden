"""One NIH family list (oxjob #2014, stage 1): nih_fold.NIH_FAMILY is the list, and every SQL copy must equal it.

SQL notebooks cannot import Python, so the copies stay literal and these tests pin them. The PubMed leg's two copies are
checked in test_create_pubmed_work_funders.py. The funders release packets (notebooks/funders/release) are records of
past runs and are not checked.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
import nih_fold  # noqa: E402

LIST = r'(4320332161(?:,\s*\d{10})+)'
COPIES = {   # every live file that holds the list -> how many times
    'notebooks/awards/nightly_grants/lib/nih_fold.py': 1,
    'notebooks/awards/CreatePubmedWorkFunders.sql': 2,
    'notebooks/awards/ProduceNihPubmedRelinks.sql': 1,
    'notebooks/funders/CreateOrUpdateFunders.ipynb': 1,
}


def ids(text):
    return tuple(int(x) for x in re.findall(r'\d{10}', text))


def test_relinks_reads_the_nih_family():
    sql = (ROOT / 'notebooks/awards/ProduceNihPubmedRelinks.sql').read_text()
    lists = re.findall(r'funder_id IN \(' + LIST + r'\)', sql)
    assert len(lists) == 1 and ids(lists[0]) == nih_fold.NIH_FAMILY


def test_funders_nih_guard_is_the_nih_family():
    cells = json.loads((ROOT / 'notebooks/funders/CreateOrUpdateFunders.ipynb').read_text())['cells']
    code = ''.join(''.join(c['source']) for c in cells)
    lists = re.findall(r'nih_guard_ids AS SELECT explode\(array\(' + LIST + r'\)\)', code)
    assert len(lists) == 1 and ids(lists[0]) == nih_fold.NIH_FAMILY


def test_no_other_copy():
    """Any list sharing 20+ ids with the family is a copy. A new one fails here (read nih_fold where you can, else add the file
    to COPIES and pin it like the ones above), and so does a copy anywhere that drifts from nih_fold."""
    family, found, drifted = set(nih_fold.NIH_FAMILY), {}, []
    for top in ('notebooks', 'scripts', 'jobs'):
        for p in (ROOT / top).rglob('*'):
            rel = p.relative_to(ROOT).as_posix()
            if not p.is_file() or '/release/' in rel or '/tests/' in rel or p.suffix not in ('.sql', '.py', '.ipynb', '.yaml', '.yml'):
                continue
            for m in re.findall(r'\(((?:\s*\d{10}\s*,)+\s*\d{10}\s*,?\s*)\)', p.read_text(errors='ignore')):
                got = ids(m)
                if len(family & set(got)) >= 20:
                    found[rel] = found.get(rel, 0) + 1
                    if got != nih_fold.NIH_FAMILY:
                        drifted.append(rel)
    assert not drifted and found == COPIES, (drifted, found)
