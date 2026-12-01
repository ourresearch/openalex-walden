"""Build the Modal app "listed-outputs-matcher": our own copy of the reference matcher's GPU stages (oxjob #1765).

notebooks/awards/RunReferenceMatcherOnListedOutputs runs the reference matcher on funders' listed outputs. Its embed, search and reader
stages call this app, never production's "reference-matcher", so a run can't queue behind the nightly matcher, refresh its
index or write to its volumes. The app = production's notebooks/references/matcher/modal_reference_matcher.py with the edits
listed below and nothing else (the list is Nick's, from oxjob #2579's faculty-matcher, which agreed with production on 99.0%
of 23,552 texts). Each edit must fit exactly once, so after a change to the matcher this script either reapplies cleanly or
stops and names the edit that no longer fits.

What differs from production: its index and model volumes are mounted READ-ONLY; query vectors go to our own volume
listed-outputs-matcher-work; no delta refresh and no list rebuild (the nightly matcher owns those); at most 4 embedding and 8
reader GPUs; SQL on the shared medium warehouse, never the jobs tier.

  python3 scripts/local/listed_outputs_matcher_modal.py <out dir>      # writes <out dir>/listmatch_modal.py
  MODAL_PROFILE=wordslikethis modal deploy <out dir>/listmatch_modal.py  # the shared workspace: it has production's volumes and secrets

Deployed 30 Nov 2026 from matcher commit 74e4b1f2. Redeploy only after rebuilding from main and re-running the parity check
(the job's first run on the 2,000 texts of 24 Nov).
"""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PRODUCTION = ROOT / "notebooks/references/matcher/modal_reference_matcher.py"
SHARED_M = "69a583ace3bdc8d0"

MODAL_EDITS = [
    ('APP = "reference-matcher"', 'APP = "listed-outputs-matcher"'),
    ('VERSION_MARK = "reference-matcher v2', 'VERSION_MARK = "listed-outputs-matcher (#2579 copy) of reference-matcher v2'),
    ('svol = modal.Volume.from_name("oxjob2000-refsearch", version=2)',
     'svol = modal.Volume.from_name("oxjob2000-refsearch", version=2).read_only()   # production\'s lists + delta: read only\n'
     'wvol = modal.Volume.from_name("listed-outputs-matcher-work", create_if_missing=True)          # our query vectors'),
    ('qvol = modal.Volume.from_name("oxjob2000-qwen")', 'qvol = modal.Volume.from_name("oxjob2000-qwen").read_only()'),
    ('READER_GPUS = 24 ', 'READER_GPUS = 8 '),
    ('EMBED_GPUS = 20', 'EMBED_GPUS = 4'),
    ('DEFAULT_WAREHOUSE = "3996dc0a9b183ce3"', f'DEFAULT_WAREHOUSE = "{SHARED_M}"   # the shared medium warehouse, not the jobs tier'),
    # export_queries: our volume
    ('@app.function(image=cpu_image, volumes={"/data": svol}, secrets=[DBX], timeout=3 * 3600, cpu=4, memory=64 * 1024)\ndef export_queries(',
     '@app.function(image=cpu_image, volumes={"/data": svol, "/work": wvol}, secrets=[DBX], timeout=3 * 3600, cpu=4, memory=64 * 1024)\ndef export_queries('),
    ('    base = f"/data/nightly/{build_id}"', '    base = f"/work/nightly/{build_id}"'),
    ('    np.save(f"{base}/q.v.npy", V)\n    svol.commit()', '    np.save(f"{base}/q.v.npy", V)\n    wvol.commit()'),
    # search_gpu: read the queries from our volume
    ('@app.function(image=gpu_image, gpu="H100", volumes={"/data": svol}, secrets=[DBX],',
     '@app.function(image=gpu_image, gpu="H100", volumes={"/data": svol, "/work": wvol}, secrets=[DBX],'),
    ('    svol.reload()\n    T = {"start": time.time()}', '    svol.reload()\n    wvol.reload()\n    T = {"start": time.time()}'),
    ('    H = npy(f"/data/nightly/{build_id}/q.h.npy")', '    H = npy(f"/work/nightly/{build_id}/q.h.npy")'),
    ('np.load(f"/data/nightly/{build_id}/q.v.npy", mmap_mode="r")', 'np.load(f"/work/nightly/{build_id}/q.v.npy", mmap_mode="r")'),
    # run_search: never refresh production's delta, never start a rebuild
    ('    dq = refresh_delta.spawn(warehouse)\n', ''),
    ('    d = dq.get()\n', '    d = {"seconds": 0, "note": "listed-outputs-matcher reads production\'s delta; never refreshes it"}\n'),
    ('    if s["delta_works"] > REBUILD_AT:\n        s["rebuild"] = _start_rebuild(warehouse)\n', ''),
    # the reader merges its adapter in a subprocess that imports this module by file name (30 Nov: the copy's reader crashed on
    # "No module named 'modal_reference_matcher'" and retried until its 90-min timeout)
    ('import modal_reference_matcher as m;', 'import listmatch_modal as m;'),
]


def apply(src, edits):
    for old, new in edits:
        n = src.count(old)
        if n != 1:
            raise SystemExit(f"modal_reference_matcher.py: edit no longer fits ({n} matches): {old[:100]!r}")
        src = src.replace(old, new)
    return src


def build():
    commit = subprocess.run(["git", "-C", str(ROOT), "log", "-1", "--format=%h", "--", "notebooks/references/matcher"],
                            capture_output=True, text=True, check=True).stdout.strip()
    src = apply(PRODUCTION.read_text(), MODAL_EDITS)
    if "import modal_reference_matcher" in src:
        raise SystemExit("the copy still imports production's module by name")
    return (f"# listed-outputs-matcher: a copy of walden {commit} notebooks/references/matcher/modal_reference_matcher.py, built by\n"
            f"# scripts/local/listed_outputs_matcher_modal.py (every difference is listed there).\n") + src


if __name__ == "__main__":
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    (out / "listmatch_modal.py").write_text(build())
    print(f"built {out / 'listmatch_modal.py'}: {len(MODAL_EDITS)} edits")
