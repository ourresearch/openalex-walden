#!/Users/jasonpriem/.venvs/desk/bin/python3
"""nsf_par_links_to_s3.py: NSF's own award-to-publication lists, for the funder-reported links leg (oxjob #2711).

Why: the NSF Award API lists, under each award, the journal papers its PI reported (field `jrnl`, fed by NSF's Public
Access Repository, par.nsf.gov). OpenAlex read none of it: about one in five papers NSF lists under an award showed
neither NSF nor the award on the work (fresh samples, 28 Nov 2026). NSF's list is the funder's own assertion, like the
KAKEN, FWF and NWO lists `notebooks/awards/CreateFunderReportedLinks.sql` already reads.

What: for every NSF award id given (OpenAlex's `nsf_award_search` awards), ask the Award API for it, 25 ids a request
(`awards.json?id=a,b,...`; the search endpoint's paging is unstable within one start date, so it is not used), at most
`--workers` requests in flight. Each award's `jrnl` entries become one row: award id, NSF's PAR id, the DOI as NSF holds
it, the title, year, volume, pages, journal and the authors' surnames. Batches are checkpointed to `--work-dir`
(`batches.jsonl`, only ids and `jrnl` kept), so a stopped run resumes where it was. `--build` writes the parquet the
links notebook reads, and `--upload` puts it at s3://openalex-ingest/awards/nsf_par/<date>.parquet (the notebook reads the
newest object).

  nsf_par_links_to_s3.py --ids award_ids.tsv --work-dir DIR            # harvest (resumable)
  nsf_par_links_to_s3.py --ids award_ids.tsv --work-dir DIR --build --upload

award_ids.tsv: first column the award id, header row first, e.g. from
  SELECT funder_award_id FROM openalex.awards.openalex_awards_raw WHERE provenance = 'nsf_award_search'
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request

API = "https://api.nsf.gov/services/v1/awards.json?id={ids}&printFields=id,jrnl&rpp=25"
UA = {"User-Agent": "openalex-awards (https://openalex.org)"}
BATCH = 25


class ApiError(Exception):
    pass


def fetch(ids, tries=6):
    """The awards NSF returns for these ids, each with its jrnl list. An answer that carries a service notification, or no
    award list, is an error (asked again), never an empty result."""
    url = API.format(ids=",".join(ids))
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
                d = json.load(r)["response"]
            if d.get("serviceNotification") or "award" not in d:
                raise ApiError(f"no award list: {str(d.get('serviceNotification'))[:200]}")
            return [{"id": a.get("id"), "jrnl": a.get("jrnl") or []} for a in d["award"]]
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or i == tries - 1:
                raise
            wait = e.headers.get("Retry-After")
            time.sleep(float(wait) if wait and wait.isdigit() else 5 * 2 ** i + random.uniform(0, 3))
        except (urllib.error.URLError, TimeoutError, ValueError, KeyError, ConnectionError, ApiError):
            if i == tries - 1:
                raise
            time.sleep(5 * 2 ** i + random.uniform(0, 3))


def harvest(ids, work_dir, workers):
    path = os.path.join(work_dir, "batches.jsonl")
    done = set()
    if os.path.exists(path):
        with open(path, "rb+") as f:   # a last line cut by a stop is dropped, so the next append starts on a fresh line
            data = f.read()
            if data and not data.endswith(b"\n"):
                f.truncate(data.rfind(b"\n") + 1)
        with open(path) as f:
            for line in f:
                b = json.loads(line)
                done.update(b["ids"] if "ids" in b else ids[b["batch"] * BATCH:(b["batch"] + 1) * BATCH])
    todo_ids = [x for x in ids if x not in done]   # checkpoints hold the ids asked, so a changed id list resumes right
    batches = [(i, todo_ids[s:s + BATCH]) for i, s in enumerate(range(0, len(todo_ids), BATCH), start=len(done) // BATCH + 1_000_000)]
    todo = batches
    print(f"{len(ids):,} ids, {len(done):,} done, {len(todo_ids):,} to ask in {len(todo):,} requests", file=sys.stderr, flush=True)
    t0, n, failed = time.time(), 0, []
    with open(path, "a") as out, cf.ThreadPoolExecutor(workers) as ex:
        it = iter(todo)
        running = {}
        for b in [next(it, None) for _ in range(workers)]:
            if b:
                running[ex.submit(fetch, b[1])] = b
        while running:
            fut = next(cf.as_completed(running))
            i, chunk = running.pop(fut)
            try:
                awards = fut.result()
                out.write(json.dumps({"batch": i, "asked": len(chunk), "ids": chunk, "at": dt.datetime.now().isoformat(timespec="seconds"),
                                      "awards": awards}) + "\n")
                out.flush()
            except Exception as e:  # noqa: BLE001 - recorded and asked again on the next run
                failed.append(i)
                print(f"batch {i} failed: {e}", file=sys.stderr, flush=True)
            n += 1
            if n % 200 == 0:
                rate = n / (time.time() - t0)
                print(f"{n:,}/{len(todo):,} batches, {rate:.2f}/s, ~{(len(todo) - n) / rate / 60:.0f} min left", file=sys.stderr, flush=True)
            b = next(it, None)
            if b:
                running[ex.submit(fetch, b[1])] = b
    print(f"harvest pass done: {n:,} batches asked, {len(failed):,} failed (rerun to ask them again)", file=sys.stderr)
    return not failed


DOI = re.compile(r"(10\.\d{4,9}/\S+)")


def surnames(auth):
    """'Boudouridis, A. and Yizengaw, E.' -> ['Boudouridis', 'Yizengaw']; 'María González-Howard' -> ['González-Howard']."""
    out = []
    for name in re.split(r"\s+and\s+|;", auth or ""):
        name = name.strip()
        if not name:
            continue
        s = name.split(",", 1)[0] if "," in name else name.split()[-1]
        s = s.strip()
        if s:
            out.append(s)
    return out


def build(work_dir, ids):
    """One row per listed paper. Refuses to build unless every id was asked; ids NSF answered nothing for are reported."""
    import pandas as pd
    rows, asked, answered = [], set(), set()
    seen = set()
    with open(os.path.join(work_dir, "batches.jsonl")) as f:
        for line in f:
            b = json.loads(line)
            chunk = b["ids"] if "ids" in b else ids[b["batch"] * BATCH:(b["batch"] + 1) * BATCH]
            asked.update(chunk)
            for a in b["awards"]:
                if a["id"] in answered:
                    continue
                answered.add(a["id"])
                for k, p in enumerate(a["jrnl"]):
                    key = p.get("parPblcId") or f"{a['id']}:{k}"
                    if (a["id"], key) in seen:
                        continue
                    seen.add((a["id"], key))
                    raw = (p.get("dgtlObjId") or "").strip()
                    m = DOI.search(raw)
                    rows.append({
                        "award_id": a["id"],
                        "par_id": p.get("parPblcId"),
                        "output_key": key,
                        "doi": raw or None,
                        "doi_clean": re.sub(r"[.,;:]+$", "", m.group(1)).lower() if m else None,
                        "title": (p.get("artTitl") or "").strip() or None,
                        "year": int(p["jrnlYr"]) if str(p.get("jrnlYr") or "").isdigit() else None,
                        "volume": p.get("jrnlVol"),
                        "pages": p.get("artPageNum"),
                        "journal": p.get("jrnlTitl"),
                        "authors": p.get("auth"),
                        "surnames": surnames(p.get("auth")),
                    })
    missing = set(ids) - asked
    if missing:
        sys.exit(f"{len(missing):,} ids never asked (e.g. {sorted(missing)[:5]}): rerun the harvest before --build")
    df = pd.DataFrame(rows)
    for c in ("award_id", "par_id", "output_key", "doi", "doi_clean", "title", "volume", "pages", "journal", "authors"):
        df[c] = df[c].astype("string")   # typed even when a column holds no value at all
    df["year"] = df["year"].astype("Int32")
    out = os.path.join(work_dir, f"{dt.date.today().isoformat()}.parquet")
    df.to_parquet(out, index=False)
    unanswered = asked - answered
    print(f"asked {len(asked):,} ids, NSF answered {len(answered):,} ({len(unanswered):,} unknown to NSF, e.g. {sorted(unanswered)[:5]}); "
          f"{len(df):,} listed papers under {df.award_id.nunique():,} awards; "
          f"with a DOI {df.doi_clean.notna().sum():,} ({df.doi_clean.nunique():,} distinct) -> {out}", file=sys.stderr)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ids", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--upload", action="store_true")
    a = ap.parse_args()
    os.makedirs(a.work_dir, exist_ok=True)
    with open(a.ids) as f:
        next(f)
        ids = list(dict.fromkeys(line.split("\t")[0].strip() for line in f if line.strip()))
    ok = harvest(ids, a.work_dir, a.workers)
    if a.build:
        if not ok:
            sys.exit("some batches failed: rerun to ask them again before --build")
        out = build(a.work_dir, ids)
        if a.upload:
            import boto3
            key = f"awards/nsf_par/{os.path.basename(out)}"
            boto3.client("s3").upload_file(out, "openalex-ingest", key)
            print(f"uploaded s3://openalex-ingest/{key}", file=sys.stderr)


if __name__ == "__main__":
    main()
