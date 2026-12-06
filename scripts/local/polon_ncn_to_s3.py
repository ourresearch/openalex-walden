#!/usr/bin/env python3
"""
NCN (Narodowe Centrum Nauki, Poland) grants from Poland's POLON registry, for the Awards job (source polon_ncn)
=============================================================================================================

Poland's national research registry (POLON, published through RAD-on's open API) lists the projects that Polish
institutions report, for every funder. This script keeps the projects that NCN finances and writes one row per NCN
registration number (UMO number, e.g. 2018/29/B/HS1/02676), with the English title and summary where the registry has
them (else the Polish ones), dates, the PLN amount, the project leader (with ORCID) and the leader's institution.

Why: NCN's grants in OpenAlex were its ranking lists (provenance ncn_ranking_lists: made-up ids such as 17_OPUS_10000, no
summaries, no papers) plus the numbers papers cite, which have no title (IAMHRF item 4). The registry carries the cited
number, so a paper-side grant written as the bare number gets the registry's title and summary under its own id.

Rules (each counted in the report):
- NCN's project: a financing institution named exactly "Narodowe Centrum Nauki".
- The number: the projectNumber, upper case, spaces removed, dashes unified, with at most a UMO/DEC/NCN prefix
  (UMO-2018/29/B/HS1/02676 -> 2018/29/B/HS1/02676). Anything else (a typo, a suffix such as /2, free text) is left out:
  a wrong number would put the text on another grant.
- One row per number. Institutions report the same project separately (partners, a move), so each field takes the first
  real value over the reports in a fixed order (an English title first, then the leader institution's report, then
  the newest refresh, then the registry's project id). Dates: the earliest start and latest end over the reports.
- The amount (nationalFunds, PLN) only when every report that gives one gives the same one; otherwise none.
- The lead: a "Kierownik Projektu" (project leader) from the leading institution's report first, the current one first;
  a name written all in capitals is title-cased (ANNA NOWAK -> Anna Nowak); the ORCID only when it has ORCID's shape.
- A text is real when it has at least 4 letters and is not a placeholder ("brak", "-", "do uzupełnienia", ...); a summary
  also needs 40 characters. A name needs 2 letters (Rak, Lis and Łoś are surnames).

Output (all strings): funder_award_id, title, title_lang, description, description_lang, amount, currency,
  start_date_raw, end_date_raw, pi_given, pi_family, pi_orcid, institution, scheme, polon_uuids, reports
  s3 object: s3://openalex-ingest/awards/ncn/polon_ncn_<YYYYMMDD>.parquet (frozen in sources.csv; a new pull is a new object)

Usage:
    python3 polon_ncn_to_s3.py --raw-out DIR                       # fetch the whole registry (~490 pages, ~45 min, polite)
    python3 polon_ncn_to_s3.py --from-jsonl RAW.jsonl --pulled 2026-12-03 --output-dir DIR   # build the parquet
The upload is a separate, reviewed step (the script prints the command); it never writes to S3.
"""

import argparse, hashlib, json, re, sys, time, urllib.error, urllib.request
from pathlib import Path

BASE = "https://radon.nauka.gov.pl/opendata/polon/projects?resultNumbers=100"
UA = "research-script"
PAUSE_S = 1.6
NCN = "Narodowe Centrum Nauki"
CORE = re.compile(r"^(?:(?:UMO|DEC|NCN)[-_./]*)?(\d{4}/\d{2}/[A-Z]{1,2}/[A-Z]{2,3}\d{1,2}/\d{5})$")
ORCID = re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")
PLACEHOLDERS = {"brak", "brak danych", "do uzupełnienia", "do uzupelnienia", "nie dotyczy", "none", "null", "n/a", "na",
                "tbd", "xxx", "x", "-", ".", "abstract", "streszczenie", "title", "tytuł"}
LEADER = "kierownik projektu"
MIN_SUMMARY = 40
MIN_ROWS = 15000   # shrink guard: the 3 Dec 2026 pull gives more; fewer means a broken pull
COLUMNS = ["funder_award_id", "title", "title_lang", "description", "description_lang", "amount", "currency",
           "start_date_raw", "end_date_raw", "pi_given", "pi_family", "pi_orcid", "institution", "scheme",
           "polon_uuids", "reports"]


# ------------------------------------------------------------------ fetch

def get(url):
    err = None
    for i in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=90) as f:
                ctype, body = f.headers.get("Content-Type", ""), f.read()
            if "json" not in ctype:
                sys.exit(f"STOP: non-JSON answer ({ctype}) at {url}")
            return json.loads(body)
        except urllib.error.HTTPError as e:
            if e.code in (401, 403, 429):
                sys.exit(f"STOP: HTTP {e.code} at {url} (a block; not retried)")
            err = e
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            err = e
        time.sleep(10 * (i + 1))
    sys.exit(f"STOP: 4 failures at {url}: {err}")


def fetch(out_dir: Path) -> Path:
    out = out_dir / "polon_projects_raw.jsonl"
    token, n = None, 0
    with open(out, "w", encoding="utf-8") as fh:
        while True:
            d = get(BASE + (f"&token={token}" if token else ""))
            rs = d.get("results") or []
            for r in rs:
                fh.write(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n")
            n += len(rs)
            tok = (d.get("pagination") or {}).get("token")
            if not rs or not tok or tok == token:
                break
            token = tok
            time.sleep(PAUSE_S)
    print(f"fetched {n} projects to {out}")
    return out


# ------------------------------------------------------------------ build

def clean(s):
    return re.sub(r"\s+", " ", s).strip() if isinstance(s, str) else ""


def real(s, min_len=0):
    s = clean(s)
    if len(s) < min_len or s.lower().strip(" .") in PLACEHOLDERS or s.lower() in PLACEHOLDERS:
        return None
    return s if sum(ch.isalpha() for ch in s) >= 4 else None


def person(s):
    s = clean(s)
    if s.lower().strip(" .") in PLACEHOLDERS or sum(ch.isalpha() for ch in s) < 2:
        return None
    return s.title() if s == s.upper() and s != s.lower() else s


def umo(number):
    s = re.sub(r"[‐-―−]", "-", (number or "").upper())
    m = CORE.match(re.sub(r"\s+", "", s))
    return m.group(1) if m else None


def is_ncn(rec):
    return any(clean(f.get("financingInstitutionName")) == NCN for f in rec.get("financingInstitutions") or [])


def leader_report(rec):
    """The report comes from the leading institution (or the project has a single one)."""
    insts = rec.get("implementingInstitutions") or []
    me = rec.get("entityShowingAchievementsUuid")
    return len(insts) <= 1 or any(i.get("institutionUuid") == me and clean(i.get("leader")) == "Tak" for i in insts)


def order_key(rec):
    return (0 if real(rec.get("projectTitleEn")) else 1, 0 if leader_report(rec) else 1,
            -int(rec.get("lastRefresh") or 0), rec.get("projectUuid") or "")


def lead(recs):
    """The leading institution's report first (a partner's report names its own manager), then the order_key order. The
    ORCID may come from another report that names the same person (reports differ in what they fill)."""
    def leaders(rec):
        ms = [m for m in rec.get("projectManagers") or [] if clean(m.get("kindManager")).lower() == LEADER and person(m.get("lastName"))]
        return sorted(ms, key=lambda m: (m.get("endDate") is not None, clean(m.get("endDate"))))
    def orcid_of(m):
        o = clean(m.get("ORCID")).upper().replace("HTTPS://ORCID.ORG/", "")
        return o if ORCID.match(o) else None
    same = lambda m, giv, fam: ((person(m.get("firstName")) or "").casefold(), person(m.get("lastName")).casefold()) == ((giv or "").casefold(), fam.casefold())
    for rec in sorted(recs, key=lambda r: (0 if leader_report(r) else 1,) + order_key(r)[2:]):
        for m in leaders(rec):
            fam, giv = person(m.get("lastName")), person(m.get("firstName"))
            orcid = orcid_of(m) or first(orcid_of(o) for r in recs for o in leaders(r) if same(o, giv, fam))
            return giv, fam, orcid, clean(m.get("institutionName")) or None
    return None, None, None, None


def first(values):
    return next((v for v in values if v), None)


def amount(recs):
    vals = set()
    for rec in recs:
        v = clean(str(rec.get("nationalFunds"))) if rec.get("nationalFunds") is not None else ""
        if re.fullmatch(r"\d+(\.\d+)?", v) and float(v) > 0:
            vals.add(float(v))
    return (f"{vals.pop():.2f}".rstrip("0").rstrip("."), "PLN") if len(vals) == 1 else (None, None)


def build(records, report=None):
    report = report if report is not None else {}
    groups, c = {}, report.setdefault("counts", {})
    bump = lambda k: c.__setitem__(k, c.get(k, 0) + 1)
    for rec in records:
        bump("projects")
        if not is_ncn(rec):
            continue
        bump("ncn_projects")
        k = umo(rec.get("projectNumber"))
        if not k:
            bump("ncn_left_out_number")
            report.setdefault("left_out_numbers", []).append(rec.get("projectNumber"))
            continue
        groups.setdefault(k, []).append(rec)
    rows = []
    for k in sorted(groups):
        recs = sorted(groups[k], key=order_key)
        t_en = first(real(r.get("projectTitleEn")) for r in recs)
        t_pl = first(real(r.get("projectTitlePl")) for r in recs)
        d_en = first(real(r.get("projectAbstractEn"), MIN_SUMMARY) for r in recs)
        d_pl = first(real(r.get("projectAbstractPl"), MIN_SUMMARY) for r in recs)
        giv, fam, orcid, lead_inst = lead(recs)
        amt, ccy = amount(recs)
        if len(recs) > 1:
            bump("numbers_on_several_reports")
            if amt is None and any(r.get("nationalFunds") for r in recs):
                bump("amount_left_out_reports_disagree")
        starts = sorted(clean(r.get("projectStartDate")) for r in recs if re.fullmatch(r"\d{4}-\d{2}-\d{2}", clean(r.get("projectStartDate"))))
        ends = sorted(clean(r.get("projectEndDate")) for r in recs if re.fullmatch(r"\d{4}-\d{2}-\d{2}", clean(r.get("projectEndDate"))))
        rows.append({
            "funder_award_id": k,
            "title": t_en or t_pl, "title_lang": "en" if t_en else ("pl" if t_pl else None),
            "description": d_en or d_pl, "description_lang": "en" if d_en else ("pl" if d_pl else None),
            "amount": amt, "currency": ccy,
            "start_date_raw": starts[0] if starts else None, "end_date_raw": ends[-1] if ends else None,
            "pi_given": giv, "pi_family": fam, "pi_orcid": orcid,
            "institution": lead_inst or first(clean(r.get("entityShowingAchievementsName")) for r in recs),
            "scheme": first(real(r.get("projectClassification"), 0) for r in recs if clean(r.get("projectClassification")) != "Inna"),
            "polon_uuids": "|".join(sorted({r.get("projectUuid") or "" for r in recs} - {""})),
            "reports": str(len(recs)),
        })
    c["rows"] = len(rows)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-out", help="fetch the registry into this folder")
    ap.add_argument("--from-jsonl", help="build from a raw pull (one project per line)")
    ap.add_argument("--pulled", help="the pull's date, YYYY-MM-DD (names the object)")
    ap.add_argument("--output-dir", default=".")
    a = ap.parse_args()
    if a.raw_out:
        fetch(Path(a.raw_out))
        return
    if not (a.from_jsonl and a.pulled and re.fullmatch(r"\d{4}-\d{2}-\d{2}", a.pulled)):
        sys.exit("give --from-jsonl and --pulled YYYY-MM-DD (or --raw-out to fetch)")
    import pandas as pd
    with open(a.from_jsonl, encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh]
    report = {}
    rows = build(records, report)
    if len(rows) < MIN_ROWS:
        sys.exit(f"SHRINK GUARD: {len(rows)} rows < {MIN_ROWS}")
    df = pd.DataFrame(rows, columns=COLUMNS).astype("string")
    assert df["funder_award_id"].is_unique
    out = Path(a.output_dir) / f"polon_ncn_{a.pulled.replace('-', '')}.parquet"
    df.to_parquet(out, index=False)
    sha = hashlib.sha256(out.read_bytes()).hexdigest()
    report["coverage"] = {col: int(df[col].notna().sum()) for col in COLUMNS}
    report["title_lang"] = {str(k): int(v) for k, v in df["title_lang"].fillna("none").value_counts().items()}
    report["description_lang"] = {str(k): int(v) for k, v in df["description_lang"].fillna("none").value_counts().items()}
    report["left_out_numbers"] = report.get("left_out_numbers", [])[:200]
    report.update({"output": str(out), "sha256": sha, "rows": len(df)})
    Path(str(out) + ".report.json").write_text(json.dumps(report, ensure_ascii=False, indent=1, default=str) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "left_out_numbers"}, ensure_ascii=False, indent=1, default=str))
    print(f"upload (reviewed step): aws s3 cp {out} s3://openalex-ingest/awards/ncn/{out.name}  # sha256 {sha}")


if __name__ == "__main__":
    main()
