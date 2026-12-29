#!/usr/bin/env python3
"""
Movember -> S3: the funded programs on Movember's report cards
==============================================================

Movember is OpenAlex funder F4320310747. Before this source every Movember award came from paper
acknowledgements (109 on 3 Dec 2026, none titled). Movember publishes one "report card" per funded
program: https://us.movember.com/report-cards ("The Work We Fund", about 530 programs in 20+ countries).

How the page gets its data (read 3 Dec 2026), both under /report-cards/, which robots.txt allows
(it disallows only /api/, /_next/ and /resources/):
  - the list: GET /report-cards/get-report-card/?report_page=N[&report_country=xx] returns JSON
    {"elements": [<card html>, ...16], "paginator": "<... Page N of M ...>"}; the page's own script calls it.
  - one program: GET /report-cards/view/id/<id>/<slug>?ajax=true returns JSON {"content": "<card html>"};
    the page's own script calls it when a card is opened.
Each program has Movember's own numeric id (the report card id, e.g. 3446), which becomes funder_award_id.

Fields on a program's card: title; "Movember Funding to Date" (currency + amount); "What we seek to achieve";
a list of Country, Co-funded, Implemented by, Project start date (month and year), Project Status (and on some
cards other labels, all kept); "About the project"; on some cards further slides. The facts and every label
(labels_json) are kept. Movember's own text (aims, about, sections, page HTML) is kept only with --with-text:
we show it with a link back to the card and take it down if Movember objects (Kyle's yes of 16 Dec 2026, oxjob #2014).

Nothing is estimated here: an amount is parsed only when the text is exactly "<ISO currency> <grouped number>";
any other text ("Global Funding AUD equivalent ...") leaves amount empty and is kept in funding_text.

Politeness: generic user agent, one request at a time, --sleep seconds (default 2.0) between requests.
A 401/403/407/429, or a page that looks like a login, captcha or bot check, stops the run (exit 3): never work
around it.

Output (all string columns): <output-dir>/movember_report_cards.parquet and .jsonl, plus manifest.json
(row count, sha256, fetch window). The S3 upload is a separate, explicit step (--upload); by default nothing
leaves the machine. Target: s3://openalex-ingest/awards/movember/movember_report_cards.parquet, or
movember_report_cards_with_text.parquet with --with-text

Usage:
  python movember_to_s3.py --output-dir /tmp/movember --limit 5 --skip-country-lists   # smoke: 5 programs
  python movember_to_s3.py --output-dir /tmp/movember                                  # full run, resumable (raw/)
  python movember_to_s3.py --output-dir /tmp/movember --upload                         # also copy the parquet to S3
"""

import argparse
import hashlib
import html as htmllib
import json
import re
import subprocess
import sys
import time
import urllib.robotparser
from datetime import datetime, timezone
from pathlib import Path

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    sys.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
except (AttributeError, ValueError):
    pass

import pandas as pd
import requests
from bs4 import BeautifulSoup

BASE = "https://us.movember.com/"
LIST_URL = BASE + "report-cards/get-report-card/"
ROBOTS_URL = "https://movember.com/robots.txt"   # us.movember.com/robots.txt redirects here
UA = "research-script"
S3_URI = "s3://openalex-ingest/awards/movember/movember_report_cards.parquet"
OUT_NAME = "movember_report_cards"
PER_PAGE = 16
# The country filter's options on the page (3 Dec 2026); eu and ex are regions, not countries.
COUNTRY_FILTERS = ["au", "at", "be", "ca", "cz", "dk", "fi", "fr", "de", "hk", "ie", "nl", "nz", "no", "eu", "ex",
                   "sg", "za", "es", "se", "ch", "gb", "us"]
CATEGORIES = {"1": "Prostate Cancer", "5": "Men's Health", "9": "Mental Health and Suicide Prevention",
              "13": "Testicular Cancer"}
BLOCK_MARKERS = ["captcha", "cf-challenge", "challenge-platform", "are you a robot", "access denied",
                 "verify you are human", "attention required"]
MAX_CONSECUTIVE_FAIL = 5
AMOUNT_RE = re.compile(r"^([A-Z]{3})\s+(\d{1,3}(?:,\d{3})*(?:\.\d{1,2})?)$")
PAGE_OF_RE = re.compile(r"Page\s+(\d+)\s+of\s+(\d+)")

COLS = ["report_card_id", "url", "title", "category_id", "category", "list_country", "list_funding_text",
        "list_snippet", "filter_countries", "funding_text", "currency", "amount", "aim", "about",
        "country", "co_funded", "implemented_by", "start_text", "end_text", "status", "labels_json",
        "sections_json", "content_html", "fetched_at"]
# Movember's own program text, kept only with --with-text and then uploaded to its own object.
TEXT_COLS = ["list_snippet", "aim", "about", "sections_json", "content_html"]


class Blocked(RuntimeError):
    pass


def clean(s):
    if s is None:
        return None
    s = htmllib.unescape(s).replace("\xa0", " ")
    s = re.sub(r"[ \t\r\f\v]+", " ", s)
    s = re.sub(r" *\n[ \n]*", "\n", s).strip()
    return s or None


def text_of(el):
    if el is None:
        return None
    for br in el.find_all("br"):
        br.replace_with("\n")
    return clean(el.get_text())


def parse_amount(t):
    """(currency, amount) only for exactly '<ISO> <grouped number>'; otherwise (None, None)."""
    if not t:
        return None, None
    m = AMOUNT_RE.match(t.strip())
    if not m:
        return None, None
    return m.group(1), m.group(2).replace(",", "")


class Client:
    def __init__(self, sleep):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
        self.sleep = sleep
        self.last = 0.0
        self.calls = 0

    def get(self, url, params=None, want_json=False):
        for attempt in range(1, 4):
            wait = self.sleep - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            self.calls += 1
            try:
                r = self.s.get(url, params=params, timeout=45,
                               headers={"X-Requested-With": "XMLHttpRequest"} if want_json else None)
            except requests.RequestException as e:
                print(f"  request error {type(e).__name__} on {url} (attempt {attempt}/3)")
                time.sleep(5 * attempt)
                continue
            print(f"  GET {r.url} -> {r.status_code} {len(r.content)}B")
            if r.status_code in (401, 403, 407, 429):
                raise Blocked(f"HTTP {r.status_code} on {r.url}")
            ctype = r.headers.get("content-type", "")
            if want_json and "json" not in ctype:
                low = r.text[:20000].lower()
                hits = [m for m in BLOCK_MARKERS if m in low]
                if hits:
                    raise Blocked(f"non-JSON answer that looks like a block ({hits}) on {r.url}")
            if r.status_code >= 500:
                time.sleep(5 * attempt)
                continue
            if r.status_code != 200:
                return None
            if want_json:
                try:
                    return r.json()
                except ValueError:
                    print(f"  not JSON on {r.url} (attempt {attempt}/3)")
                    time.sleep(5 * attempt)
                    continue
            return r.text
        return None


def check_robots(urls):
    rp = urllib.robotparser.RobotFileParser()
    rp.set_url(ROBOTS_URL)
    rp.read()
    verdict = {u: rp.can_fetch(UA, u) for u in urls}
    print(f"robots.txt ({ROBOTS_URL}): " + ", ".join(f"{u} -> {'allowed' if v else 'DISALLOWED'}" for u, v in verdict.items()))
    if not all(verdict.values()):
        raise Blocked("robots.txt disallows a URL this script needs")
    return verdict


def parse_cards(elements):
    """List cards -> dicts. Each element is one card's html."""
    out = []
    for e in elements:
        soup = BeautifulSoup(e, "html.parser")
        div = soup.find("div", attrs={"data-id": True})
        a = soup.find("a", href=True)
        if div is None or a is None:
            continue
        cat = next((c.split("_", 1)[1] for c in div.get("class", []) if c.startswith("category_")), None)
        span = soup.select_one(".card-bottom .country span")
        lines = [x for x in (text_of(span) or "").split("\n") if x.strip()]
        out.append({
            "report_card_id": div["data-id"].strip(),
            "url": a["href"].strip(),
            "title": clean(a.get("title")) or text_of(soup.select_one(".title span")),
            "category_id": cat,
            "list_country": lines[0] if lines else None,
            "list_funding_text": " ".join(lines[1:]) if len(lines) > 1 else None,
            "list_snippet": text_of(soup.select_one(".report-card-element--snippet")),
        })
    return out


def crawl_list(cl, country=None):
    """Every page of one listing. The 'Page N of M' paginator is the terminator; an empty page is not the end."""
    cards, page, total, empty = [], 1, None, 0
    while True:
        params = {"report_page": page}
        if country:
            params["report_country"] = country
        d = cl.get(LIST_URL, params=params, want_json=True)
        if d is None:
            raise RuntimeError(f"list page {page} (country={country}) failed after retries")
        m = PAGE_OF_RE.search(d.get("paginator") or "")
        if m:
            total = int(m.group(2))
        got = parse_cards(d.get("elements") or [])
        if not got:
            empty += 1
            print(f"  list page {page} (country={country}) empty ({empty}/3)")
            if total is None and empty >= 3:
                break
        else:
            empty = 0
        cards.extend(got)
        if total is not None and page >= total:
            break
        if total is None and not got:
            break   # no paginator and no cards: an empty listing (a country filter with no programs)
        page += 1
    return cards, total


def parse_detail(content_html):
    soup = BeautifulSoup(content_html, "html.parser")
    rec = {"title_detail": text_of(soup.select_one(".slide-header--title"))}
    rec["funding_text"] = text_of(soup.select_one("h3.funded"))
    rec["aim"] = text_of(soup.select_one("p.lead"))
    labels = {}
    for dl in soup.find_all("dl"):
        for dt in dl.find_all("dt"):
            dd = dt.find_next_sibling("dd")
            k = text_of(dt)
            if k:
                v = text_of(dd)
                labels[k] = v if k not in labels else f"{labels[k]}\n{v}"
    sections = {}
    for slide in soup.select("[data-card-slide]"):
        for h4 in slide.find_all("h4"):
            k = text_of(h4)
            parts = []
            for sib in h4.find_next_siblings():
                if sib.name == "h4":
                    break
                if sib.name == "dl":
                    continue
                t = text_of(sib)
                if t:
                    parts.append(t)
            if k:
                key = k if k not in sections else f"{k} ({slide.get('data-card-slide')})"
                sections[key] = "\n".join(parts) or None
    rec["labels"] = labels
    rec["sections"] = sections
    return rec


def main():
    ap = argparse.ArgumentParser(description="Movember report cards to a local parquet (and optionally S3)")
    ap.add_argument("--output-dir", type=Path, default=Path("/tmp/movember_data"))
    ap.add_argument("--limit", type=int, default=None, help="fetch only the first N programs' pages (smoke)")
    ap.add_argument("--sleep", type=float, default=2.0, help="seconds between requests (at least 1.5)")
    ap.add_argument("--skip-country-lists", action="store_true", help="skip the per-country listings (smoke)")
    ap.add_argument("--upload", action="store_true", help="copy the parquet to S3 (Target above)")
    ap.add_argument("--with-text", action="store_true", help="keep Movember's program text, for its own S3 object")
    args = ap.parse_args()
    if args.sleep < 1.5:
        ap.error("--sleep must be at least 1.5")
    s3_uri = S3_URI.replace(".parquet", "_with_text.parquet") if args.with_text else S3_URI
    out = args.output_dir
    raw = out / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    cl = Client(args.sleep)
    try:
        robots = check_robots([LIST_URL + "?report_page=1", BASE + "report-cards/view/id/3446/x?ajax=true"])

        print("List: all countries")
        cards, total_pages = crawl_list(cl)
        by_id = {}
        for c in cards:
            by_id.setdefault(c["report_card_id"], c)
        print(f"List: {len(cards)} cards on {total_pages} pages, {len(by_id)} distinct ids")
        if total_pages and len(cards) < (total_pages - 1) * PER_PAGE + 1:
            raise RuntimeError(f"list short: {len(cards)} cards for {total_pages} pages")

        filt = {}
        if not args.skip_country_lists:
            for cc in COUNTRY_FILTERS:
                cc_cards, _ = crawl_list(cl, cc)
                for c in cc_cards:
                    filt.setdefault(c["report_card_id"], []).append(cc)
                    by_id.setdefault(c["report_card_id"], c)
                print(f"List {cc}: {len(cc_cards)} cards")
            missing = sorted(set(by_id) - set(filt), key=int)
            print(f"Country lists: {len(filt)} ids carry a country filter; {len(missing)} ids in no country list")

        ids = sorted(by_id, key=lambda x: -int(x))
        if args.limit:
            ids = ids[: args.limit]
        rows, fails, n = [], 0, len(ids)
        t0 = time.time()
        for i, rid in enumerate(ids, 1):
            c = by_id[rid]
            cp = raw / f"{rid}.json"
            if cp.exists():
                d = json.loads(cp.read_text(encoding="utf-8"))
            else:
                got = cl.get(c["url"], params={"ajax": "true"}, want_json=True)
                if not got or not got.get("content"):
                    fails += 1
                    print(f"  program {rid}: no content ({fails} in a row)")
                    if fails >= MAX_CONSECUTIVE_FAIL:
                        raise RuntimeError(f"{fails} programs in a row returned no content; stopping")
                    continue
                d = {"report_card_id": rid, "url": c["url"],
                     "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                     "content": got["content"]}
                cp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
            fails = 0
            det = parse_detail(d["content"])
            lab = det["labels"]
            cur, amt = parse_amount(det["funding_text"])
            rows.append({
                **c,
                "title": det["title_detail"] or c["title"],
                "category": CATEGORIES.get(c["category_id"] or ""),
                "filter_countries": "|".join(filt.get(rid, [])) or None,
                "funding_text": det["funding_text"],
                "currency": cur,
                "amount": amt,
                "aim": det["aim"],
                "about": det["sections"].get("About the project"),
                "country": lab.get("Country"),
                "co_funded": lab.get("Co-funded"),
                "implemented_by": lab.get("Implemented by"),
                "start_text": lab.get("Project start date"),
                "end_text": lab.get("Project end date") or lab.get("Project completion date"),
                "status": lab.get("Project Status") or lab.get("Project status"),
                "labels_json": json.dumps(lab, ensure_ascii=False),
                "sections_json": json.dumps(det["sections"], ensure_ascii=False),
                "content_html": d["content"],
                "fetched_at": d["fetched_at"],
            })
            if i % 25 == 0 or i == n:
                el = time.time() - t0
                eta = el / i * (n - i)
                print(f"[{int(el)//60:02d}:{int(el)%60:02d}] programs {i}/{n} ({100*i/n:.1f}%) - ETA {int(eta)//60}m")
    except Blocked as e:
        print(f"\nSTOPPED (blocked): {e}. Not working around it.")
        sys.exit(3)

    cols = COLS if args.with_text else [c for c in COLS if c not in TEXT_COLS]
    df = pd.DataFrame(rows, columns=cols).astype("string")
    if df["report_card_id"].duplicated().any():
        raise SystemExit("duplicate report_card_id in output")
    pq = out / f"{OUT_NAME}.parquet"
    df.to_parquet(pq, index=False)
    with open(out / f"{OUT_NAME}.jsonl", "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps({k: r.get(k) for k in cols}, ensure_ascii=False) + "\n")
    sha = hashlib.sha256(pq.read_bytes()).hexdigest()
    manifest = {
        "rows": len(df), "distinct_ids": int(df["report_card_id"].nunique()),
        "list_pages": total_pages, "listed_ids": len(by_id), "limit": args.limit,
        "parquet": str(pq), "parquet_sha256": sha,
        "fetch_started_utc": started.strftime("%Y-%m-%d %H:%M:%S"),
        "fetch_ended_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "with_text": args.with_text, "requests": cl.calls, "sleep_s": args.sleep, "user_agent": UA, "robots": ROBOTS_URL,
        "robots_verdict": robots, "s3_target": s3_uri,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(manifest, indent=2))
    if args.upload:
        subprocess.run(["aws", "s3", "cp", str(pq), s3_uri], check=True)
        print(f"uploaded {s3_uri}")
    else:
        print(f"\nNot uploaded. Upload line: aws s3 cp {pq} {s3_uri}  # sha256 {sha}")


if __name__ == "__main__":
    main()
