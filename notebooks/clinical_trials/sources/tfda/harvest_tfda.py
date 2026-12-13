"""Harvest Taiwan's drug clinical trials from the Taiwan Food and Drug Administration's open-data file (oxjob #3265).

The only source is dataset 177198 on Taiwan's government open-data platform (https://data.gov.tw/dataset/177198), one
zipped CSV that the agency rebuilds every month. The agency's trial registry website is never read: its terms forbid
republishing what it shows, while the open-data file is under the Open Government Data License, version 1.0
(https://data.gov.tw/license), which allows any use with attribution.

What a row is: one saved version of one trial application. Every save adds a row with a new update date, so 19,606 rows
(file of 27 Nov 2026) hold about 5,750 trials. Rows are not sites, and the file's row order means nothing.

One record per trial, and its number:
- The number is the agency's own receipt number (TFDA收文號), given when the application arrives and kept by every
  later version of it.
- The sponsor's protocol code is not the number: it is typed by hand, changes form between versions, and can be a
  placeholder ("NA", "未列編號": no number listed).
- Two receipts holding the same protocol code and the same applicant or title are one trial filed twice: one record
  under the older receipt, so the number never moves when a trial is filed again. The same title under two codes is NOT
  one trial: companies run sister trials under one title.
- A receipt typed onto another trial's rows (different code, start date and title) stays with the trial that holds more
  rows; the stray rows are left out.
- A row without a receipt number is usually a draft that gets one later. It is left out until then, because a record
  under any other number would have to change its number. `LEFT_OUT` counts everything left out, for the run's log.

What is stored: every version's reviewed short fields (KEEP). The four long texts (purpose, outcome measures, inclusion
and exclusion criteria) are never served, so they are dropped as the file is read. Email addresses and phone numbers
typed into the kept text are cut, and a title that is only "NA", a dash or a protocol code is emptied. A column nobody has reviewed is dropped and counted in DROPPED_UNKNOWN; a kept column
that disappears stops the run, because every record would silently lose that value.

The server often closes the connection before the file is complete, so a download counts only when the zip's own
directory and checksum are intact.
"""
import collections
import csv
import datetime as dt
import html
import io
import json
import os
import re
import tempfile
import time
import unicodedata
import zipfile

import requests

URL = "https://data.fda.gov.tw/data/opendata/export/205/csv"
ABOUT = "https://data.gov.tw/api/v2/rest/dataset/177198"    # the open-data platform's description of the dataset
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
RIGHTS = "ogdl-tw-1.0"
TRIES = 8
PAUSE = 30             # seconds before the second try, doubling up to MAX_PAUSE
MAX_PAUSE = 600
MIN_ROWS = 15_000      # 19,606 rows on 27 Nov 2026 and rows are only added: far fewer means a broken export

RECEIPT, CODE, TITLE, APPLICANT = "TFDA收文號", "臨床試驗計畫書編號", "臨床試驗計畫中文名稱", "臨床試驗申請者"
START, END, UPDATED = "試驗預計執行期間起", "試驗預計執行期間迄", "資料更新時間"
PHASE, SCALE = "臨床試驗期別", "本臨床試驗規模"
N_GLOBAL, N_TAIWAN, INDICATION = "全球預計受試者人數", "台灣預計受試者人數", "適應症中文"
KEEP = (RECEIPT, CODE, TITLE, APPLICANT, PHASE, SCALE, START, END, N_GLOBAL, N_TAIWAN, INDICATION, UPDATED)
TYPED = (TITLE, APPLICANT, N_GLOBAL, N_TAIWAN, INDICATION)    # free text: may hold contact details
LONG_TEXT = {"試驗目的", "主要評估指標", "納入條件", "排除條件"}       # reviewed, never served
TESTS = {"1129007566", "1139005465"}    # the file's own test entries ("TEST", "it's you")

RECEIPT_NUMBER = re.compile(r"\d{6,11}")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")
PHONE = re.compile(r"(?<![\w-])(?:\+?886[- ]?|0)(?:9\d{2}[- ]?\d{3}[- ]?\d{3}|\d{1,2}[- ]\d{3,4}[- ]?\d{4})(?![\w-])"
                   r"|\(0\d{1,2}\) ?\d{3,4}[- ]?\d{4}(?![\w-])")
NO_TITLE = re.compile(r"(?i)\W*|n\.?/?a\.?|none|nil|unknown|test|無|未定|[a-z0-9][\w./-]*\d[\w./-]*")   # or a bare code
DROPPED_UNKNOWN = collections.Counter()
LEFT_OUT = collections.Counter()


def expected(log=print):
    """None: neither the file nor the dataset's page says how many trials or rows it holds. The zip's checksum and
    MIN_ROWS stand in for a count."""
    log("the registry states no record count")
    return None


def released(log=print):
    """When the agency last rebuilt the file ("2026-11-27 10:09:10", Taiwan time). It moves about once a month, so a
    scheduled run can compare it with its last load and skip a large download from a server that often fails."""
    r = requests.get(ABOUT, headers={"User-Agent": UA}, timeout=60)
    r.raise_for_status()
    when = r.json()["result"]["modifiedDate"]
    log(f"file released {when}")
    return when


def complete(path):
    """Is the zip whole: its directory present and every byte matching its checksum?"""
    try:
        with zipfile.ZipFile(path) as z:
            return len(z.namelist()) == 1 and z.testzip() is None
    except zipfile.BadZipFile:
        return False


def download(path, log=print, tries=TRIES, pause=PAUSE):
    """The zipped CSV at `path`, whole, or an error. One request at a time."""
    for i in range(tries):
        if i:
            time.sleep(min(pause * 2 ** (i - 1), MAX_PAUSE))
        n, t0 = 0, time.time()
        try:
            with requests.get(URL, headers={"User-Agent": UA}, stream=True, timeout=(30, 120)) as r:
                r.raise_for_status()
                with open(path, "wb") as f:
                    for chunk in r.iter_content(1 << 18):
                        f.write(chunk)
                        n += len(chunk)
            if complete(path):
                log(f"downloaded {n:,} bytes in {time.time() - t0:.0f} s (try {i + 1})")
                return path
            why = "the zip is cut short"
        except (requests.RequestException, OSError) as e:
            why = str(e)[:200]
        log(f"  try {i + 1} of {tries}: {n:,} bytes in {time.time() - t0:.0f} s, then {why}")
    raise RuntimeError(f"{URL}: no complete file in {tries} tries")


def text(s):
    """A value with HTML entities decoded, compatibility characters in their normal form, and the characters that carry
    nothing (private-use symbols, the replacement mark) gone. Line breaks stay: they part the items of a list."""
    s = unicodedata.normalize("NFC", html.unescape(html.unescape(s or ""))).replace("\r\n", "\n").replace("\r", "\n")
    s = "".join(c for c in s if c == "\n" or unicodedata.category(c) not in ("Co", "Cc", "Cf", "Cn") and c != "�")
    return "\n".join(re.sub(r"[^\S\n]+", " ", x).strip() for x in s.split("\n")).strip()


def clean(row):
    """One CSV row (a dict) cut to the reviewed columns, contact details removed. Unknown columns are counted."""
    for k in row:
        if k not in KEEP and k not in LONG_TEXT:
            DROPPED_UNKNOWN[k] += 1
    out = {k: text(row.get(k)) for k in KEEP}
    for k in TYPED:
        out[k] = text(PHONE.sub("", EMAIL.sub("", out[k])))
    if NO_TITLE.fullmatch(out[TITLE]):
        out[TITLE] = ""
    return out


def read(path):
    """Cleaned rows of the zipped CSV, streamed."""
    csv.field_size_limit(1 << 27)
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as f:
        rows = csv.reader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))
        head = next(rows)
        gone = [k for k in KEEP if k not in head]
        if gone:
            raise RuntimeError(f"the file no longer has the columns {gone}; it has {head}")
        for n, r in enumerate(rows, 2):
            if len(r) != len(head):
                raise RuntimeError(f"row {n} has {len(r)} values for {len(head)} columns")
            yield clean(dict(zip(head, r)))


def fold(s):
    """A code or title compared without case, width, spaces or punctuation."""
    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", s or "")).upper()


def one_trial(rows):
    """Rows of one receipt parted into (the trial's rows, stray rows of other trials). Rows belong together when their
    code, start date or title agree, directly or through another row; the part with more rows holds the receipt."""
    parts = []
    for r in rows:
        keys = {(k, v) for k, v in ((CODE, fold(r[CODE])), (START, r[START]), (TITLE, fold(r[TITLE]))) if v}
        same = [p for p in parts if p[0] & keys]
        parts = [p for p in parts if not p[0] & keys]
        parts.append((keys.union(*(p[0] for p in same)), sum((p[1] for p in same), []) + [r]))
    parts.sort(key=lambda p: (-len(p[1]), min(r[CODE] for r in p[1])))
    return parts[0][1], [r for p in parts[1:] for r in p[1]]


def older(receipt):
    """Sort key: older receipts first (7 digits before the year 100 of Taiwan's calendar, 2011; 10 digits since)."""
    return len(receipt), receipt


def trials(rows):
    """{receipt number: [its rows]}, one entry per trial."""
    held, stray = collections.defaultdict(list), []
    for r in rows:
        if RECEIPT_NUMBER.fullmatch(r[RECEIPT]):
            held[r[RECEIPT]].append(r)
        else:
            stray.append(r)
    for n in list(held):
        held[n], off = one_trial(held[n])
        stray += off
    # the same code and the same applicant or title on two receipts: one trial
    owner = {}
    for n in sorted(held, key=older):
        keys = {(fold(r[CODE]), k, fold(r[k])) for r in held[n] for k in (APPLICANT, TITLE)
                if re.search(r"\d", r[CODE]) and len(fold(r[CODE])) >= 6 and fold(r[k])}
        first = min((owner[k] for k in keys if k in owner), key=older, default=n)
        if first != n:
            held[first] += held.pop(n)
        for k in keys:
            owner.setdefault(k, first)
    codes = {fold(r[CODE]) for rs in held.values() for r in rs}
    for r in stray:
        LEFT_OUT["rows without a usable receipt number: "
                 + ("the trial is held through other rows" if fold(r[CODE]) in codes else
                    "an empty draft" if not r[TITLE] else "a trial we don't hold")] += 1
    return held


def record(number, rows):
    """The bronze row of one trial: every distinct version, oldest first, in an order the file's own doesn't change."""
    versions = sorted({json.dumps(r, ensure_ascii=False, sort_keys=True) for r in rows})
    versions = sorted((json.loads(v) for v in versions), key=lambda r: r[UPDATED])
    last = max((r[UPDATED] for r in versions), default="")
    return {"registration_number": number, "raw_format": "json",
            "raw": json.dumps({RECEIPT: number, "versions": versions}, ensure_ascii=False),
            "registry_last_updated": dt.datetime.strptime(last, "%Y/%m/%d") if last else None,
            "registry_version": None, "rights": RIGHTS}


def harvest(log=print, path=None):
    """Yield one bronze row per trial. `path`: a zip already downloaded (tests, a re-run)."""
    LEFT_OUT.clear()
    DROPPED_UNKNOWN.clear()
    with tempfile.TemporaryDirectory() as tmp:
        rows = list(read(path or download(os.path.join(tmp, "tfda.zip"), log)))   # about 20 MB: short fields only
    if path is None and len(rows) < MIN_ROWS:
        raise RuntimeError(f"{len(rows):,} rows; at least {MIN_ROWS:,} expected")
    held = trials(rows)
    log(f"{len(rows):,} rows hold {len(held):,} trials with a receipt number")
    n = 0
    for number in sorted(held, key=older):
        if number in TESTS:
            LEFT_OUT["trials: the registry's own test entries"] += 1
        elif not any(r[TITLE] for r in held[number]):
            LEFT_OUT["trials: no title in any version"] += 1
        else:
            n += 1
            yield record(number, held[number])
    log(f"{n:,} records; left out: {dict(LEFT_OUT)}; unreviewed columns dropped: {dict(DROPPED_UNKNOWN)}")
