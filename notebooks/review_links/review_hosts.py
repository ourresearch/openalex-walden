"""Is a published review still published? Asks DataCite, doi.org and Zenodo (oxjob #2481). No Spark here: RecheckReviews.py uses it.

check(dois, titles) -> {doi: (status, detail)}, status one of
  live     the DOI resolves to a published record
  moved    DataCite no longer has it because another agency registers it now (doi.org/ra): not a withdrawal
  gone     withdrawn, by its host's own word: Zenodo answers 410 for the record (#1657), or DataCite hides the DOI (a state other than
           `findable`, or 404 for it alone: the list leaves out some public ones, #1251) AND its page is a 404 or 410, says it
           was withdrawn, or the host's API says it isn't public. Hidden alone proves nothing: in Dec 2026 a repository and a
           journal had moved and let their DOIs lapse with every review still up.
  unknown  no clear answer: the caller changes nothing
A Zenodo umbrella (concept) DOI is live when any of its versions is.
The whole check has BUDGET_S: what isn't answered by then is unknown, and the answers there are get written. `first` (the AI reviews) are asked first.
"""
import html
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = {"User-Agent": "OpenAlex review recheck (https://openalex.org)", "Accept": "application/json"}
ZENODO = re.compile(r"^10\.5281/zenodo\.(\d+)$")
BUDGET_S = 90 * 60  # the job's task stops at 120 min with nothing written: 31 Dec 2026, when a host kept saying "wait"
STOP = float("inf")  # set by check()
PAGES_S = 1800  # the pages of hidden DOIs get half an hour together: slow servers must not hold up the run


def get(url, tries=4):
    """(status, body). 0 = no answer after the retries, or no time left. Follows redirects; waits as long as a 429 says (at most 2 min)."""
    for i in range(tries):
        if time.time() > STOP:
            break
        wait = 5 * (i + 1)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500:
                return e.code, e.read()
            after = e.headers.get("retry-after") or ""
            wait = min(120, int(after)) if after.isdigit() else wait  # it can also be a date
        except Exception:
            pass
        pause(wait)
    return 0, b""


def pause(seconds):
    time.sleep(max(0, min(seconds, STOP - time.time())))


def get_json(url):
    """The parsed body of a 200, else None (an error, or a page that isn't JSON)."""
    code, body = get(url)
    try:
        return json.loads(body) if code == 200 else None
    except ValueError:
        return None


def chunks(xs, n):
    return [xs[i:i + n] for i in range(0, len(xs), n)]


def quote(doi):
    return urllib.parse.quote(doi, safe="/")


def datacite_states(dois):
    """{doi: 'findable' | 'hidden' | 'unknown'}: the list endpoint 100 at a time, then one by one what it left out. A call that
    fails twice leaves its 100 unknown: asking them one by one while the host is down would take hours. Four calls at a time: a list
    call takes 5 to 12 s, alone or beside three others."""
    def listed(part):
        got = get_json("https://api.datacite.org/dois?" + urllib.parse.urlencode(
            {"ids": ",".join(part), "page[size]": 100, "fields[dois]": "doi,state"}))
        return {d: "unknown" for d in part} if got is None else {
            d["id"].lower(): "findable" if d["attributes"]["state"] == "findable" else "hidden" for d in got["data"]}

    def alone(doi):
        code, _ = get("https://api.datacite.org/dois/" + quote(doi))
        pause(0.5)
        return doi, {200: "findable", 404: "hidden"}.get(code, "unknown")

    out = {}
    with ThreadPoolExecutor(4) as ex:
        for got in ex.map(listed, chunks(dois, 100)):
            out.update(got)
        failed = [d for d in out if out[d] == "unknown"]
        out = {d: s for d, s in out.items() if s != "unknown"}
        for got in ex.map(listed, chunks(failed, 100)):  # a passing outage: once more
            out.update(got)
        for _ in range(2):  # the list leaves out public ones at random (5,488 one hour, 2,572 the next), and alone each takes over a second
            left = [d for d in dois if d not in out]
            for got in ex.map(listed, chunks(left, 100)):
                out.update({d: s for d, s in got.items() if s != "unknown"})
        left = [d for d in dois if d not in out]
        print(f"datacite: {len(out):,} listed, {len(left):,} to ask one by one", flush=True)
        out.update(ex.map(alone, left))
    return out


def agencies(dois):
    """{doi: the agency doi.org names, 'none' when it says the DOI does not exist, '' when it gives no clear answer}"""
    out = {}
    for part in chunks(dois, 20):
        for x in get_json("https://doi.org/ra/" + ",".join(quote(d) for d in part)) or []:
            out[x["DOI"].lower()] = x.get("RA") or ("none" if "not exist" in x.get("status", "") else "")
        pause(0.5)
    return out


# Hosts whose pages are closed to machines or drawn by scripts, but whose public API says whether a record is public:
# the landing URL, the API call, the codes that mean it is not (OSF: 401 = made private).
HOST_API = [
    (re.compile(r"figshare\.com/articles/(?:[^/]+/)*?(\d+)(?:/\d+)?/?$"), "https://api.figshare.com/v2/articles/{}", (404, 410)),
    (re.compile(r"//osf\.io/(?:preprints/\w+/)?([a-z0-9]{5})(?:_v\d+)?/?$"), "https://api.osf.io/v2/guids/{}/", (401, 404, 410)),
]
NOTICE = re.compile(r"\bthis (item|record|work|article|review|preprint|publication|dataset|document|resource) (has been|was|is|has) (now )?(been )?"
                    r"(withdrawn|removed|deleted|retracted|deaccessioned|no longer available)\b", re.I)


def visible(page_html):
    return re.sub(r"<[^>]+>", " ", re.sub(r"<(script|style)\b.*?</\1\s*>|<!--.*?-->", " ", page_html, flags=re.S | re.I))


def plain(text):
    return re.sub(r"\W+", " ", html.unescape(re.sub(r"<[^>]+>", " ", text))).strip().lower()


def page(doi):
    """(status, url, html) of the page the DOI leads to; status 0 = no answer. Two tries: only DOIs that DataCite hides are asked."""
    code, url = 0, ""
    for _ in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request("https://doi.org/" + quote(doi), headers={**UA, "Accept": "text/html"}), timeout=30) as r:
                return r.status, r.url, r.read(3_000_000).decode(r.headers.get_content_charset() or "utf-8", "replace")
        except urllib.error.HTTPError as e:
            code, url = e.code, e.url or ""
            if code != 429 and code < 500:
                break
        except Exception:
            code = 0
        time.sleep(5)
    return code, url, ""


def hidden_state(doi, title, stop=float("inf")):
    """What the host of a DOI that DataCite hides says: see the module's note on `gone`. Not asked after the time `stop`."""
    if time.time() > stop:
        return "unknown", "hidden at datacite, no time left to open its page"
    code, url, text = page(doi)
    for landing, api, private in HOST_API:
        m = landing.search(url)
        if m:
            c = get(api.format(m.group(1)), tries=2)[0]
            return (("live", "hidden at datacite, still public at its host") if c == 200 else ("gone", f"its host's API: {c}") if c in private else
                    ("unknown", f"hidden at datacite, its host's API: {c}"))
    if code in (404, 410):
        return "gone", f"hidden at datacite, its page: {code}"
    seen = visible(text)
    if code == 200 and NOTICE.search(re.sub(r"\s+", " ", seen)):
        return "gone", "hidden at datacite, its page says it was withdrawn"
    title = plain(title or "")[:60].strip()
    if code == 200 and len(title) >= 12 and title in plain(seen) + " " + plain(" ".join(re.findall(r'content="([^"]*)"', text))):
        return "live", "hidden at datacite, still on its page"
    return "unknown", f"hidden at datacite, its page doesn't say: {code}"


def zenodo_states(numbers):
    """{record number: ('live' | 'gone' | 'unknown', detail)}. Search first (25 records a call, 30 calls a minute: two at a time, each
    taking at least 4.2 s); it leaves out some live records (#1657), so every number it didn't return is asked alone: 200 live, 410 withdrawn, with Zenodo's own reason. A search
    that fails leaves its 25 unknown."""
    def search(part):
        t = time.time()
        q = urllib.parse.urlencode({"q": "recid:(" + " OR ".join(part) + ")", "size": 25, "all_versions": "true"})
        got = get_json("https://zenodo.org/api/records?" + q)
        pause(4.2 - (time.time() - t))
        return part, got

    out = {}
    with ThreadPoolExecutor(2) as ex:
        for part, got in ex.map(search, chunks(numbers, 25)):
            if got is None:
                out.update({n: ("unknown", "zenodo search failed") for n in part if n not in out})
            for h in got["hits"]["hits"] if got else []:
                out[str(h["id"])] = ("live", "zenodo search")
                out[str(h.get("conceptrecid"))] = ("live", "a version is published")
    left = [n for n in numbers if n not in out]
    print(f"zenodo: {len(numbers) - len(left):,} found by search, {len(left):,} to ask one by one", flush=True)
    for n in left:
        code, body = get("https://zenodo.org/api/records/" + n)
        detail = f"zenodo {code}"
        if code == 410:
            try:
                t = json.loads(body).get("tombstone") or {}
                detail += ": " + "; ".join(str(x) for x in [(t.get("removal_reason") or {}).get("id"), t.get("note"), t.get("removal_date")] if x)
            except ValueError:
                pass
        out[n] = ({200: "live", 410: "gone"}.get(code, "unknown"), detail[:300])
        pause(1.1)
    return out


def check(dois, titles=None, first=()):
    global STOP
    start = time.time()
    STOP = start + BUDGET_S
    dois = sorted(set(dois), key=lambda d: (d not in first, d))

    def minutes(what):
        print(f"{(time.time() - start) / 60:.0f} min: {what}", flush=True)

    def open_pages(left):
        stop = min(STOP, time.time() + PAGES_S)
        with ThreadPoolExecutor(4) as ex:
            return dict(zip(left, ex.map(lambda d: hidden_state(d, (titles or {}).get(d), stop), left)))

    with ThreadPoolExecutor(1) as ex:  # Zenodo beside the others
        zen = ex.submit(zenodo_states, [ZENODO.match(d).group(1) for d in dois if ZENODO.match(d)])
        dc = datacite_states(dois)
        minutes("datacite asked")
        ra = agencies([d for d in dois if dc[d] == "hidden"])
        hidden = [d for d in dois if ra.get(d) in ("DataCite", "none")]
        pages = open_pages([d for d in hidden if not ZENODO.match(d)])
        minutes(f"{len(pages):,} pages of hidden DOIs opened")
        zen = zen.result()
        minutes("zenodo asked")
    pages.update(open_pages([d for d in hidden if ZENODO.match(d) and zen[ZENODO.match(d).group(1)][0] == "unknown"]))
    if time.time() > STOP:
        minutes("out of time: what wasn't answered stays as it was")
    out = {}
    for d in dois:
        m = ZENODO.match(d)
        z = zen[m.group(1)] if m else None
        if z and z[0] != "unknown":
            out[d] = z  # the host's own word wins
        elif dc[d] == "unknown":
            out[d] = ("unknown", "datacite gave no clear answer")
        elif dc[d] == "hidden":
            a = ra.get(d, "")
            out[d] = (pages[d] if a in ("DataCite", "none") else
                      ("moved", "now registered by " + a) if a else ("unknown", "not published at datacite, doi.org gave no answer"))
        elif z:
            out[d] = ("unknown", z[1])
        else:
            out[d] = ("live", "datacite findable")
    return out
