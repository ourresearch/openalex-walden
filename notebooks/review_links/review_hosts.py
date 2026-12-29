"""Is a published review still published? Asks DataCite, doi.org and Zenodo (oxjob #2481). No Spark here: RecheckReviews.py uses it.

check(dois) -> {doi: (status, detail)}, status one of
  live     the DOI resolves to a published record
  moved    DataCite no longer has it because another agency registers it now (doi.org/ra): not a withdrawal
  gone     withdrawn: DataCite lists the DOI in a state other than `findable`, or answers 404 for it alone (the list leaves out some
           public ones, #1251), or Zenodo answers 410 for the record while DataCite still calls it findable (#1657)
  unknown  no clear answer: the caller changes nothing
A Zenodo umbrella (concept) DOI is live when any of its versions is.
"""
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = {"User-Agent": "OpenAlex review recheck (https://openalex.org)", "Accept": "application/json"}
ZENODO = re.compile(r"^10\.5281/zenodo\.(\d+)$")


def get(url, tries=4):
    """(status, body). 0 = no answer after the retries. Follows redirects; waits as long as a 429 says (at most 2 min)."""
    for i in range(tries):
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
        time.sleep(wait)
    return 0, b""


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
    fails leaves its 100 unknown: asking them one by one while the host is down would take hours. Four calls at a time: a list
    call takes 5 to 12 s, alone or beside three others."""
    def listed(part):
        got = get_json("https://api.datacite.org/dois?" + urllib.parse.urlencode(
            {"ids": ",".join(part), "page[size]": 100, "fields[dois]": "doi,state"}))
        return {d: "unknown" for d in part} if got is None else {
            d["id"].lower(): "findable" if d["attributes"]["state"] == "findable" else "hidden" for d in got["data"]}

    def alone(doi):
        code, _ = get("https://api.datacite.org/dois/" + quote(doi))
        time.sleep(0.5)
        return doi, {200: "findable", 404: "hidden"}.get(code, "unknown")

    out = {}
    with ThreadPoolExecutor(4) as ex:
        for got in ex.map(listed, chunks(dois, 100)):
            out.update(got)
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
        time.sleep(0.5)
    return out


def zenodo_states(numbers):
    """{record number: ('live' | 'gone' | 'unknown', detail)}. Search first (25 records a call, 30 calls a minute: two at a time, each
    taking at least 4.2 s); it leaves out some live records (#1657), so every number it didn't return is asked alone: 200 live, 410 withdrawn, with Zenodo's own reason. A search
    that fails leaves its 25 unknown."""
    def search(part):
        t = time.time()
        q = urllib.parse.urlencode({"q": "recid:(" + " OR ".join(part) + ")", "size": 25, "all_versions": "true"})
        got = get_json("https://zenodo.org/api/records?" + q)
        time.sleep(max(0, 4.2 - (time.time() - t)))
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
        time.sleep(1.1)
    return out


def check(dois):
    dois = sorted(set(dois))
    with ThreadPoolExecutor(2) as ex:  # two hosts, side by side
        zen = ex.submit(zenodo_states, [ZENODO.match(d).group(1) for d in dois if ZENODO.match(d)])
        dc = datacite_states(dois)
        zen = zen.result()
    ra = agencies([d for d in dois if dc[d] == "hidden"])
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
            out[d] = (("gone", "datacite no longer publishes it") if a in ("DataCite", "none") else
                      ("moved", "now registered by " + a) if a else ("unknown", "not published at datacite, doi.org gave no answer"))
        elif z:
            out[d] = ("unknown", z[1])
        else:
            out[d] = ("live", "datacite findable")
    return out
