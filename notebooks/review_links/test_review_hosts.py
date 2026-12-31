"""python3 -m pytest notebooks/review_links/test_review_hosts.py: the rules of review_hosts.check on made-up answers."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import review_hosts as h


def fake(monkeypatch, findable=(), listed=None, ra=None, search=(), single=None, registered=(), pages=None):
    listed, ra, single = findable if listed is None else listed, ra or {}, single or {}

    def get(url, tries=4):
        if url.startswith("https://api.datacite.org/dois?"):
            return 200, json.dumps({"data": [{"id": d, "attributes": {"state": "registered" if d in registered else "findable"}}
                                             for d in [*listed, *registered]]}).encode()
        if url.startswith("https://api.datacite.org/dois/"):
            return (200 if url[len("https://api.datacite.org/dois/"):] in findable else 404), b"{}"
        if url.startswith("https://doi.org/ra/"):
            return 200, json.dumps([{"DOI": d, **ra.get(d, {"status": "DOI does not exist"})} for d in url[len("https://doi.org/ra/"):].split(",")]).encode()
        if url.startswith("https://zenodo.org/api/records?"):
            return 200, json.dumps({"hits": {"hits": [{"id": i, "conceptrecid": c} for i, c in search]}}).encode()
        if url.startswith("https://zenodo.org/api/records/"):
            return single.get(url.rsplit("/", 1)[1], (0, b""))
        raise AssertionError(url)
    monkeypatch.setattr(h, "get", get)
    monkeypatch.setattr(h, "page", lambda doi: (pages or {}).get(doi, (404, "", "")))
    monkeypatch.setattr(h.time, "sleep", lambda s: None)


def status(dois, titles=None):
    return {d: s for d, (s, _) in h.check(dois, titles).items()}


def test_datacite(monkeypatch):
    # b is left out of the list but answers alone; c is withdrawn; d moved to Crossref
    fake(monkeypatch, findable=["10.1/a", "10.1/b"], listed=["10.1/a"], ra={"10.1/d": {"RA": "Crossref"}, "10.1/c": {"RA": "DataCite"}})
    assert status(["10.1/a", "10.1/b", "10.1/c", "10.1/d"]) == {"10.1/a": "live", "10.1/b": "live", "10.1/c": "gone", "10.1/d": "moved"}


def test_datacite_lists_a_withdrawn_record_as_registered(monkeypatch):
    fake(monkeypatch, findable=["10.1/a"], registered=["10.1/b", "10.1/c"], ra={"10.1/b": {"RA": "DataCite"}, "10.1/c": {"RA": "Crossref"}})
    assert status(["10.1/a", "10.1/b", "10.1/c"]) == {"10.1/a": "live", "10.1/b": "gone", "10.1/c": "moved"}


def test_a_hidden_doi_is_followed_to_its_page(monkeypatch):
    t = "Recensione di: Simone Giusti, <i>Insegnare</i> con la letteratura"
    up = "<title>x</title><h1>Recensione di: Simone Giusti,\n Insegnare con la letteratura</h1><p>The paper it cites was retracted.</p>"
    u = "https://repository.org/1"
    pages = {"up": (200, u, up + "<script>'this item has been withdrawn'</script>"), "404": (404, u, ""), "down": (504, u, ""), "silent": (0, "", ""),
             "moved": (200, u, "<h1>We moved</h1>"), "notice": (200, u, up + "<p>This item has been <b>withdrawn</b>.</p>"), "wall": (403, u, ""),
             "short": (200, u, "<h1>Review</h1>"), "meta": (200, u, '<meta name="citation_title" content="Recensione di: Simone Giusti, Insegnare con la letteratura">'),
             "fig": (202, "https://figshare.com/articles/journal_contribution/A_2020_/28120355/1", ""), "figup": (202, "https://figshare.com/articles/x/A/11", ""),
             "osf": (200, "https://osf.io/kdwqn/", ""), "osfup": (200, "https://osf.io/xmtqc", "")}
    pages = {"10.1/" + k: v for k, v in pages.items()}
    api = {"https://api.figshare.com/v2/articles/28120355": 404, "https://api.figshare.com/v2/articles/11": 200,
           "https://api.osf.io/v2/guids/kdwqn/": 401, "https://api.osf.io/v2/guids/xmtqc/": 200}
    fake(monkeypatch, ra={d: {"RA": "DataCite"} for d in pages}, pages=pages)
    hosts = h.get
    monkeypatch.setattr(h, "get", lambda url, tries=4: (api[url], b"") if url in api else hosts(url, tries))
    got = status(list(pages), {**{d: t for d in pages}, "10.1/short": "Review"})
    assert {d[5:]: s for d, s in got.items()} == {
        "up": "live", "404": "gone", "down": "unknown", "silent": "unknown", "moved": "unknown", "notice": "gone", "wall": "unknown",
        "short": "unknown", "meta": "live", "fig": "gone", "figup": "live", "osf": "gone", "osfup": "live"}


def test_zenodo(monkeypatch):
    z = "10.5281/zenodo."
    tomb = json.dumps({"tombstone": {"removal_reason": {"id": "retracted"}, "note": "", "removal_date": "2026-12-01"}}).encode()
    # 2 is a version of umbrella 1; 3 is withdrawn though DataCite still lists it; 4 gives no answer; 5 search missed, but it is live
    fake(monkeypatch, findable=[z + n for n in "12345"], search=[(2, "1")], single={"3": (410, tomb), "5": (200, b"{}")})
    r = h.check([z + n for n in "12345"])
    assert {d[-1]: s for d, (s, _) in r.items()} == {"1": "live", "2": "live", "3": "gone", "4": "unknown", "5": "live"}
    assert "retracted" in r[z + "3"][1]


def test_zenodo_live_beats_datacite_404(monkeypatch):
    fake(monkeypatch, search=[(7, "6")])
    assert status(["10.5281/zenodo.7"]) == {"10.5281/zenodo.7": "live"}


def test_a_failed_batch_is_not_asked_one_by_one(monkeypatch):
    asked = []
    monkeypatch.setattr(h, "get", lambda url, tries=4: asked.append(url) or (200, b"<html>down for maintenance"))
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    assert set(status([f"10.1/{i}" for i in range(100)] + ["10.5281/zenodo.1"]).values()) == {"unknown"}
    assert len(asked) == 5  # two DataCite lists, each asked twice, and one Zenodo search


def test_a_passing_outage_is_asked_again(monkeypatch):
    fake(monkeypatch, findable=["10.1/a", "10.1/b"], listed=["10.1/a"])  # b is left out of the second list, but answers alone
    up, calls = h.get, []

    def flaky(url, tries=4):
        calls.append(url)
        return (0, b"") if len(calls) == 1 else up(url)
    monkeypatch.setattr(h, "get", flaky)
    assert status(["10.1/a", "10.1/b"]) == {"10.1/a": "live", "10.1/b": "live"}


def test_retry_after_can_be_a_date(monkeypatch):
    waits = []

    def refuse(req, timeout):
        raise h.urllib.error.HTTPError(req.full_url, 429, "slow down", {"retry-after": "Wed, 30 Dec 2026 01:00:00 GMT"}, None)
    monkeypatch.setattr(h.urllib.request, "urlopen", refuse)
    monkeypatch.setattr(h.time, "sleep", waits.append)
    assert h.get("https://api.datacite.org/x") == (0, b"") and waits == [5, 10, 15, 20]


def test_no_answer_is_never_gone(monkeypatch):
    monkeypatch.setattr(h, "get", lambda *a, **k: (0, b""))
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    assert set(status(["10.1/a", "10.5281/zenodo.1"]).values()) == {"unknown"}


def test_out_of_time_keeps_the_answers_there_are_and_the_first_are_asked_first(monkeypatch):
    # a host that says "wait two minutes" every time: 31 Dec 2026, two hours and nothing written
    clock, asked = [0.0], []
    single = {str(n): (410, b"{}") for n in range(1, 200)}
    fake(monkeypatch, findable=[], single=single)
    up = h.get

    def slow(url, tries=4):
        if "/api/records/" in url:
            if h.time.time() > h.STOP:
                return 0, b""
            clock[0] += 120
            asked.append(url.rsplit("/", 1)[1])
        return up(url)
    monkeypatch.setattr(h, "get", slow)
    monkeypatch.setattr(h.time, "time", lambda: clock[0])
    got = status([f"10.5281/zenodo.{n}" for n in range(1, 200)])
    assert 0 < len(asked) < 60 and clock[0] < h.BUDGET_S + 200
    assert sum(s == "gone" for s in got.values()) >= len(asked)
    asked.clear()
    clock[0] = 0.0
    h.check([f"10.5281/zenodo.{n}" for n in range(1, 200)], first={"10.5281/zenodo.199"})
    assert asked[0] == "199"


def test_get_stops_when_time_is_up(monkeypatch):
    monkeypatch.setattr(h, "STOP", 0)
    monkeypatch.setattr(h.urllib.request, "urlopen", lambda *a, **k: 1 / 0)
    assert h.get("https://api.datacite.org/x") == (0, b"")
