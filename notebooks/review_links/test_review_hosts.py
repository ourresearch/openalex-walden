"""python3 -m pytest notebooks/review_links/test_review_hosts.py: the rules of review_hosts.check on made-up answers."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import review_hosts as h


def fake(monkeypatch, findable=(), listed=None, ra=None, search=(), single=None, registered=()):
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
    monkeypatch.setattr(h.time, "sleep", lambda s: None)


def status(dois):
    return {d: s for d, (s, _) in h.check(dois).items()}


def test_datacite(monkeypatch):
    # b is left out of the list but answers alone; c is withdrawn; d moved to Crossref
    fake(monkeypatch, findable=["10.1/a", "10.1/b"], listed=["10.1/a"], ra={"10.1/d": {"RA": "Crossref"}, "10.1/c": {"RA": "DataCite"}})
    assert status(["10.1/a", "10.1/b", "10.1/c", "10.1/d"]) == {"10.1/a": "live", "10.1/b": "live", "10.1/c": "gone", "10.1/d": "moved"}


def test_datacite_lists_a_withdrawn_record_as_registered(monkeypatch):
    fake(monkeypatch, findable=["10.1/a"], registered=["10.1/b", "10.1/c"], ra={"10.1/b": {"RA": "DataCite"}, "10.1/c": {"RA": "Crossref"}})
    assert status(["10.1/a", "10.1/b", "10.1/c"]) == {"10.1/a": "live", "10.1/b": "gone", "10.1/c": "moved"}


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
    assert len(asked) == 3  # two DataCite lists, one Zenodo search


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

