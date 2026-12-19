"""The daily proposal matcher (oxjob #2933): new Open Grants records linked to their award with no person in the loop."""
import contextlib
import datetime
import http.server
import json
import socket
import ssl
import threading
import urllib.error
from types import SimpleNamespace as Row

import pytest
import yaml

from test_award_relations import ROOT
from test_proposal_review import ledger_dir, tarball
import proposal_links as pl
import proposal_review as pr

REPO = ROOT.parents[2]
NOW = datetime.datetime(2026, 12, 19, 22, 30)
ASK, ANSWERED = pl.ask, pl.answered                       # the real ones (the `day` fixture stands in for both)


def rec(**kw):
    return {"title": "Pollinator networks in alpine meadows", "author": "Ann Lee", "year": 2016, "funder": "NSF",
            "status": "funded", "link": "https://figshare.com/a.pdf", "link_name": "Proposal", **kw}


# ---------- the rules before the model ----------

@pytest.mark.parametrize("kw,why", [
    (dict(status="not funded"), "not funded"),
    (dict(program="NSF GRFP"), "personal fellowship (Kyle's plan: never linked)"),
    (dict(title="Graduate Research Fellowship proposal"), "personal fellowship (Kyle's plan: never linked)"),
    (dict(link=None), "no proposal link"),
    (dict(link="https://nih.gov/K01-Lee-Summary-Statement.pdf", link_name="Summary Statement"), "no proposal link"),
    (dict(link=["https://x.org/Summary-Statement.pdf", "https://x.org/Application.pdf"], link_name=["Proposal", "Summary Statement"]),
     "no proposal link"),                                                     # labels swapped in OGrants (rebeiro_peter_2017): no guess
    (dict(link="ftp://x.org/a.pdf"), "no proposal link"),
])
def test_rules_stop_a_record_before_the_model(kw, why):
    assert pl.rule("lee_ann_2016", rec(**kw), set(), url_public=lambda u: True)[0] == why


def test_a_private_or_served_document_stops_and_a_good_one_goes_on():
    assert pl.rule("s", rec(), set(), url_public=lambda u: False) == ("not a public URL", "https://figshare.com/a.pdf")
    assert pl.rule("s", rec(), {"https://figshare.com/a.pdf"}, url_public=lambda u: True)[0] == "document already served"
    assert pl.rule("s", rec(link="https://figshare.com/a.pdf#.Y8"), set(), url_public=lambda u: True) == (None, "https://figshare.com/a.pdf")
    assert pl.rule("s", None, set())[0] == "no front matter"


def test_public_url_refuses_addresses_local_names_and_private_dns(monkeypatch):
    for u in ("http://127.0.0.1/a", "http://[::1]/a", "http://10.0.0.5/a", "http://localhost/a", "https://db.internal/a",
              "https://printer.local/a", "https://nas.lan/a", "file:///etc/passwd", "ftp://figshare.com/a", "https:///a"):
        assert not pl.public_url(u), u
    answers = {"figshare.com": ["151.101.1.1"], "evil.example": ["93.184.216.34", "169.254.169.254"], "rebind.example": ["10.1.2.3"]}
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, port: [(0, 0, 0, "", (a, 0)) for a in answers[host]])
    assert pl.public_url("https://figshare.com/a.pdf")
    assert pl.public_url("https://evil.example/a") is False and pl.public_url("https://rebind.example/a") is False


def test_a_host_name_that_does_not_resolve_is_tried_tomorrow_not_ruled(monkeypatch):
    def lookup(host, port):
        raise socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")
    monkeypatch.setattr(socket, "getaddrinfo", lookup)
    assert pl.public_url("https://figshare.com/a.pdf") is None                  # not known: no rule row
    assert pl.public_url("http://10.0.0.5/a") is False                          # an address is refused before any lookup
    assert pl.rule("s", rec(), set()) == (pl.NO_DNS, "https://figshare.com/a.pdf")
    assert not pl.public_url("https://figshare.com/a.pdf")                      # a redirect there is still not followed


@pytest.fixture
def server():
    """A loopback server: /ok answers, /nohead refuses HEAD, /gone is 404, /hop redirects to a loopback address."""
    class H(http.server.BaseHTTPRequestHandler):
        def answer(self, head):
            if self.path == "/nohead" and head:
                return self.send_error(405)
            if self.path == "/gone":
                return self.send_error(404)
            if self.path == "/hop":
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/ok")
                return self.end_headers()
            self.send_response(206 if self.headers.get("Range") else 200)
            self.end_headers()

        def do_HEAD(self):
            self.answer(True)

        def do_GET(self):
            self.answer(False)

        def log_message(self, *a):
            pass
    s = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{s.server_port}"
    s.shutdown()


def test_the_link_check_reads_status_only_and_never_follows_a_redirect_inward(server):
    assert pl.link_answers(server + "/ok", timeout=5)
    assert pl.link_answers(server + "/nohead", timeout=5)                 # HEAD refused: a 1-byte GET answers
    assert not pl.link_answers(server + "/gone", timeout=5)
    assert not pl.link_answers(server + "/hop", timeout=5)                # the hop's target is not public
    assert not pl.link_answers("http://127.0.0.1:9/nothing", timeout=2)


def test_only_a_missing_issuer_is_asked_again_unchecked_never_an_expired_self_signed_or_other_hosts_certificate(monkeypatch):
    built = []

    class Opener:
        def __init__(self, verified, fail):
            self.verified, self.fail = verified, fail

        def open(self, req, timeout):
            if self.verified and isinstance(self.fail, int):
                e = ssl.SSLCertVerificationError(1, "certificate verify failed")
                e.verify_code = self.fail                  # as _ssl sets it; www.niaid.nih.gov gives 20 (checked 19 Dec)
                raise urllib.error.URLError(e)
            if self.fail == "404":
                raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)
            return contextlib.nullcontext(Row(status=200))

    def build(fail):
        def opener(*handlers):
            https = next(h for h in handlers if isinstance(h, urllib.request.HTTPSHandler))
            verified = https._context is None or https._context.verify_mode != ssl.CERT_NONE
            built.append(verified)
            return Opener(verified, fail)
        return opener
    monkeypatch.setattr(pl.urllib.request, "build_opener", build(20))      # unable to get local issuer certificate
    assert pl.link_answers("https://www.niaid.nih.gov/a.pdf") and built == [True, False]
    for code in (10, 18, 62):                                                 # expired, self-signed, hostname mismatch
        built.clear()
        monkeypatch.setattr(pl.urllib.request, "build_opener", build(code))
        assert not pl.link_answers("https://f.org/a.pdf") and built == [True], code
    built.clear()
    monkeypatch.setattr(pl.urllib.request, "build_opener", build("404"))
    assert not pl.link_answers("https://f.org/gone.pdf") and built == [True]          # a 404 is not asked again


def test_no_internet_stops_the_run_loudly(monkeypatch):
    def down(*a, **k):
        raise urllib.error.URLError("no route")
    monkeypatch.setattr(pl.urllib.request, "urlopen", down)
    with pytest.raises(RuntimeError, match="NO_INTERNET"):
        pl.fetch_ogrants()


# ---------- the prompt and the answer ----------

FACTS = {"G1": {"display_name": "Pollinator  networks", "funder": "National Science Foundation", "funder_award_id": "1546719",
                "start_year": 2016, "end_year": 2019, "lead": "Ann Lee", "lead_affiliation": "Univ X", "investigators": ["Ann Lee", "Bo Ray"],
                "amount": 450000.0, "currency": "USD", "description": "Alpine\n meadows."},
         "G2": {"display_name": "Other", "funder": "NIH", "funder_award_id": "R01", "start_year": None, "end_year": 2020}}


def test_rule_2_wants_the_same_project_not_only_the_same_investigators():
    """springer_nathan_2018 (18 Dec): 'the title or the investigators agree' linked the same five PIs' other NSF award, on another
    topic. The strict rule 2 was asked again on the check's 151 Open Grants prompts: 150 answers unchanged, springer NONE."""
    rule2 = ("2. Answer an award only when exactly one candidate clearly is this proposal's award: the funder agrees, the years fit, and\n"
             "   it is the same project (the titles, or the award's title and the record's subject, describe the same work). The same\n"
             "   investigators on a different topic is a different award. Otherwise NONE.\n3. ")
    assert pl.INSTRUCTIONS.count(rule2) == 1
    assert "the title or the\n   investigators agree" not in pl.INSTRUCTIONS


def test_the_prompt_is_the_checks():
    p = pl.prompt("lee_ann_2016", rec(program="DEB"), ["G1", "G2"], FACTS)
    head, record, awards = p[:len(pl.INSTRUCTIONS)], *p[len(pl.INSTRUCTIONS):].split("\n\nCANDIDATE AWARDS\n")
    assert head == pl.INSTRUCTIONS and pl.INSTRUCTIONS.endswith('{"award": "G<digits>" or "NONE", "reason": "<one short sentence>"}')
    assert record == ("\n\nRECORD\nOGrants record lee_ann_2016 (a collection of openly shared grant proposals)\n"
                      "title: Pollinator networks in alpine meadows\nauthor: Ann Lee\nyear: 2016\nfunder: NSF\nprogram: DEB\nstatus: funded\n"
                      "link: https://figshare.com/a.pdf  (labelled: Proposal)")
    lines = dict.fromkeys(awards.split("\n"))
    assert ('- G1: "Pollinator  networks"; funder: National Science Foundation; award number: 1546719; years: 2016-2019; '
            'lead investigator: Ann Lee (Univ X); investigators: Bo Ray; amount: 450,000 USD') in lines
    assert "  description: Alpine meadows." in lines and "- G2: \"Other\"; funder: NIH; award number: R01; years: ?-2020" in lines
    assert p == pl.prompt("lee_ann_2016", rec(program="DEB"), ["G1", "G2"], FACTS)       # the order is fixed per record
    assert pl.shuffled("ogrants:lee_ann_2016", list(range(10))) != list(range(10))


@pytest.mark.parametrize("reply,want", [
    ('{"award": "G1", "reason": "same title"}', ("G1", "same title")),
    ('thinking...\n{"award": "G1", "reason": "r"}', ("G1", "r")),
    ('{"award": "NONE", "reason": "a review"}', ("NONE", "a review")),
    ('{"award": " none ", "reason": "r"}', ("NONE", "r")),
    # not an answer: asked again, then unanswered (the alarm); never written as a none
    ('{"award": "G9", "reason": "not a candidate"}', (None, "")), ('{"reason": "no award"}', (None, "")),
    ("no json", (None, "")), ("{bad json}", (None, "")), ('{"award": ["G1"]}', (None, "")), ("", (None, "")), (None, (None, "")),
])
def test_only_a_candidate_or_none_is_an_answer(reply, want):
    assert pl.pick(reply, ["G1", "G2"]) == want


class Spark:
    """Records statements; ai_query answers from `replies` (one list per pass); answered() reads `answers`."""
    def __init__(self, replies=(), answers=()):
        self.replies, self.answers, self.statements, self.frames = list(replies), list(answers), [], {}

    def createDataFrame(self, rows, schema):
        spark = self

        class F:
            def createOrReplaceTempView(self, name):
                spark.frames[name] = list(rows)
        return F()

    def sql(self, q):
        self.statements.append(q)
        if "WHERE source='ogrants' ORDER BY" in q:
            return Row(collect=lambda: list(self.answers))
        rows = self.replies.pop(0) if "ai_query(" in q else []
        return Row(collect=lambda: [Row(k=k, reply=r, err=e) for k, r, e in rows])


def test_ask_retries_empty_replies_meters_billed_rows_and_stops_at_the_cap():
    s = Spark([[("a", "", None), ("b", None, "rate limited")], [("a", '{"award": "G1"}', None), ("b", '{"award": "NONE"}', None)]])
    got, spent, why = pl.ask(s, [("a", "x" * 3500), ("b", "y" * 3500)], max_usd=1.0)
    assert got == {"a": '{"award": "G1"}', "b": '{"award": "NONE"}'} and why is None
    assert len(s.frames["proposal_link_prompts"]) == 2 and len(s.statements) == 2
    first = pl.usd(3500, pl.OUT_TOKENS * 3.5)                     # pass 1: only a's empty reply was billed, at the token limit
    assert spent == pytest.approx(first + pl.usd(7000, 32))
    assert f"named_struct('max_tokens', {pl.OUT_TOKENS})" in s.statements[0] and pl.MODEL in s.statements[0]
    s = Spark()
    got, spent, why = pl.ask(s, [("a", "x" * 3500)], max_usd=0.01)
    assert got == {} and spent == 0 and why.startswith("max_usd: pass 1 not started") and not s.statements
    assert pl.unreached({"unanswered": ["a"], "stopped_by": why}) == "1 unanswered: a; " + why
    assert pl.unreached({"unanswered": [], "stopped_by": None}) is None


def test_ask_asks_again_a_reply_that_is_not_an_answer():
    s = Spark([[("a", '{"award": "G9"}', None), ("b", "no json", None)], [("a", '{"award": "G1"}', None), ("b", '{"x": 1}', None)],
               [("b", '{"award": "G7"}', None)]])
    got, spent, why = pl.ask(s, [("a", "x"), ("b", "y")], max_usd=1.0, usable=lambda k, r: pl.pick(r, ["G1"])[0] is not None)
    assert got == {"a": '{"award": "G1"}'} and why is None and len(s.statements) == pl.PASSES == 3


# ---------- a day ----------

def front(**kw):
    return "\n".join(f"{k}: {json.dumps(v)}" for k, v in rec(**kw).items() if v is not None)


@pytest.fixture
def day(tmp_path, monkeypatch):
    """Six records: one a person decided, five new; awards G1-G3; the model picks per record."""
    texts = {"done_a_2015": front(), "new_link_2016": front(link="https://f.org/1.pdf"), "new_served_2016": front(link="https://f.org/2.pdf"),
             "new_twice1_2016": front(link="https://f.org/3.pdf"), "new_twice2_2016": front(link="https://f.org/4.pdf"),
             "new_grfp_2016": front(program="GRFP"), "new_dead_2016": front(link="https://f.org/dead.pdf"),
             "new_none_2016": front(link="https://f.org/5.pdf")}
    blob = tarball({f"ogrants-main/_grants/{k}.md": "---\n" + v + "\n---\n" for k, v in texts.items()})
    root = ledger_dir(tmp_path, [{"source": "ogrants", "source_id": "done_a_2015", "content_hash": pr.text_hash(texts["done_a_2015"]),
                                  "note": "reviewed: reject"}],
                      [{"funder_id": "4320306076", "funder_award_id": "served-1", "url": "https://f.org/csv.pdf", "work_id": "",
                        "source": "ogrants", "source_id": "old_b_2014", "asserted_by": "reviewer"}])
    monkeypatch.setattr(pr, "MIN_OGRANTS", 1)
    monkeypatch.setattr(pr, "MIN_DECIDED", 1)
    awards = {"G1": ("4320306076", "1546719"), "G2": ("4320306076", "SERVED-1"), "G3": ("4320306076", "777")}
    monkeypatch.setattr(pl, "ogrants_candidates", lambda spark, table, records: {
        s: [{"id": g, "display_name": "Pollinator networks in alpine meadows", "funder_id": int(f), "funder_name": "National Science Foundation",
             "funder_award_id": n, "start_year": 2016, "investigators": ["lee"]} for g, (f, n) in awards.items()
            if s != "new_none_2016"] for s in records})
    monkeypatch.setattr(pl, "award_facts", lambda spark, table, ids: {
        g: {"id": g, "funder_id": int(awards[g][0]), "funder_award_id": awards[g][1], "display_name": "t",
            "key": (awards[g][0], awards[g][1].lower())} for g in ids})
    picks = {"new_link_2016": "G1", "new_served_2016": "G2", "new_twice1_2016": "G3", "new_twice2_2016": "G3"}
    asked = []

    def ask(spark, prompts, max_usd, endpoint=pl.MODEL, usable=None):
        asked.extend(k for k, _ in prompts)
        return {k: json.dumps({"award": picks.get(k.split(":")[1], "NONE"), "reason": "fits"}) for k, _ in prompts}, 0.12, None
    monkeypatch.setattr(pl, "ask", ask)
    monkeypatch.setattr(pl, "answered", lambda spark, table: {})
    return SimpleDay(blob, root, asked, texts, picks)


class SimpleDay:
    def __init__(self, blob, root, asked, texts, picks):
        self.blob, self.root, self.asked, self.texts, self.picks = blob, root, asked, texts, picks


def written(spark):
    return {r[2]: dict(zip(pl.COLUMNS, r)) for r in spark.frames.get("proposal_link_rows", [])}


def test_a_day_links_holds_and_rules_and_writes_every_answer(day):
    s = Spark()
    tot = pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: "dead" not in u, url_public=lambda u: True)
    rows = written(s)
    assert s.statements[0] == pl.ddl() and s.statements[-1].startswith(f"INSERT INTO {pl.TABLE} (asked_at,source,source_id,")
    assert "done_a_2015" not in rows and "ogrants:done_a_2015" not in day.asked          # a person's decision is theirs
    assert rows["new_link_2016"]["verdict"] == "link" and rows["new_link_2016"]["award_id"] == 1 \
        and rows["new_link_2016"]["funder_award_id"] == "1546719" and rows["new_link_2016"]["url"] == "https://f.org/1.pdf"
    assert rows["new_link_2016"]["model"] == pl.MODEL and rows["new_link_2016"]["content_hash"] == pr.text_hash(day.texts["new_link_2016"])
    assert rows["new_served_2016"]["verdict"] == "held" and rows["new_served_2016"]["reason"].startswith("the award already serves")
    assert rows["new_twice1_2016"]["verdict"] == rows["new_twice2_2016"]["verdict"] == "held"
    assert rows["new_grfp_2016"]["verdict"] == "rule" and rows["new_grfp_2016"]["model"] is None
    assert rows["new_none_2016"] == {**rows["new_none_2016"], "verdict": "none", "reason": "no candidate award"}
    assert "new_dead_2016" not in rows and tot["dead_link"] == ["new_dead_2016"]          # asked again tomorrow
    assert sorted(day.asked) == ["ogrants:new_link_2016", "ogrants:new_served_2016", "ogrants:new_twice1_2016", "ogrants:new_twice2_2016"]
    assert {k: tot[k] for k in pl.VERDICTS} == {"link": 1, "none": 1, "held": 3, "rule": 1} and tot["usd_estimate"] == 0.12
    assert all(r["asked_at"] == NOW and r["ogrants_commit"] == "c0ffee" for r in rows.values())


def test_a_record_answered_for_its_text_is_not_asked_again_and_a_standing_link_is_served(day, monkeypatch):
    h = {s: pr.text_hash(t) for s, t in day.texts.items()}
    last = Row(verdict="link", url="https://f.org/other.pdf", funder_id=4320306076, funder_award_id="777", content_hash=h["new_link_2016"])
    monkeypatch.setattr(pl, "answered", lambda spark, table: {"new_link_2016": last})
    s = Spark()
    pl.run(s, day.root, day.blob, NOW, max_usd=5, table="dev.lab.x", link_ok=lambda u: True, url_public=lambda u: True)
    rows = written(s)
    assert "new_link_2016" not in rows and s.statements[0] == pl.ddl("dev.lab.x") and pl.TABLE not in " ".join(s.statements)
    assert rows["new_twice1_2016"]["verdict"] == "held"           # G3 already serves new_link_2016's standing link


def test_a_linked_record_whose_text_changed_is_asked_again_and_its_own_link_does_not_stop_it(day, monkeypatch):
    old = Row(verdict="link", url="https://f.org/1.pdf", funder_id=4320306076, funder_award_id="1546719", content_hash="0" * 16)
    monkeypatch.setattr(pl, "answered", lambda spark, table: {"new_link_2016": old})
    s = Spark()
    pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: True)
    assert written(s)["new_link_2016"]["verdict"] == "link" and "ogrants:new_link_2016" in day.asked


def test_only_the_latest_answer_counts_a_text_that_went_back_is_asked_again(day, monkeypatch):
    a, b = pr.text_hash(day.texts["new_link_2016"]), "b" * 16

    def answer(t, h, verdict, url=None):
        return Row(source_id="new_link_2016", content_hash=h, verdict=verdict, url=url, funder_id=4320306076 if url else None,
                   funder_award_id="1546719" if url else None, asked_at=datetime.datetime(2026, 12, t))
    monkeypatch.setattr(pl, "answered", ANSWERED)
    s = Spark(answers=[answer(1, a, "link", "https://f.org/1.pdf"), answer(2, b, "none")])     # text A, then B; today A again
    pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: True)
    assert "ORDER BY asked_at,content_hash,url" in next(q for q in s.statements if "WHERE source='ogrants' ORDER BY" in q)
    assert "ogrants:new_link_2016" in day.asked and written(s)["new_link_2016"]["verdict"] == "link"
    day.asked.clear()
    s = Spark(answers=[answer(1, b, "none"), answer(2, a, "link", "https://f.org/1.pdf")])     # latest is today's text: not asked
    pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: True)
    assert "ogrants:new_link_2016" not in day.asked and "new_link_2016" not in written(s)


def test_two_records_picking_one_document_tonight_are_both_held(day, monkeypatch):
    clean = pl.clean_url
    monkeypatch.setattr(pl, "clean_url", lambda u: "https://F.org/1.pdf" if clean(u) == "https://f.org/3.pdf" else clean(u))
    day.picks.update(new_twice2_2016="NONE")                  # new_link_2016 picks G1, new_twice1_2016 G3: one document
    s = Spark()
    pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: True)
    rows = written(s)
    for stem in ("new_link_2016", "new_twice1_2016"):
        assert rows[stem]["verdict"] == "held" and rows[stem]["reason"].startswith("two records picked this document tonight"), stem


def test_a_reply_that_is_not_an_answer_is_asked_again_then_left_unanswered_and_no_row_is_written(day, monkeypatch):
    monkeypatch.setattr(pl, "ask", ASK)
    s = Spark([[("ogrants:new_link_2016", '{"award": "G9", "reason": "not a candidate"}', None),
                ("ogrants:new_served_2016", '{"award": "NONE", "reason": "a review"}', None),
                ("ogrants:new_twice1_2016", "no json", None), ("ogrants:new_twice2_2016", '{"award": "NONE"}', None)],
               [("ogrants:new_link_2016", '{"award": "G1", "reason": "same title"}', None),
                ("ogrants:new_twice1_2016", '{"reason": "no award"}', None)],
               [("ogrants:new_twice1_2016", '{"award": "G7"}', None)]])
    tot = pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: "dead" not in u, url_public=lambda u: True)
    rows = written(s)
    assert rows["new_link_2016"]["verdict"] == "link" and rows["new_served_2016"]["verdict"] == "none"
    assert "new_twice1_2016" not in rows and tot["unanswered"] == ["new_twice1_2016"]
    assert pl.unreached(tot) == "1 unanswered: new_twice1_2016"


def test_a_link_whose_host_does_not_resolve_writes_nothing_and_is_tried_tomorrow(day):
    s = Spark()
    tot = pl.run(s, day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: None if u.endswith("/5.pdf") else True)
    assert "new_none_2016" not in written(s) and tot["dns_failed"] == ["new_none_2016"] and pl.unreached(tot) is None


def test_candidates_are_only_awards_with_a_funder_and_a_number():
    s = Spark()
    assert pl.ogrants_candidates(s, "t.awards", {"lee_ann_2016": rec()}) == {"lee_ann_2016": []}
    assert "FROM t.awards WHERE funder_id IS NOT NULL AND trim(coalesce(funder_award_id,''))<>'')" in s.statements[0]


def test_too_many_new_records_or_a_small_source_stop_before_asking(day, monkeypatch):
    monkeypatch.setattr(pr, "MAX_NEW", 3)
    with pytest.raises(RuntimeError, match="TOO_MANY_NEW"):
        pl.run(Spark(), day.root, day.blob, NOW, max_usd=5, link_ok=lambda u: True, url_public=lambda u: True)
    monkeypatch.setattr(pr, "MIN_OGRANTS", 500)
    with pytest.raises(RuntimeError, match="SOURCE_TOO_SMALL"):
        pl.run(Spark(), day.root, day.blob, NOW, max_usd=5)
    assert not day.asked


# ---------- the job ----------

def test_the_job_runs_daily_before_the_nightly_with_a_cap_an_email_and_timeouts():
    job = yaml.safe_load((REPO / "jobs/award_proposal_links.yaml").read_text())["resources"]["jobs"]["Award_Proposal_Links"]
    nightly = yaml.safe_load((REPO / "jobs/nightly_grants.yaml").read_text())["resources"]["jobs"]
    assert job["schedule"] == {"quartz_cron_expression": "0 30 22 * * ?", "timezone_id": "UTC", "pause_status": "UNPAUSED"}
    assert next(iter(nightly.values()))["schedule"]["quartz_cron_expression"] == "0 0 0 * * ?"
    assert job["timeout_seconds"] <= 3600 and job["tasks"][0]["timeout_seconds"] <= 3600 and job["max_concurrent_runs"] == 1
    assert job["email_notifications"]["on_failure"] == ["rohan@openalex.org"]
    assert job["tasks"][0]["notebook_task"]["base_parameters"] == {"max_usd": "5"}
    assert job["environments"][0]["spec"]["environment_version"] == "4" and "existing_cluster_id" not in job["tasks"][0]
    path = job["tasks"][0]["notebook_task"]["notebook_path"]
    assert (REPO / (path + ".py")).exists() and "jobs/award_proposal_links.yaml" in (REPO / "databricks.yml").read_text()
    nb = (REPO / (path + ".py")).read_text()
    assert "PL.fetch_ogrants()" in nb and "PL.unreached(tot)" in nb and "raise RuntimeError" in nb


def test_the_nightly_reads_the_answers_table():
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    assert cfg["extra_inputs"]["proposal_links"] == pl.TABLE
    assert '"proposal_links"' in (ROOT / "lib/nightly_runtime.py").read_text()
    assert pl.ddl().startswith(f"CREATE TABLE IF NOT EXISTS {pl.TABLE} (asked_at TIMESTAMP, source STRING,")
    assert [c.split()[0] for c in pl.SCHEMA.split(", ")] == list(pl.COLUMNS)
