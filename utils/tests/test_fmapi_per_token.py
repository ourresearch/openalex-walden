"""Tests for utils/fmapi_per_token.py: per-token calls in place of ai_query over a table (oxjob #2205)."""
import os
import sys
import threading

import pytest
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils import fmapi_per_token as F  # noqa: E402

EP = "databricks-claude-sonnet-5-5"


class Resp:
    def __init__(self, status, body=None, text="", headers=None):
        self.status_code, self.body, self.text, self.headers = status, body, text, headers or {}

    def json(self):
        return self.body


def ok(text, tin=100, tout=10):
    return Resp(200, {"choices": [{"message": {"content": text}}], "usage": {"prompt_tokens": tin, "completion_tokens": tout}})


class Post:
    """Answers each prompt from a script: a list of responses (or exceptions) per prompt, served in order."""

    def __init__(self, script):
        self.script = {k: list(v) for k, v in script.items()}
        self.bodies, self.urls, self.lock = [], [], threading.Lock()

    def __call__(self, url, headers, json, timeout):
        with self.lock:
            self.urls.append(url)
            self.bodies.append(json)
            r = self.script[json["messages"][0]["content"]].pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def run(script, items, **kw):
    post = Post(script)
    out, spend = F.ask("https://h/", "tok", EP, items, max_tokens=50, post=post, sleep=lambda s: None, **kw)
    return out, spend, post


def test_reply_and_tokens_and_request_shape():
    out, spend, post = run({"p1": [ok("1: yes", 120, 7)]}, [("k1", "p1")])
    r = out["k1"]
    assert (r.reply, r.error, r.input_tokens, r.output_tokens) == ("1: yes", None, 120, 7)
    assert r.usd == pytest.approx((120 * 2.0 + 7 * 10.0) / 1e6)
    assert post.urls == ["https://h/serving-endpoints/databricks-claude-sonnet-5-5/invocations"]
    assert post.bodies[0] == {"messages": [{"role": "user", "content": "p1"}], "max_tokens": 50}  # no temperature
    assert spend.calls == 1 and spend.failed == 0
    assert spend.spent == pytest.approx((120 * 2.0 + 7 * 10.0) / 1e6)


def test_retries_429_5xx_and_transport_then_answers():
    out, spend, _ = run({"p": [Resp(429), Resp(503), requests.ConnectionError("x"), ok("fine")]}, [("k", "p")])
    assert out["k"].reply == "fine" and out["k"].error is None


def test_gives_up_after_max_attempts_with_an_error_not_a_reply():
    out, spend, _ = run({"p": [Resp(503)] * 3}, [("k", "p")], max_attempts=3)
    assert out["k"].reply is None and out["k"].error.startswith("HTTP 503")
    assert spend.failed == 1


def test_client_error_is_not_retried():
    out, _, post = run({"p": [Resp(400, text="bad request")]}, [("k", "p")])
    assert out["k"].error == "HTTP 400: bad request" and len(post.bodies) == 1


def test_content_blocks_and_empty_reply():
    blocks = Resp(200, {"choices": [{"message": {"content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]}}],
                        "usage": {}})
    cut = Resp(200, {"choices": [{"message": {"content": "Organisation 1 is the funder, so"}, "finish_reason": "length"}],
                     "usage": {"prompt_tokens": 900, "completion_tokens": 50}})
    out, spend, _ = run({"p1": [blocks], "p2": [ok("")], "p3": [ok(" \n ")], "p4": [cut]},
                        [("k1", "p1"), ("k2", "p2"), ("k3", "p3"), ("k4", "p4")])
    assert out["k1"].reply == "ab"
    assert (out["k2"].reply, out["k2"].error, out["k2"].input_tokens, out["k2"].output_tokens) == (None, "empty reply", 100, 10)
    assert out["k3"].reply is None and out["k3"].error == "empty reply"
    assert out["k4"].reply is None and out["k4"].error == "cut at max_tokens (50)" and out["k4"].output_tokens == 50
    assert spend.failed == 3  # billed tokens still counted against the cap


def test_cap_reserves_worst_case_before_sending():
    # worst case of one 10-byte prompt: (10 + 50) in, 50 out at Sonnet list = $0.00062. Each reply really costs that, so a
    # $0.0013 cap sends two calls and answers the other three NOT_ASKED, in parallel as one by one.
    for parallel in (1, 5):
        items = [(f"k{i}", "0123456789") for i in range(5)]
        out, spend, post = run({"0123456789": [ok("x", 60, 50)] * 5}, items, cap_usd=0.0013, parallel=parallel)
        assert len(post.bodies) == 2 and spend.calls == 2
        assert sum(r.error == F.NOT_ASKED for r in out.values()) == 3
        assert spend.spent == pytest.approx(0.00124) and spend.reserved == pytest.approx(0)


def test_cheap_replies_release_their_reservation():
    items = [(f"k{i}", "0123456789") for i in range(5)]
    out, spend, post = run({"0123456789": [ok("x", 5, 1)] * 5}, items, cap_usd=0.0013, parallel=1)
    assert len(post.bodies) == 5 and not any(r.error for r in out.values())


def test_no_cap_asks_everything_in_parallel():
    items = [(f"k{i}", f"p{i}") for i in range(40)]
    out, spend, _ = run({f"p{i}": [ok(str(i))] for i in range(40)}, items, parallel=8)
    assert {k: r.reply for k, r in out.items()} == {f"k{i}": str(i) for i in range(40)}
    assert spend.calls == 40 and spend.reserved == pytest.approx(0)


def test_unknown_endpoint_and_duplicate_keys_refused():
    with pytest.raises(ValueError):
        F.ask("h", "t", "databricks-claude-opus-9", [("k", "p")], 10)
    with pytest.raises(ValueError):
        F.ask("h", "t", EP, [("k", "p"), ("k", "q")], 10, post=Post({}))


def test_answer_step_shares_one_cap_across_endpoints_and_counts():
    op = [f"o{i}" + "x" * 1998 for i in range(3)]  # 2,000 bytes each
    rows = ([{"key": f"h{i}", "endpoint": "databricks-claude-haiku-5-5", "prompt": f"h{i}", "max_tokens": 50} for i in range(3)]
            + [{"key": f"o{i}", "endpoint": "databricks-claude-opus-5-5", "prompt": op[i], "max_tokens": 50} for i in range(3)])
    post = Post({**{f"h{i}": [ok("1: yes", 100, 10)] for i in range(3)}, **{op[i]: [ok("1: no", 1000, 50)] for i in range(3)}})

    def ask_fn(host, token, endpoint, items, max_tokens, parallel, cap_usd, deadline):
        return F.ask(host, token, endpoint, items, max_tokens, parallel=1, cap_usd=cap_usd, post=post, sleep=lambda s: None)

    # haiku spends 3 x $0.000015; an Opus call reserves (2,000 + 50) in + 50 out = $0.0092 and really costs $0.005, so a
    # $0.012 cap for the whole step sends one Opus call and leaves two unasked
    replies, summary = F.answer_step("h", "t", rows, cap_usd=0.012, ask_fn=ask_fn)
    by = {r["key"]: r for r in replies}
    assert all(by[f"h{i}"]["result"] == "1: yes" for i in range(3))
    assert summary["asks"] == 6 and summary["answered"] + summary["not_asked"] == 6 and summary["failed"] == 0
    assert summary["not_asked"] == 2 and summary["usd"] == pytest.approx(0.005045)
    assert by["h0"]["usd"] == pytest.approx((100 * 0.10 + 10 * 0.50) / 1e6)


def test_reservation_bounds_cjk_text():
    prompt = "国家自然科学基金资助项目" * 10  # 120 characters, 360 UTF-8 bytes
    out, spend, post = run({prompt: [ok("x", 360, 50)]}, [("k", prompt)], cap_usd=F.cost(EP, 360 + 50, 50))
    assert out["k"].reply == "x" and len(post.bodies) == 1


def test_error_texts_readers_rely_on():
    # step 3d (#3314) treats errors starting "not asked:" as a cap stop to re-ask and every other error as a failure
    assert F.NOT_ASKED.startswith("not asked:")
    out, _, _ = run({"p": [ok("")]}, [("k", "p")])
    assert not out["k"].error.startswith("not asked:")


LIMIT = 'HTTP 429: {"error_code":"REQUEST_LIMIT_EXCEEDED","message":"Exceeded workspace output tokens per minute rate limit"}'


def test_429_waits_out_the_per_minute_limit():
    # reader-pairing's blind-1212 (12 Dec): Haiku at parallel 8 hit the workspace output-tokens-per-minute limit, and a
    # ladder of ~15-46 s in all gave up inside the same minute. Five 429s must be waited out for at least 2 minutes.
    sleeps = []
    post = Post({"p": [Resp(429, text=LIMIT)] * 5 + [ok("fine")]})
    out, _ = F.ask("https://h/", "tok", EP, [("k", "p")], max_tokens=50, post=post, sleep=sleeps.append)
    assert out["k"].reply == "fine" and len(sleeps) == 5
    assert sum(sleeps) >= 120 and all(a < b for a, b in zip(sleeps[:4], sleeps[1:5]))


def test_429_honours_retry_after_and_a_last_429_is_a_failure():
    sleeps = []
    post = Post({"p": [Resp(429, headers={"Retry-After": "75"}), Resp(429, text=LIMIT)]})
    out, spend = F.ask("https://h/", "tok", EP, [("k", "p")], max_tokens=50, max_attempts=2, post=post, sleep=sleeps.append)
    assert sleeps[0] >= 75
    assert out["k"].reply is None and out["k"].error.startswith("HTTP 429") and not out["k"].error.startswith("not asked:")
    assert spend.failed == 1


# --- from the 15 Dec review (oxjob #2952): what the server may bill is charged, and one bad call never sinks the step ---
WORST = (60 * 2.0 + 50 * 10.0) / 1e6  # one 10-byte prompt at Sonnet list, max_tokens 50: $0.00062


def test_a_read_timeout_is_charged_and_its_retry_needs_its_own_reservation():
    script = {"0123456789": [requests.ReadTimeout("slow"), ok("x", 60, 50)]}
    out, spend, post = run(script, [("k", "0123456789")], cap_usd=WORST * 1.5)  # room for one worst case only
    assert len(post.bodies) == 1 and out["k"].reply is None and "ReadTimeout" in out["k"].error
    assert spend.spent == pytest.approx(WORST) and spend.reserved == pytest.approx(0)
    out, spend, post = run(script | {}, [("k", "0123456789")], cap_usd=WORST * 2)  # room for the retry
    assert out["k"].reply == "x" and spend.spent == pytest.approx(2 * WORST)


def test_a_reply_without_usage_is_charged_its_worst_case():
    body = {"choices": [{"message": {"content": "1: yes"}, "finish_reason": "stop"}]}
    out, spend, _ = run({"0123456789": [Resp(200, body)]}, [("k", "0123456789")], cap_usd=1)
    assert out["k"].reply == "1: yes" and spend.spent == pytest.approx(WORST)


def test_parallel_calls_wait_for_reservations_to_settle_before_refusing():
    import time as _t
    def slow(url, headers, json, timeout):  # all four start together; only one fits the cap at a time
        _t.sleep(0.05)
        return ok("x", 5, 1)

    items = [(f"k{i}", "0123456789") for i in range(4)]
    out, spend = F.ask("https://h/", "tok", EP, items, max_tokens=50, post=slow, sleep=lambda s: None,
                       cap_usd=WORST * 1.2, parallel=4)
    assert not any(r.error for r in out.values()) and spend.calls == 4 and spend.inflight == 0 and spend.reserved == 0


def test_no_float_residue_leaves_a_caller_waiting_forever():
    sp = F.Spend(cap_usd=0.3)
    for _ in range(3):
        assert sp.reserve(0.1)
    for _ in range(3):
        sp.settle(0.1, 0.0, True)
    assert sp.reserved == 0 and sp.inflight == 0
    assert sp.reserve(0.31) is False  # refused at once, not a wait on 1e-17 of residue


def test_usage_with_only_a_total_is_charged_its_worst_case():
    body = {"choices": [{"message": {"content": "1: yes"}, "finish_reason": "stop"}], "usage": {"total_tokens": 99}}
    out, spend, _ = run({"0123456789": [Resp(200, body)]}, [("k", "0123456789")], cap_usd=1)
    assert spend.spent == pytest.approx(WORST) and out["k"].usd == pytest.approx(WORST)


def test_a_missing_prompt_costs_only_its_own_key():
    out, spend, _ = run({"p": [ok("z")]}, [("a", None), ("b", "p")], cap_usd=1)
    assert out["a"].error == "empty prompt" and out["b"].reply == "z"


def test_a_timed_out_attempt_is_in_the_keys_usd():
    rows = [{"key": "k", "endpoint": EP, "prompt": "0123456789", "max_tokens": 50}]
    post = Post({"0123456789": [requests.ReadTimeout("slow"), ok("x", 60, 50)]})
    ask = lambda *a, **kw: F.ask(*a, post=post, sleep=lambda s: None, **kw)
    replies, summary = F.answer_step("https://h", "tok", rows, cap_usd=1, ask_fn=ask)
    assert replies[0]["usd"] == pytest.approx(2 * WORST) and summary["usd"] == pytest.approx(2 * WORST)


def test_a_call_that_exactly_fits_the_cap_is_sent():
    out, spend, post = run({"0123456789": [ok("x", 15, 20), ok("y", 60, 50)]}, [("a", "0123456789"), ("b", "0123456789")],
                           cap_usd=0.00085, parallel=1)  # float sum 0.0008500000000000001 > 0.00085 before
    assert len(post.bodies) == 2 and out["b"].reply == "y"


def test_retry_after_as_an_http_date():
    from email.utils import formatdate
    import time as _t
    assert F._rate_limit_wait(1, formatdate(_t.time() + 120, usegmt=True)) >= 115


def test_garbled_json_is_retried_and_a_crash_costs_only_its_own_key():
    class Garbled(Resp):
        def json(self):
            raise ValueError("Expecting value")

    out, spend, _ = run({"p1": [Garbled(200), ok("x")], "p2": [RuntimeError("boom")], "p3": [ok("z")]},
                        [("k1", "p1"), ("k2", "p2"), ("k3", "p3")], cap_usd=1)
    assert out["k1"].reply == "x" and out["k3"].reply == "z"
    assert out["k2"].reply is None and out["k2"].error.startswith("helper error")


def test_a_filtered_reply_is_an_error_not_an_answer():
    body = {"choices": [{"message": {"content": "partial"}, "finish_reason": "content_filter"}],
            "usage": {"prompt_tokens": 9, "completion_tokens": 3}}
    out, _, _ = run({"p": [Resp(200, body)]}, [("k", "p")])
    assert out["k"].reply is None and out["k"].error == "finish_reason content_filter"


def test_a_key_staged_twice_in_a_step_is_refused_even_across_endpoints():
    rows = [{"key": "k", "endpoint": EP, "prompt": "p", "max_tokens": 50},
            {"key": "k", "endpoint": "databricks-claude-haiku-5-5", "prompt": "p", "max_tokens": 50}]
    with pytest.raises(ValueError, match="duplicate keys"):
        F.answer_step("https://h", "tok", rows, cap_usd=1)


def test_a_standalone_reservation_settles_back_to_nothing_in_flight():
    sp = F.Spend(cap_usd=1)
    assert sp.reserve(0.5, wait=False)
    sp.settle(0.5, 0.1, True)
    assert sp.inflight == 0 and sp.reserve(2) is False  # refused at once: nothing in flight to wait for


def test_an_interrupt_mid_call_still_settles_every_reservation(monkeypatch):
    made, orig = [], F.Spend
    monkeypatch.setattr(F, "Spend", lambda cap: made.append(orig(cap)) or made[-1])
    calls = []

    def post(url, headers, json, timeout):  # a read timeout (maybe billed, so the retry reserves again), then an interrupt
        calls.append(1)
        raise requests.ReadTimeout("slow") if len(calls) == 1 else KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        F.ask("https://h/", "tok", EP, [("k", "0123456789")], max_tokens=50, post=post, sleep=lambda s: None, cap_usd=1)
    sp = made[0]
    assert sp.inflight == 0 and sp.reserved == 0 and sp.spent == pytest.approx(2 * WORST)


def test_an_expired_token_is_fetched_again_once_and_the_call_retried():
    tokens = iter(f"t{i}" for i in range(10))
    post = Post({"p": [Resp(401, text="token expired"), ok("1: O1")], "q": [Resp(401), Resp(401)]})
    out, _ = F.ask("https://h/", lambda: next(tokens), EP, [("a", "p")], max_tokens=50, post=post, sleep=lambda s: None)
    assert out["a"].reply == "1: O1" and out["a"].lost_attempts == 0
    # a token that is refused twice is an error, not a loop
    out, _ = F.ask("https://h/", lambda: next(tokens), EP, [("b", "q")], max_tokens=50, post=post, sleep=lambda s: None)
    assert out["b"].error.startswith("HTTP 401")
    # a fixed token is never renewed: a 401 is an error at once
    post = Post({"p": [Resp(401)]})
    out, _ = F.ask("https://h/", "tok", EP, [("a", "p")], max_tokens=50, post=post, sleep=lambda s: None)
    assert out["a"].error.startswith("HTTP 401") and len(post.bodies) == 1


def test_one_pool_per_endpoint_each_row_with_its_own_max_tokens():
    rows = [{"key": f"k{i}", "endpoint": EP, "prompt": f"p{i}", "max_tokens": 100 + i} for i in range(4)]
    calls = []

    def ask_fn(host, token, endpoint, items, max_tokens, parallel, cap_usd, deadline):
        calls.append((endpoint, items))
        return F.ask(host, token, endpoint, items, max_tokens, parallel=parallel, cap_usd=cap_usd,
                     post=Post({f"p{i}": [ok("1: O1")] for i in range(4)}), sleep=lambda s: None)
    replies, summary = F.answer_step("h", "t", rows, ask_fn=ask_fn)
    assert len(calls) == 1 and [m for _, _, m in calls[0][1]] == [100, 101, 102, 103] and summary["answered"] == 4


def test_a_deadline_leaves_the_rest_not_asked():
    t = [0.0]
    inner = Post({f"p{i}": [ok("1: O1")] for i in range(4)})

    def post(url, headers, json, timeout):   # each call takes 3 s
        t[0] += 3.0
        return inner(url, headers, json, timeout)
    out, spend = F.ask("https://h/", "tok", EP, [(f"k{i}", f"p{i}") for i in range(4)], max_tokens=50, parallel=1,
                       post=post, sleep=lambda s: None, deadline=5.0, clock=lambda: t[0])
    assert [out[f"k{i}"].error for i in range(4)] == [None, None, F.NOT_ASKED_TIME, F.NOT_ASKED_TIME]
    assert F.NOT_ASKED_TIME.startswith("not asked:")


def test_no_wait_runs_past_the_deadline_and_no_attempt_starts_after_it():
    t = [0.0]
    clock = lambda: t[0]

    def sleep(sec):
        t[0] += sec
    # a 429 asking for an hour: the wait stops at the deadline and the key is not asked, not an error to age
    post = Post({"p": [Resp(429, headers={"Retry-After": "3600"}), ok("1: O1")]})
    out, _ = F.ask("https://h/", "tok", EP, [("a", "p")], max_tokens=50, post=post, sleep=sleep, deadline=10.0, clock=clock)
    assert out["a"].error == F.NOT_ASKED_TIME and t[0] <= 10.0 + 1e-9 and len(post.bodies) == 1
    # 503s back off only until the deadline
    t[0] = 0.0
    post = Post({"p": [Resp(503)] * 6})
    out, _ = F.ask("https://h/", "tok", EP, [("a", "p")], max_tokens=50, post=post, sleep=sleep, deadline=2.0, clock=clock)
    assert out["a"].error == F.NOT_ASKED_TIME and t[0] <= 2.0 + 1e-9


def test_a_reservation_wait_gives_up_at_the_deadline():
    t = [0.0]
    sp = F.Spend(cap_usd=1.0)
    assert sp.reserve(0.9)
    # the cap is held by a call in flight that never settles: the wait ends at the deadline
    assert not sp.reserve(0.5, deadline=0.2, clock=lambda: t[0] if t.__setitem__(0, t[0] + 0.1) is None else 0)
