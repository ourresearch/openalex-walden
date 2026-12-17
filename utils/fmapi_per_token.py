"""Per-token calls to a Databricks model endpoint, for passes too small to keep ai_query's batch billing busy.

`ai_query` over a table on a `databricks-*` endpoint bills 10-minute compute slots while the pass runs, not tokens: the PDF
tagger's nightly Sonnet pass billed $37.54 on 11 Dec 2026 for about $4.76 of tokens at list (oxjob #2205; #2914 EXPLORE § 2).
The same endpoint called per token over REST bills list. `ask` keeps `ai_query(..., failOnError => false)`'s shape (each key
gets a reply or an error) and never spends past its cap: each call reserves its worst case before it is sent.
"""
from __future__ import annotations

import math
import random
import threading
import time
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Iterable

import requests

# List price per million tokens (in, out); Databricks bills per-token calls at list (#2914's fit), 10% under at our price.
PRICES = {
    "databricks-claude-opus-5-5": (4.0, 20.0),
    "databricks-claude-sonnet-5-5": (2.0, 10.0),
    "databricks-claude-haiku-5-5": (0.10, 0.50),
}
RETRYABLE = {429, 500, 502, 503, 504, 529}
NOT_ASKED = "not asked: the run's cap was reached"  # readers match the "not asked:" prefix (a cap stop, asked again next run)
NOT_ASKED_TIME = "not asked: the run's time limit was reached"  # a deadline stop, asked again next run
TEMPLATE_TOKENS = 50  # the chat template around the prompt, added to the reservation
FINISHED = {None, "stop", "end_turn", "stop_sequence"}  # any other finish_reason (length, content_filter, ...) is an error


@dataclass
class Reply:
    reply: str | None
    error: str | None
    input_tokens: int = 0
    output_tokens: int = 0
    lost_attempts: int = 0  # attempts the server may have billed with no usage seen (read timeout, broken or garbled body)
    usage_missing: bool = False  # a 200 without both token counts: billed at the worst case, never at zero
    usd: float | None = None  # what this key was charged against the cap (worst cases included); set by ask()


@dataclass
class Spend:
    cap_usd: float | None
    spent: float = 0.0
    reserved: float = 0.0
    calls: int = 0
    failed: int = 0
    inflight: int = 0  # calls holding a reservation: waiting stops when none is left to settle
    lock: threading.Condition = field(default_factory=threading.Condition, repr=False)

    def _fits(self, usd: float) -> bool:
        return self.cap_usd is None or self.spent + self.reserved + usd <= self.cap_usd + 1e-9

    def reserve(self, usd: float, wait: bool = True, extra: bool = False, deadline: float | None = None,
                clock: Callable = time.time) -> bool:
        """Reserve a call's worst case; settle() ends the call. While other calls are in flight their worst cases may settle
        lower, so wait for them (wait=True), until `deadline`, before refusing. extra=True adds to a call that already holds a
        reservation: it never waits (that would deadlock) and is settled with the call's own."""
        with self.lock:
            while not self._fits(usd):
                if not wait or extra or self.inflight == 0 or (deadline is not None and clock() >= deadline):
                    return False
                self.lock.wait(None if deadline is None else max(0.05, min(5.0, deadline - clock())))
            self.reserved += usd
            self.inflight += 0 if extra else 1
            return True

    def settle(self, reserved: float, usd: float, ok: bool) -> None:
        with self.lock:
            self.reserved -= reserved
            self.spent += usd
            self.calls += 1
            self.failed += 0 if ok else 1
            self.inflight = max(0, self.inflight - 1)
            if self.inflight == 0:
                self.reserved = 0.0  # no float residue left to wait on
            self.lock.notify_all()


def cost(endpoint: str, input_tokens: int, output_tokens: int) -> float:
    pin, pout = PRICES[endpoint]
    return (input_tokens * pin + output_tokens * pout) / 1e6


def _backoff(attempt: int) -> float:
    return min(30.0, 0.5 * 2 ** attempt) * (0.5 + random.random())


def _rate_limit_wait(attempt: int, retry_after) -> float:
    """A 429 here is the workspace's per-minute token limit, shared by every caller: wait out the minute, not a blip.
    4, 8, 16, 32, 60 s (+0-50%) span at least 2 minutes over the default 6 attempts; a Retry-After header can only lengthen it."""
    wait = min(60.0, 4.0 * 2 ** (attempt - 1)) * (1 + 0.5 * random.random())
    try:
        after = float(retry_after)
    except (TypeError, ValueError):
        try:  # Retry-After may also be an HTTP date
            after = parsedate_to_datetime(retry_after).timestamp() - time.time()
        except (TypeError, ValueError, IndexError, OverflowError):
            return wait
    return max(wait, min(after, 3600.0)) if math.isfinite(after) else wait


class Auth:
    """The bearer token, shared by a run's calls. A notebook's token can expire during a run of hours: given a function, a
    401 fetches the token again (once per token seen) and the call is retried."""

    def __init__(self, token):
        self.fetch = token if callable(token) else None
        self.token = token() if callable(token) else token
        self.lock = threading.Lock()

    def headers(self) -> dict:
        return {"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"}

    def renew(self, seen: dict) -> bool:
        """After a 401 sent with headers `seen`: True when a fresh token is in place to retry with."""
        if self.fetch is None:
            return False
        with self.lock:
            if seen.get("Authorization") == f"Bearer {self.token}":
                fresh = self.fetch()
                if not fresh or fresh == self.token:
                    return False
                self.token = fresh
            return True


def ask_one(url: str, headers, prompt: str, max_tokens: int, timeout: float, max_attempts: int,
            post: Callable = requests.post, sleep: Callable = time.sleep, may_retry: Callable = lambda: True,
            deadline: float | None = None, clock: Callable = time.time) -> Reply:
    """One chat call with the prompt as the user message. No temperature is sent, as ai_query sends none.
    may_retry() is asked before retrying an attempt the server may have billed; False stops (the caller's cap).
    headers: a dict, or an Auth (a 401 then renews the token once and retries). deadline: no attempt starts after it, and
    no wait runs past it (the key is then NOT_ASKED_TIME); an attempt already sent finishes, within `timeout`."""
    auth = headers if isinstance(headers, Auth) else None
    body = {"messages": [{"role": "user", "content": prompt}], "max_tokens": max_tokens}
    lost, renewed = 0, False
    def pause(seconds: float) -> None:
        sleep(seconds if deadline is None else max(0.0, min(seconds, deadline - clock())))

    for attempt in range(1, max_attempts + 1):
        if deadline is not None and clock() >= deadline:
            return Reply(None, NOT_ASKED_TIME, lost_attempts=lost)
        headers = auth.headers() if auth else headers
        try:
            r = post(url, headers=headers, json=body, timeout=timeout)
            data = r.json() if r.status_code == 200 else None
        except (requests.ConnectTimeout, requests.exceptions.InvalidURL, requests.exceptions.MissingSchema) as e:
            billed, err = False, e  # never sent
        except (requests.RequestException, ValueError) as e:  # read timeout, broken stream, garbled JSON: maybe billed
            billed, err = True, e
        else:
            billed, err = False, None
        if err is not None:
            lost += billed
            if attempt < max_attempts and (not billed or may_retry()):
                pause(_backoff(attempt))
                continue
            return Reply(None, repr(err)[:500], lost_attempts=lost)
        if r.status_code == 200:
            usage = (data.get("usage") if isinstance(data, dict) else None) or {}
            tin, tout = int(usage.get("prompt_tokens") or 0), int(usage.get("completion_tokens") or 0)
            choice = ((data.get("choices") if isinstance(data, dict) else None) or [{}])[0]
            text = (choice.get("message") or {}).get("content")
            if isinstance(text, list):  # some endpoints return content blocks
                text = "".join(b.get("text", "") for b in text if isinstance(b, dict))
            missing = usage.get("prompt_tokens") is None or usage.get("completion_tokens") is None
            done = dict(input_tokens=tin, output_tokens=tout, lost_attempts=lost, usage_missing=missing)
            # the 5.5 models reason before answering: a reply cut at max_tokens, filtered or left empty is an error
            reason = choice.get("finish_reason")
            if reason == "length":
                return Reply(None, f"cut at max_tokens ({max_tokens})", **done)
            if reason not in FINISHED:
                return Reply(None, f"finish_reason {reason}", **done)
            if not isinstance(text, str) or not text.strip():
                return Reply(None, "empty reply", **done)
            return Reply(text, None, **done)
        if r.status_code == 401 and auth and not renewed and attempt < max_attempts and auth.renew(headers):
            renewed = True  # an expired token: rejected before the model ran, so never billed
            continue
        if r.status_code == 429 and attempt < max_attempts:
            pause(_rate_limit_wait(attempt, (getattr(r, "headers", None) or {}).get("Retry-After")))
            continue
        if r.status_code in RETRYABLE and attempt < max_attempts:
            pause(_backoff(attempt))
            continue
        return Reply(None, f"HTTP {r.status_code}: {r.text[:500]}", lost_attempts=lost)
    return Reply(None, "no attempt made", lost_attempts=lost)


def ask(host: str, token, endpoint: str, items: Iterable[tuple], max_tokens: int | None = None, parallel: int = 16,
        cap_usd: float | None = None, timeout: float = 180.0, max_attempts: int = 6,
        post: Callable = requests.post, sleep: Callable = time.sleep, deadline: float | None = None,
        clock: Callable = time.time) -> tuple[dict[str, Reply], Spend]:
    """[(key, prompt)] or [(key, prompt, max_tokens)] -> ({key: Reply}, Spend). A key the cap stops is answered NOT_ASKED,
    and one not started by `deadline` (epoch seconds) NOT_ASKED_TIME (errors, as ai_query's failed rows are), so the caller
    can write every answer it got and then fail the run on what was left. token: a string, or a function that fetches it
    (a 401 then fetches it again)."""
    if endpoint not in PRICES:
        raise ValueError(f"no list price for {endpoint}: add it to PRICES before calling it")
    url = f"{host.rstrip('/')}/serving-endpoints/{endpoint}/invocations"
    auth = token if isinstance(token, Auth) else Auth(token)
    spend = Spend(cap_usd)
    items = [(i[0], i[1], int(i[2]) if len(i) > 2 else max_tokens) for i in items]
    if len({k for k, _, _ in items}) != len(items):
        raise ValueError("duplicate keys")
    if any(m is None for _, _, m in items):
        raise ValueError("each item needs a max_tokens, or pass one for all")

    def one(key: str, prompt: str, max_tokens: int) -> tuple[str, Reply]:
        if not isinstance(prompt, str) or not prompt.strip():
            return key, Reply(None, "empty prompt")
        if deadline is not None and clock() >= deadline:
            return key, Reply(None, NOT_ASKED_TIME)
        # a byte-level tokenizer never makes more tokens than the text has UTF-8 bytes: a true worst case, CJK text included
        worst = cost(endpoint, len(prompt.encode("utf-8")) + TEMPLATE_TOKENS, max_tokens)
        if not spend.reserve(worst, deadline=deadline, clock=clock):
            return key, Reply(None, NOT_ASKED_TIME if deadline is not None and clock() >= deadline else NOT_ASKED)
        held = [worst]  # one worst case per attempt that may bill: the first, and each retry after a maybe-billed attempt

        def may_retry() -> bool:
            if spend.reserve(worst, extra=True):
                held.append(worst)
                return True
            return False

        rep, billed = None, None
        try:
            rep = ask_one(url, auth, prompt, max_tokens, timeout, max_attempts, post, sleep, may_retry, deadline, clock)
            billed = (worst if rep.usage_missing else cost(endpoint, rep.input_tokens, rep.output_tokens)) \
                + rep.lost_attempts * worst
        except Exception as e:  # one bad call never costs the step its other answers
            rep = Reply(None, f"helper error: {e!r}"[:500])
        finally:  # settled even on KeyboardInterrupt and the like, so no waiter is left on a call that ended
            billed = sum(held) if billed is None else billed
            spend.settle(sum(held), billed, rep is not None and rep.error is None)
        rep.usd = billed
        return key, rep

    with ThreadPoolExecutor(max(1, parallel)) as ex:
        out = dict(ex.map(lambda kpm: one(*kpm), items))
    return out, spend


def answer_step(host: str, token, rows: Iterable[dict], parallel: int = 16, cap_usd: float | None = None,
                ask_fn: Callable = ask, deadline: float | None = None) -> tuple[list[dict], dict]:
    """One step's asks, rows of {key, endpoint, prompt, max_tokens}, answered per token under one cap for the whole step
    (rows may use several endpoints: one pool each, in turn; each row keeps its own max_tokens). Returns reply rows of
    {key, endpoint, result, error, input_tokens, output_tokens, usd} and a summary with the count the cap or the deadline
    left unasked."""
    groups: dict[str, list[tuple[str, str, int]]] = {}
    rows = list(rows)
    if len({r["key"] for r in rows}) != len(rows):
        raise ValueError("duplicate keys in the step")
    for r in rows:
        groups.setdefault(r["endpoint"], []).append((r["key"], r["prompt"], int(r["max_tokens"])))
    auth = token if isinstance(token, Auth) else Auth(token)  # one token for the step, renewed for all on a 401
    replies, spent, left = [], 0.0, cap_usd
    for endpoint, items in sorted(groups.items()):
        out, spend = ask_fn(host, auth, endpoint, items, None, parallel=parallel, cap_usd=left, deadline=deadline)
        spent += spend.spent
        left = None if cap_usd is None else max(0.0, cap_usd - spent)
        for key, rep in out.items():
            replies.append({"key": key, "endpoint": endpoint, "result": rep.reply, "error": rep.error,
                            "input_tokens": rep.input_tokens, "output_tokens": rep.output_tokens,
                            "usd": rep.usd if rep.usd is not None else cost(endpoint, rep.input_tokens, rep.output_tokens)})
    summary = {"asks": len(replies), "answered": sum(r["error"] is None for r in replies),
               "not_asked": sum(r["error"] in (NOT_ASKED, NOT_ASKED_TIME) for r in replies),
               "failed": sum(r["error"] not in (None, NOT_ASKED, NOT_ASKED_TIME) for r in replies),
               "input_tokens": sum(r["input_tokens"] for r in replies), "output_tokens": sum(r["output_tokens"] for r in replies),
               "usd": round(spent, 6)}
    return replies, summary
