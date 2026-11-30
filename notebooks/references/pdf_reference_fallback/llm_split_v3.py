"""Fallback v3 (oxjob #2354): heading cut (fallback.py, v2's region finder) + Claude Haiku 5.5 splits the region.

v1/v2 split the glued text with rules and failed the pre-registered string bar (about 68-87% of strings one whole
reference vs 90%). GROBID's TEI has no line breaks or coordinates, so a rule can't see where a reference starts; a
small model reading the text can. The model only splits and drops non-reference text: every string it returns must be
found in the region (words in order, a few skipped spans allowed for a glued page header), or it is dropped.

    llm_split.py --eval TEI_DIR [--ids FILE] [--half dev|test|all] --out OUT.json [--conc 16]
"""
import argparse, asyncio, glob, hashlib, json, os, re, sys, time
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fallback as fb  # noqa: E402

VERSION = "v3.0"
MODEL = "claude-haiku-5-5"
PRICE = (0.10, 0.50)  # $/M tokens in, out (prompts under 100K tokens)
MAX_REGION = 40000

SYSTEM = """You split the bibliography of a scholarly article into its individual references.

You get the text a PDF parser extracted after the article's bibliography heading (DAFTAR PUSTAKA, Список литературы, \
Referencias, 参考文献 ...). The parser lost the line breaks, so references run into each other, and the text can \
also hold things that are not references: running page headers and footers, page numbers, figure or table text, \
footnotes, body text, abstracts, keywords, received/accepted dates, author biographies, licence lines, or the start \
of another article.

Return every reference in the list, in order, one string per reference:
- Copy each reference exactly as it is printed in the text, character for character. Never correct, translate, \
complete, reformat or reorder anything.
- A reference ends where the next one begins. Use every cue: a number or bullet, a new author name at the start \
of an alphabetical list, a year right after the names, the shape of the previous entries.
- If a page header, page number or footnote is glued into the middle of a reference, leave that piece out and keep \
the rest of the reference.
- Leave out everything that is not a reference. Do not attach body text, a table, an abstract or a date to a \
reference.
- If the text holds no reference list at all, return an empty list."""

SCHEMA = {
    "type": "object",
    "properties": {"references": {"type": "array", "items": {"type": "string"}}},
    "required": ["references"],
    "additionalProperties": False,
}


def region_for(root):
    """The bibliography region of a TEI with no listBibl entries, or None. v2's finder (fallback.py), unchanged."""
    if fb.has_listbibl(root):
        return None
    text_el = root.find(f".//{fb.TEI}text")
    if text_el is None:
        return None
    blocks, figs = [], []
    fb._blocks(text_el, blocks, figs)
    text = "\n".join(t for _, t in blocks)
    regions = [fb._find_region(text)] + [f.lstrip(" \t\n.,;:-–—•·") for f in figs if f]
    regions = [r for r in regions if r and len(r) >= 60]
    if not regions:
        return None
    return max(regions, key=lambda r: len(fb._CITE.findall(r)))[:MAX_REGION]


def _norm(s):
    return " ".join(s.split())


def found_in(ref, region_norm, max_chunks=4, max_gap=400):
    """True when ref's text sits in the region in order, as at most `max_chunks` pieces with gaps of at most
    `max_gap` chars between them (a page header the model dropped). Guards against rewritten or invented text."""
    s = _norm(ref)
    if not s:
        return False
    if s in region_norm:
        return True
    pos, cur, chunks = 0, None, 0
    while pos < len(s):
        lo, hi, best = 1, len(s) - pos, None
        while lo <= hi:  # longest prefix of s[pos:] found at or after cur
            mid = (lo + hi) // 2
            j = region_norm.find(s[pos:pos + mid], cur or 0)
            if j >= 0 and (cur is None or j - cur <= max_gap):
                best, lo = (mid, j), mid + 1
            else:
                hi = mid - 1
        if best is None:
            return False
        n, j = best
        if n < 8 and pos + n < len(s):
            return False
        chunks += 1
        if chunks > max_chunks:
            return False
        pos += n
        cur = j + n
        while pos < len(s) and s[pos] == " ":
            pos += 1
    return True


_BIDI = re.compile(r"[‎‏‪-‮⁦-⁩]")
_TOK = re.compile(r"\w+")


def _near_span(s, rn, min_ratio=0.92):
    """The region's own text for a string the model copied with a few characters changed (an OCR '•' read as a quote,
    a stray letter dropped): anchor on its first and last 20 chars, take the printed span between them, keep it when
    it is at least `min_ratio` similar. Returns the printed text, never the model's."""
    import difflib
    if len(s) < 40:
        return None
    head, tail = s[:20], s[-20:]
    i = rn.find(head)
    while i >= 0:
        j = rn.find(tail, i + len(head), i + int(len(s) * 1.3) + 40)
        if j >= 0:
            span = rn[i:j + len(tail)]
            if difflib.SequenceMatcher(None, s, span, autojunk=False).ratio() >= min_ratio:
                return span
        i = rn.find(head, i + 1)
    return None


def _same_words(s, region_tokens, slack=1.3):
    """True when every word of s comes from one stretch of the region no longer than `slack` times s (right-to-left
    scripts: PDF text often holds an Arabic reference's words in visual order, and the model returns them in reading
    order). No new words allowed. shortcut: O(region words x window) slide; fine for regions under ~10K words."""
    from collections import Counter
    m = _TOK.findall(_BIDI.sub("", s))
    if len(m) < 3:
        return False
    need, w = Counter(m), int(len(m) * slack) + 3
    have, missing = Counter(), sum(need.values())
    for i, t in enumerate(region_tokens):
        if need[t] and have[t] < need[t]:
            missing -= 1
        have[t] += 1
        if i >= w:
            o = region_tokens[i - w]
            have[o] -= 1
            if need[o] and have[o] < need[o]:
                missing += 1
        if missing == 0:
            return True
    return False


def locate(ref, rn, region_tokens):
    """The string to keep for one model reference, or None when it isn't in the region: as printed (exact or in
    pieces around a dropped page header), the printed span for a near copy, or the model's word order when the
    words all come from one stretch of the region."""
    s = _norm(ref)
    if found_in(s, rn):
        return s
    span = _near_span(s, rn)
    if span:
        return span
    if _same_words(s, region_tokens):
        return s
    return None


def finish(region, raw_refs):
    """Clean, check and gate the model's strings: the same output rules as v1/v2 (3+ strings, 60% with a year/DOI/URL)."""
    rn = _norm(region)
    rtok = _TOK.findall(_BIDI.sub("", rn))
    kept, dropped = [], 0
    for r in raw_refs:
        r = locate(r, rn, rtok)
        if r is None:
            dropped += 1
            continue
        c = fb._clean(r)
        if 15 <= len(c) <= 1500 and any(ch.isalpha() for ch in c):
            kept.append(c)
    if len(kept) < 3 or sum(1 for r in kept if fb._CITE.search(r)) < 0.6 * len(kept):
        return [], dropped
    return kept, dropped


async def split(client, region, effort="low"):
    r = await client.messages.create(
        model=MODEL, max_tokens=32000, system=SYSTEM,
        output_config={"effort": effort, "format": {"type": "json_schema", "schema": SCHEMA}},
        messages=[{"role": "user", "content": region}])
    if r.stop_reason != "end_turn":
        return None, r.usage, r.stop_reason
    txt = "".join(b.text for b in r.content if b.type == "text")
    return json.loads(txt)["references"], r.usage, "ok"


def main():
    import anthropic
    ap = argparse.ArgumentParser()
    ap.add_argument("--eval", required=True)
    ap.add_argument("--ids")
    ap.add_argument("--half", choices=["dev", "test", "all"], default="all")
    ap.add_argument("--out", required=True)
    ap.add_argument("--conc", type=int, default=16)
    ap.add_argument("--effort", default="low")
    a = ap.parse_args()
    files = sorted(glob.glob(os.path.join(a.eval, "*.xml")))
    if a.ids:
        keep = set(open(a.ids).read().split())
        files = [f for f in files if os.path.basename(f)[:-4] in keep]
    prev = json.load(open(a.out)) if os.path.exists(a.out) else {}
    todo = []
    for f in files:
        wid = os.path.basename(f)[:-4]
        h = int(hashlib.sha1(wid.encode()).hexdigest()[:8], 16) % 2
        if a.half == "dev" and h != 0 or a.half == "test" and h != 1:
            continue
        if wid in prev and prev[wid].get("version") == VERSION and prev[wid].get("status") != "error":
            continue
        try:
            root = ET.fromstring(open(f, encoding="utf-8").read())
        except ET.ParseError:
            prev[wid] = {"version": VERSION, "status": "bad_xml", "refs": []}
            continue
        reg = region_for(root)
        if reg is None:
            prev[wid] = {"version": VERSION, "status": "listbibl" if fb.has_listbibl(root) else "no_region", "refs": []}
            continue
        todo.append((wid, reg))
    key = os.environ.get("ANTHROPIC_API_KEY") or os.environ["CLAUDE_API_KEY"]
    client = anthropic.AsyncAnthropic(api_key=key, max_retries=6, timeout=300.0)
    sem = asyncio.Semaphore(a.conc)
    tok = [0, 0]

    async def one(wid, reg):
        async with sem:
            try:
                raw, usage, st = await split(client, reg, a.effort)
            except Exception as e:  # noqa: BLE001 - recorded as its own class, never as "no list"
                prev[wid] = {"version": VERSION, "status": "error", "error": repr(e)[:200], "refs": []}
                return
            tok[0] += usage.input_tokens
            tok[1] += usage.output_tokens
            if raw is None:
                prev[wid] = {"version": VERSION, "status": st, "refs": [], "region": reg}
                return
            refs, dropped = finish(reg, raw)
            prev[wid] = {"version": VERSION, "status": "ok", "refs": refs, "n_model": len(raw),
                         "n_unfound": dropped, "region": reg, "raw": raw}

    async def run():
        await asyncio.gather(*(one(w, r) for w, r in todo))

    t0 = time.time()
    asyncio.run(run())
    json.dump(prev, open(a.out, "w"), ensure_ascii=False, indent=0)
    sel = [v for k, v in prev.items() if a.half == "all" or
           (int(hashlib.sha1(k.encode()).hexdigest()[:8], 16) % 2) == (0 if a.half == "dev" else 1)]
    fired = sum(1 for v in sel if len(v["refs"]) >= 3)
    from collections import Counter
    print(f"{fired}/{len(sel)} fire ({100 * fired / max(len(sel), 1):.1f}%), strings {sum(len(v['refs']) for v in sel)}; "
          f"called {len(todo)} in {time.time() - t0:.0f}s, tokens in {tok[0]:,} out {tok[1]:,} "
          f"(${tok[0] * PRICE[0] / 1e6 + tok[1] * PRICE[1] / 1e6:.3f}); status {dict(Counter(v['status'] for v in sel))}; "
          f"unfound strings {sum(v.get('n_unfound', 0) for v in sel)}")


if __name__ == "__main__":
    main()
