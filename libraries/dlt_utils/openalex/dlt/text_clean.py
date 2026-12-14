"""Shared text cleaning for work titles + abstracts (oxjob #807).

Three corruptions are repaired in one idempotent pass, applied at ingest so every
provenance is cleaned consistently and a full Silver reparse cleans the corpus at rest:

  1. HTML entities        `Universit&eacute;`  -> `Université`   (repos/JATS never decode)
  2. Mojibake             `UniversitÃ©`         -> `Université`   (double-encoded UTF-8; #801 core)
  3. HTML tags            `<i>E. coli</i>`      -> `E. coli`      (strip ALL tags; Jason 2026-08-18)

Order matters. Entity-decode and mojibake-repair are iterated together to a fixpoint
because either can reveal the other (an entity-encoded mojibake byte `&Atilde;&copy;`
decodes to `Ã©` which must then be repaired; a double-encoded `&amp;eacute;` needs two
decode rounds). Tags are stripped LAST, after all decoding, so an entity-encoded payload
(`&lt;script&gt;`) is first turned into a real tag and then removed -> the output is inert
(this is the XSS defense: strip-all-tags means no executable markup can survive).

The mojibake core (`repair_mojibake`) is ported verbatim from the `openalex.common.repair_mojibake`
UC UDF built by oxjob #801 (restricted-lead signature, strict whole-string round-trip, least-bad
codec among latin-1/cp1252/iso-8859-2/cp1250, fixpoint <= MAX_ROUNDS, never emits U+FFFD; 95.3%
repair / 0 FP on #801's 3K-string corpora). Keep this in sync with that UDF — the RLIKE gate and
the repair must agree across call sites (walden CLAUDE.md).

All functions are pure Python (no Spark) so they unit-test without a cluster, and idempotent so
`clean_abstract_text` can be applied twice on the abstract path without drift.
"""

import html
import html.entities
import re
import unicodedata

# Iterate decode+repair to a fixpoint; deeper than either corruption is observed
# nested (double-encoded entities ~2, mojibake ~5) so a clean input converges fast.
_MAX_CLEAN_ROUNDS = 6


# --------------------------------------------------------------------------- #
# Mojibake repair — ported verbatim from openalex.common.repair_mojibake (#801)
# --------------------------------------------------------------------------- #

_MAX_ROUNDS = 4  # corpus has strings mojibaked up to ~5 levels deep; each round strictly shrinks

# unified latin-1 + cp1252 reverse map: chars <= U+00FF map to their own codepoint
# (latin-1); cp1252's specials (> U+00FF) map to the 0x80-0x9F byte cp1252 decoded them from.
_CP1252_REV = {}
for _b in range(0x80, 0xA0):
    try:
        _CP1252_REV[bytes([_b]).decode("cp1252")] = _b
    except UnicodeDecodeError:
        pass  # 0x81 0x8D 0x8F 0x90 0x9D are undefined in cp1252

# Core leads: chars whose latin-1 byte is a UTF-8 lead byte for scripts that occur in real text.
_CORE_LEADS_2 = set("ÃÂÄÅÌÎÏÐÑ")  # Ì (CC) covers NFD combining-mark mojibake ("MuÌnster")
# Peripheral leads: may participate in repair but never trigger it alone (kills the
# Ö/Ü + typographic-NBSP legit-text corruption risk).
_PERIPHERAL_LEADS_2 = set("ÆÇÒÓÔÕÖØÙÚÛÜ")


def _is_cont(ch):
    """Char maps (via unified map) to a UTF-8 continuation byte 0x80-0xBF?"""
    cp = ord(ch)
    if 0x80 <= cp <= 0xBF:
        return True
    return _CP1252_REV.get(ch, 0) >= 0x80  # cp1252 specials are all 0x80-0x9F


def _detect(s):
    """True if s contains at least one CORE mojibake sequence (latin-1/cp1252 read)."""
    if not s:
        return False
    n = len(s)
    for i, ch in enumerate(s):
        if ch in _CORE_LEADS_2 and i + 1 < n and _is_cont(s[i + 1]):
            return True
        if ch == "â" and i + 2 < n and _is_cont(s[i + 1]) and _is_cont(s[i + 2]):
            return True
        cp = ord(ch)
        # 3-byte leads à-á ã-ï (skip â handled above) need two continuations, at least one
        # not NBSP: legit "Umeå\xa0\xa0University" is byte-valid UTF-8 for a rare CJK char.
        if (0xE0 <= cp <= 0xEF and cp != 0xE2 and i + 2 < n
                and _is_cont(s[i + 1]) and _is_cont(s[i + 2])
                and not (s[i + 1] == "\xa0" and s[i + 2] == "\xa0")):
            return True
        # 4-byte leads ð-ô need three continuations (same NBSP rule)
        if (0xF0 <= cp <= 0xF4 and i + 3 < n
                and _is_cont(s[i + 1]) and _is_cont(s[i + 2]) and _is_cont(s[i + 3])
                and not (s[i + 1] == s[i + 2] == s[i + 3] == "\xa0")):
            return True
    return False


def _fallback_signature(s, codec):
    """True if s carries a DISTINCTIVE lead+continuation pair under a Central-European
    single-byte codec (ISO-8859-2 / cp1250): UTF-8 lead bytes C3/C4/C5 decode to Ă/Ä/Ĺ there.
    'Distinctive' = the lead char maps to a byte != its own codepoint, so only that codec's
    read produces it — without this, latin2's É (0xC9, == latin-1) reopens the
    'UNIVERSITÉ\\xa0PARIS' trap the core detector closed."""
    if not s:
        return False

    def byte_of(ch):
        try:
            return ch.encode(codec)[0]
        except (UnicodeEncodeError, IndexError):
            return None

    n = len(s)
    for i, ch in enumerate(s):
        b = byte_of(ch)
        if b is not None and 0xC2 <= b <= 0xDF and b != ord(ch) and i + 1 < n:
            b2 = byte_of(s[i + 1])
            if b2 is not None and 0x80 <= b2 <= 0xBF:
                return True
    return False


def _to_bytes_unified(s):
    out = bytearray()
    for ch in s:
        cp = ord(ch)
        if cp <= 0xFF:
            out.append(cp)
        else:
            b = _CP1252_REV.get(ch)
            if b is None:
                return None
            out.append(b)
    return bytes(out)


def _validate(s, raw):
    if raw is None:
        return None
    try:
        fixed = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return None
    if len(fixed) >= len(s) or "�" in fixed:
        return None
    return fixed


def _badness(s):
    """Count of chars implausible in repaired text (symbols, controls); picks among codec
    candidates — a wrong-codec 'repair' that still validates leaves stray symbols."""
    score = 0
    for ch in s:
        if ch in "\n\r\t":
            continue
        cat = unicodedata.category(ch)
        if cat.startswith("C"):
            score += 3
        elif cat.startswith("S"):
            score += 1
    return score


def _repair_once(s):
    """One round of repair, or None if not repairable. All candidate codecs are tried and the
    least-bad validated result wins (iso-8859-2/cp1250 signatures overlap; wrong codec can still
    yield valid-UTF-8 garbage, so first-match is unsafe)."""
    candidates = []
    if _detect(s):
        fixed = _validate(s, _to_bytes_unified(s))
        if fixed is not None:
            candidates.append(fixed)
    for codec in ("iso-8859-2", "cp1250"):
        if _fallback_signature(s, codec):
            try:
                raw = s.encode(codec, errors="strict")
            except UnicodeEncodeError:
                continue
            fixed = _validate(s, raw)
            if fixed is not None:
                candidates.append(fixed)
    if not candidates:
        return None
    return min(candidates, key=_badness)  # ties keep candidate order (min is stable)


def _fix_bare_c1(s):
    """Map surviving C1 controls (U+0080-U+009F) to their cp1252 chars."""
    if not any(0x80 <= ord(ch) <= 0x9F for ch in s):
        return s
    out = []
    for ch in s:
        if 0x80 <= ord(ch) <= 0x9F:
            try:
                ch = bytes([ord(ch)]).decode("cp1252")
            except UnicodeDecodeError:
                pass  # 0x81 0x8D 0x8F 0x90 0x9D undefined -> keep
        out.append(ch)
    return "".join(out)


def repair_mojibake(s):
    """Repair mojibake in s; returns s unchanged if not confidently repairable."""
    if not s:
        return s
    # oxjob #881: pure-ASCII text cannot contain mojibake -- skip the per-character detectors
    # (single C-level check; ~50% of abstracts, ~68% of titles). The broader trigger-lead regex
    # gate from b81da17e stays OUT pending a repro of the at-scale worker crash it shipped with.
    if s.isascii():
        return s
    cur = s
    for _ in range(_MAX_ROUNDS):
        nxt = _repair_once(cur)
        if nxt is None:
            break
        cur = nxt
    if cur is not s:
        cur = _fix_bare_c1(cur)
    return cur


# --------------------------------------------------------------------------- #
# HTML entities + tags
# --------------------------------------------------------------------------- #

def decode_entities(s):
    """Decode HTML entities (named `&eacute;`, decimal `&#233;`, hex `&#xe9;`), iterating for
    double-encodings (`&amp;eacute;` -> `&eacute;` -> `é`). One `html.unescape` pass resolves
    every entity in the string; a second pass catches a layer that the first revealed."""
    if not s:
        return s
    for _ in range(_MAX_CLEAN_ROUNDS):
        nxt = html.unescape(s)
        if nxt == s:
            break
        s = nxt
    return s


# A tag-SHAPED span is `<` or `</`, an element name (optionally `prefix:`), then either `>` at once or
# whitespace / `/` and attribute text up to the next `>`, with no `<` inside. Requiring the name to
# end at whitespace, `/` or `>` already keeps "30<Rλ<130", "CK<RSA<RS" and "p < 0.05 > 0" out.
#
# Tag-shaped is NOT enough to be markup (oxjob #1928). After entities are decoded, a literal
# less-than before a letter is common in real text: "(<I00 days old)", "(<age 25 years)", "<LOD",
# "<VGPR", angle-quoted titles ("Film <The Throne>(2015)", "<Hygrophila phlomoides> Nees"). The
# old rule stripped every `<`+letter up to the next `>` (or the end of the text), and cut a median
# 17 words from ~24K Crossref abstracts alone. So a span is removed only when it IS markup:
# `_decide` below. The trailing pattern catches a tag truncated by a length cap ("... an <i").
_TAG_NAME_PATTERN = r"[A-Za-z][A-Za-z0-9._-]*(?::[A-Za-z_][A-Za-z0-9._-]*)?"
_TAG_SHAPED_RE = re.compile(r"<(/?)(" + _TAG_NAME_PATTERN + r")((?:[\s/][^<>]*)?)>")
# A length cap can also cut a tag inside its prefix: "... D T</mml:".
_TRAILING_TAG_SHAPED_RE = re.compile(r"<(/?)(" + _TAG_NAME_PATTERN + r":?)((?:[\s/][^<>]*)?)$")

# Well-formed attribute text: `name`, `name=value`, `name="v"`, `name='v'`, separated by
# whitespace or `/` (browsers read `<svg/onload=...>` that way). An unquoted value runs to the next
# whitespace, as in the HTML tokenizer; letting it stop at a `/` instead makes the pattern ambiguous
# and its backtracking exponential on "x=a/b=a/b=..." (one such string stalls a Spark task).
_ATTRS_RE = re.compile(
    r"""(?:[\s/]+[A-Za-z_:@][-A-Za-z0-9_:.@]*(?:\s*=\s*(?:"[^"]*"|'[^']*'|[^\s"'<>`]+(?=\s|\Z)))?)*[\s/]*"""
)
# Anything that could run code if a consumer ever rendered the text as HTML: an event handler (the
# HTML ones by name, so prose like "one = 5" or "onset=" is not one) or a script URL. A tag-shaped span
# carrying one is always removed, whatever its name (#807 inertness).
_ACTIVE_ATTR_RE = re.compile(
    r"(?i)(?:^|[\s/\"'])on(?:abort|activate|afterprint|animation[a-z]*|auxclick|before[a-z]+|begin|blur|"
    r"cancel|canplay[a-z]*|change|click|close|contextmenu|copy|cuechange|cut|dblclick|drag[a-z]*|drop|"
    r"durationchange|emptied|end|ended|error|focus[a-z]*|formdata|fullscreen[a-z]*|hashchange|input|"
    r"invalid|key[a-z]+|load[a-z]*|message[a-z]*|mouse[a-z]+|offline|online|page[a-z]+|paste|pause|"
    r"play[a-z]*|pointer[a-z]+|popstate|progress|ratechange|repeat|reset|resize|scroll[a-z]*|search|"
    r"securitypolicyviolation|seek[a-z]+|select[a-z]*|show|slotchange|stalled|storage|submit|suspend|"
    r"timeupdate|toggle|touch[a-z]+|transition[a-z]+|unhandledrejection|unload|volumechange|waiting|"
    r"webkit[a-z]+|wheel|zoom)\s*=|javascript:|vbscript:|data:\s*text/html"
)
# What a browser would read as a tag: `<` + letter (or `</` + letter) up to the next `>`, `<` included.
# Text the rules above keep can still look like this ("(<I00 days old) ... p>0.05"); the last pass
# (`_disarm`) removes any such stretch that would arm the page (#807 inertness), and leaves the rest.
_BROWSER_TAG_START_RE = re.compile(r"</?([A-Za-z][^\s/>]*)")
# A tag cut off by a length cap, inside its attribute list: "<mml:mo st", "<span xml:lang", '<a href="ht'.
_PARTIAL_ATTRS_RE = re.compile(
    r"""(?:[\s/]+[A-Za-z_:@][-A-Za-z0-9_:.@]*(?:\s*=\s*(?:"[^"]*"?|'[^']*'?|[^\s"'<>`]*(?=\s|\Z)))?)*[\s/]*"""
)
_QUOTED_VALUE_RE = re.compile(r"=\s*[\"']")
# Some deposits arrive with every tag's brackets swapped: USP theses ">i<Pinus>/i<", IEEE
# "Rb>tex<$^+$>/tex<". A swapped CLOSING tag (`>/name<`) never occurs in prose, so where one is
# present, `>name<` / `>/name<` with that markup name are tags too.
_REVERSED_TAG_RE = re.compile(r">(/?)(" + _TAG_NAME_PATTERN + r")<")

# Removing a tag has to decide what the markup MEANT, because the two wrong answers fail in
# opposite directions and both are unsearchable:
#
#   `CO<sub>2</sub>`                  -> "CO 2"  splits one token into two   (must NOT add a space)
#   `outcomes.<h3>SIGNIFICANCE</h3>`  -> "…SIGNIFICANCE…" welds two words    (MUST add a space)
#
# So: character-level markup closes up, structural markup becomes a space. Both lists are drawn
# from the actual corpus — a tag census over the 6.6M corrupted abstracts in
# `abstracts_backfill_corrupt_stage` (oxjob #807, 2026-08-18), which is why odd non-standard
# spellings like Elsevier's `<inf>` (229K occurrences, means subscript) are here.

# Character-level: text formatting, and the math LEAF/GROUPING elements. Removing these must
# close up — `<mi>x</mi><mo>+</mo>` is the single expression `x+`, not `x +`.
_INLINE_TAGS = frozenset("""
    b i em strong u s strike small big span a code tt sub sup inf sc scp smallcaps sc-caps
    italic bold underline overline monospace roman sans-serif serif styled-content fixed-case
    mi mo mn ms mtext mspace mrow mfrac msqrt mroot msub msup msubsup munder mover
    munderover mmultiscripts mfenced mstyle mpadded mphantom menclose mprescripts none
""".split())

# Structural: the tag IS a boundary. Removing these must leave a space.
#
# Note where the math wrappers sit. `math`, `semantics`, `inline-formula`, `tex-math` and
# `annotation` are NOT character-level — they delimit a formula from the surrounding prose, or
# one *representation* of a formula from another. MathML routinely carries the same expression
# twice, once as presentation markup and once as a TeX `annotation`, so treating the wrapper as
# inline welds the two copies into a single junk token (`x+y` + `x+y` -> `x+yx+y`). Most of the
# corpus already has whitespace between these elements, which hides the problem — but ~4% does
# not (1,027 of 25,624 annotation-bearing rows in the staged corpus). Structural is never worse
# in the spaced case and strictly better in the unspaced one.
_BLOCK_TAGS = frozenset("""
    p br div hr h1 h2 h3 h4 h5 h6 li ul ol dl dt dd
    table thead tbody tfoot tr td th caption blockquote pre
    section article header footer aside nav figure figcaption
    sec title abstract list list-item disp-formula disp-quote disp-quote-attrib
    fig graphic media label boxed-text table-wrap body front back
    ref ref-list statement verse-group speech def-list def term
    math semantics annotation annotation-xml
    inline-formula inline-graphic tex-math tex etx alternatives formula chem-struct
    mtable mtr mtd
    lsdexception
""".split())


def _local_name(name):
    """`mml:msub` -> `msub`: the corpus carries the same element under many prefixes (`mml:mi` /
    `m:mi` / `mi`, `jats:p` / `jats1:p` / `ns4:p` / `p`), so names are compared without one."""
    return name.lower().rsplit(":", 1)[-1]


def _tag_replacement(name):
    """A space, unless the tag is character-level markup. Unknown tags default to a space:
    splitting a token leaves two real, searchable words, whereas welding two words together
    creates a junk token that matches nothing and is invisible in QA."""
    return "" if _local_name(name) in _INLINE_TAGS else " "


# oxjob #2751: publishers often deposit an emphasised word with no space around its tags, so the tags are the only
# boundary: 'the<i>Nocardia</i>spp.', 'THE<i>IN VITRO</i>ERYTHROCYTE'. Such a tag, with a letter on both sides, becomes a
# space. It still closes up when the emphasised text has under 3 letters ('K<i>m</i>', '<i>p</i>K<i>a</i>'), after a
# drop capital (a lone capital other than A or I, then lower case inside: 'S<i>cientific</i>'), before a lone plural
# 's' ('Pointe</i>s'), and between letters of scripts written without spaces. A lone capital after the tag is a word
# ('bicolor</i>L.', 'coli</i>O157'), so gene and enzyme names italicised in part read 'rbc L', 'Pst I'.
_EMPHASIS_TAGS = frozenset("i b em strong u italic bold".split())


def _spaced_letter(c):
    """A letter of a script written with spaces between words (Latin, Greek, Cyrillic and their extensions)."""
    o = ord(c)
    return c.isalpha() and (o < 0x0590 or 0x1E00 <= o <= 0x1FFF)


def _emphasis_spaces(s, spans, removed):
    """Indices (into spans) of removed emphasis tags that become a space (#2751). `removed` lists the indices of the
    spans this pass removes, in order."""
    pairs, open_by_name = [], {}
    for k in removed:
        m = spans[k]
        local = _local_name(m.group(2))
        if local not in _EMPHASIS_TAGS or m.group(3).strip() == "/":
            continue
        if m.group(1):
            if open_by_name.get(local):
                pairs.append((open_by_name[local].pop(), k))
        else:
            open_by_name.setdefault(local, []).append(k)
    if not pairs:
        return set()
    starts = {spans[k].start(): k for k in removed}
    ends = {spans[k].end(): k for k in removed}

    def left_of(k):
        pos = spans[k].start()
        while pos in ends:
            pos = spans[ends[pos]].start()
        return pos - 1

    def right_of(k):
        pos = spans[k].end()
        while pos in starts:
            pos = spans[starts[pos]].end()
        return pos

    # Letters of the text outside the removed tags, as a prefix count over positions in s.
    in_tag = bytearray(len(s))
    for k in removed:
        in_tag[spans[k].start():spans[k].end()] = b"\x01" * (spans[k].end() - spans[k].start())
    letters = [0]
    for ch, t in zip(s, in_tag):
        letters.append(letters[-1] + (1 if ch.isalpha() and not t else 0))

    spaced = set()
    for o, c in pairs:
        if letters[spans[c].start()] - letters[spans[o].end()] < 3:
            continue
        for k in (o, c):
            i, j = left_of(k), right_of(k)
            if i < 0 or j >= len(s) or not (_spaced_letter(s[i]) and _spaced_letter(s[j])):
                continue
            if k == c and s[j] == "s" and not (j + 1 < len(s) and s[j + 1].isalpha()):
                continue
            if (k == o and s[i].isupper() and s[i] not in "AI" and s[j].islower()
                    and not (i > 0 and (s[i - 1].isalpha() or s[i - 1] in "'\u2019"))):
                continue
            spaced.add(k)
    return spaced


# oxjob #2879: Wiley's small-caps tag `scp` (and the `smallcaps` / `sc-caps` spellings) closes up like any character-level
# tag, since it most often marks part of a word: a drop capital ('B<scp>odies</scp>', '<scp>D</scp>ouglas‐fir'), a word
# set in small caps after its first letter ('Integrative s<scp>ingle‐cell</scp> genomics', ZD 28986), a prefix
# ('c<scp>DNA</scp>', 'micro<scp>RNA</scp>s', '<scp>DN</scp>ase'). Before this it became a space ('s ingle‐cell').
# But Wiley also deposits it with no space between two words ('the<scp>UVB</scp>‐induced', '<scp>DNA</scp>damage'), so a
# small-caps tag with a letter on both sides becomes a space when the letters around it read as two words. Opening tag:
# the word to its left is a function word ('of', 'the', 'two') or 'a', or lower case, title case or a known word of 4+
# letters, or the small-caps text starts lower case after a 2+ letter word ('novel<scp>multi‐objective</scp>'); it
# closes up after a single letter (a drop capital or a one-letter prefix), a capitalised fragment ('At<scp>MYB</scp>',
# 'Glc<scp>NAc</scp>') and 'micro'. Closing tag: a space before a capital ('<scp>DNA</scp>Synthesis') or after lower
# case small-caps text ('multipoint</scp>clamped'), and after capitals before a lower-case word of 4+ letters or a
# function word ('<scp>COPD</scp>exacerbations'); it closes up before a plural 's', a single letter, and after a
# single small-caps letter ('<scp>A</scp>ustralians') unless a function word follows ('vitamin<scp>D</scp>and'). A
# closing tag that meets an opening one ('<scp>EU</scp><scp>R</scp>egistry') is a space. Checked against PubMed's
# title for the same DOI on 28,158 Crossref titles with such a tag: 97% of the tags and 95% of the titles spaced as
# PubMed spaces them (today 6% of the titles; closing every tag up, 79%).
_SMALL_CAPS_TAGS = frozenset("scp smallcaps sc-caps".split())
_SC_FUNCTION_WORDS = frozenset("""
    a an the of in on at to by for from with and or nor but as via into onto upon over under than versus vs among amongst
    between during after before against without within through throughout using its their our his her this that these
    those is are was were be been has have had does do did can may will how what not no toward towards across along
    around about above below beyond near per plus following including one two three four five six seven eight nine ten
    both each all some many several new
""".split())
_SC_CLOSING_FUNCTION_WORDS = frozenset("and of in or the is to for with as by at".split())
_SC_SHORT_WORDS = frozenset("type part time wide like free form gene cell case high vivo vitro situ".split())
_SC_FRAGMENTS = frozenset(["micro"])


def _small_caps_spaces(text, marks):
    """Positions in `text` (the tag-free output) where a removed small-caps tag becomes a space (#2879). `marks` lists
    (position, kinds) in order, one per place a small-caps tag was removed, kinds holding 'o' (opening) and 'c'
    (closing) for the tags removed there."""
    positions = {p for p, _ in marks}
    spaced = set()

    def run_right(i):          # letters from i, up to a non-letter or the next tag site
        j = i
        while j < len(text) and text[j].isalpha() and (j == i or j not in positions):
            j += 1
        return text[i:j]

    def run_left(j, stops):    # letters ending at j, back to a non-letter or a tag site in `stops`
        i = j
        while i > 0 and text[i - 1].isalpha() and (i == j or i not in stops):
            i -= 1
        return text[i:j], i

    for p, kinds in marks:
        if not 0 < p < len(text):
            continue
        a, b = text[p - 1], text[p]
        if not (_spaced_letter(b) or b.isdigit()):
            continue
        if a in ",;:?!" or (a == "." and b.isalpha()):
            spaced.add(p)                       # 'diagnosis?<scp>A</scp>comparison': the deposit's missing space
            continue
        if not (_spaced_letter(a) or a.isdigit()):
            continue
        right = run_right(p)
        if "o" in kinds and "c" in kinds:
            sp = bool(right)                    # '<scp>EU</scp><scp>R</scp>egistry'
        elif kinds[0] == "o":
            # The word on the left runs back through earlier tag sites that closed up ('<scp>S</scp>outh' + '<scp>A').
            word, start = run_left(p, spaced)
            before = text[start - 1] if start > 0 else ""
            inner = right                       # the small-caps text's first letters
            low = word.lower()
            if not word or before.isdigit():
                sp = len(inner) >= 2            # after a number or code: '43<scp>SLE</scp>', 'T1ρ<scp>MRI</scp>', '3<scp>D</scp>'
            elif word == "a" or (word == "s" and before in "'’"):
                sp = True                       # 'a<scp>UK</scp>', "Almutairi's<scp>C</scp>ritical"
            elif len(word) == 1:
                sp = False                      # drop capital or one-letter prefix: 'B<scp>odies', 'c<scp>DNA'
            elif low in _SC_FUNCTION_WORDS:
                sp = True
            elif inner[:1].islower():
                sp = True                       # 'novel<scp>multi‐objective'
            elif low in _SC_FRAGMENTS:
                sp = False                      # 'micro<scp>RNA</scp>s'
            elif low in _SC_SHORT_WORDS:
                sp = True                       # 'Type<scp>II</scp>'
            elif word.isupper():
                sp = False                      # 'ATP<scp>ase' style acronym runs
            else:
                sp = len(word) >= 5             # 'Cellular<scp>RNA' vs 'si<scp>RNA', 'At<scp>MYB'
        else:
            inner, start = run_left(p, positions)   # the small-caps text's last letters
            coded = not inner or (start > 0 and text[start - 1].isdigit())
            if not right:
                sp = False                      # a digit follows: '<scp>CD</scp>4'
            elif right == "s" or len(right) == 1 and not right.isupper():
                sp = False                      # plural '<scp>RNA</scp>s', '<scp>PPAR</scp>γ'
            elif coded:
                sp = True                       # after a number or code: '<scp>VEGFR2</scp>expression', '<scp>3D</scp>electron'
            elif len(inner) == 1:
                sp = len(right) >= 2 and right in _SC_CLOSING_FUNCTION_WORDS   # '<scp>A</scp>ustralians' vs 'D</scp>and'
            elif right[:1].isupper():
                sp = True                       # '<scp>DNA</scp>Synthesis'
            elif len(right) == 1:
                sp = False
            elif inner.isupper():
                sp = len(right) >= 4 or right.lower() in _SC_FUNCTION_WORDS  # '<scp>COPD</scp>exacerbations', '<scp>DN</scp>ase'
            else:
                sp = True                       # 'multipoint</scp>clamped'
        if sp:
            spaced.add(p)
    return spaced


# Element names that are markup (oxjob #1928): the #807 census lists above, plus every HTML element
# (current and obsolete), MathML (presentation and the common content elements), the SVG elements
# that are not English words, the JATS / BITS / NLM tag set, DocBook and TEI inline names seen in
# deposits, and odd spellings found in deposits (Wiley `scp`, Bloomsbury `nestend`).
_MARKUP_NAMES = _INLINE_TAGS | _BLOCK_TAGS | frozenset("""
    abbr acronym address applet area audio base basefont bdi bdo bgsound blink button canvas center
    cite col colgroup data datalist del details dfn dialog dir embed fieldset font form frame frameset
    head hgroup html iframe img input ins isindex kbd keygen legend link listing main map mark marquee
    menu menuitem meta meter multicol nextid nobr noembed noframes noscript object optgroup option
    output param picture plaintext progress q rb rp rt rtc ruby samp script search select slot source
    spacer style summary template textarea time track ul var video wbr xmp
    maction maligngroup malignmark merror mglyph mlabeledtr mlongdiv mscarries mscarry msgroup msline
    msrow mstack apply ci cn csymbol bvar lowlimit uplimit logbase
    svg tspan textpath defs clippath lineargradient radialgradient foreignobject polyline polygon
    abbrev-journal-title access-date ack addr-line aff aff-alternatives alt-text alt-title app-group
    article-categories article-id article-meta article-title article-version author-comment
    author-notes award-desc award-group award-id award-name block-alternatives chapter-title
    chem-struct-wrap citation-alternatives collab-alternatives compound-kwd compound-kwd-part
    compound-subject compound-subject-part conf-acronym conf-date conf-loc conf-name conf-num
    conf-sponsor conf-theme contrib contrib-group contrib-id copyright-holder copyright-statement
    copyright-year corresp custom-meta custom-meta-group data-title date-in-citation def-head def-item
    disp-formula-group element-citation elocation-id equation-count etal event-desc ext-link fig-count
    fig-group floats-group fn fn-group fpage front-stub funding-group funding-source funding-statement
    given-names glyph-data glyph-ref inline-media inline-supplementary-material institution-id
    institution-wrap issn-l issue-id issue-part issue-sponsor issue-title journal-id journal-meta
    journal-subtitle journal-title journal-title-group kwd kwd-group license-p long-desc lpage
    meta-name meta-value milestone-end milestone-start mixed-citation name-alternatives named-content
    nested-kwd nlm-citation object-id on-behalf-of open-access overline-end overline-start page-count
    page-range part-title person-group preformat principal-award-recipient principal-investigator
    private-char processing-meta pub-date pub-history pub-id publisher-loc publisher-name
    question-preamble question-wrap question-wrap-group ref-count related-article related-object
    resource-group resource-id resource-name resource-wrap restricted-by sec-meta self-uri series-text
    series-title sig-block std-organization string-conf string-date string-name sub-article subj-group
    supplementary-material support-description support-group support-source surname table-count
    table-wrap-foot table-wrap-group term-head textual-form time-stamp title-group trans-abstract
    trans-source trans-subtitle trans-title trans-title-group underline-end underline-start
    unstructured-kwd-group verse-line volume-id volume-issue-group volume-series word-count
    xref emph emphasis para subscript superscript ulink smallcaps sc-caps scp hi nestend doi
""".split())

# Markup names that are also everyday words, so an angle-quoted word in prose ("<Section>",
# "<Label>") is not mistaken for markup. These count as markup only in a text that already holds
# markup, or when closed later, self-closing, or carrying an attribute value.
_WORD_NAMES = frozenset("""
    abstract address alternatives annotation area article back body caption code def fig figure footer
    formula front header label legend list map media none picture ref section sec semantics source
    speech statement table term title track
""".split())
_MARKUP_ONLY_NAMES = _MARKUP_NAMES - _WORD_NAMES

# Namespace prefixes seen on tags in deposits. `prefix:local` with one of these is markup outright.
_MARKUP_PREFIXES = frozenset("""
    jats jats1 jats2 mml m math xlink xsi xs xml ali tei dc dcterms oasis ce ja sb ns ns0 ns1 ns2 ns3
    ns4 ns5 ns6 o w st1 v x xhtml html svg bits
""".split())

# Elements that run or reinterpret what follows them (scripts, plugins, raw-text parsing): removed
# even bare, so no parser trick can arm the text (#807 inertness).
_DANGEROUS_NAMES = frozenset("""
    script style iframe frame frameset object embed applet svg math noscript xmp plaintext noembed
    noframes template textarea title isindex keygen marquee img image
""".split())

_CONTEXT = object()  # `_decide` result for a word-named tag: markup only in a marked-up text


def _decide(m, closed_names):
    """Is one tag-shaped span markup? True (strip), False (text), or _CONTEXT (strip only when the
    text holds other markup)."""
    close, name, attrs = m.group(1), m.group(2), m.group(3)
    body = attrs.strip()
    if _ACTIVE_ATTR_RE.search(attrs):
        return True                      # inert output beats everything (#807)
    # Checked only where a rule reads it; the empty attribute text is always well formed.
    well_formed = body == "" or _ATTRS_RE.fullmatch(attrs) is not None
    if close:
        # `</name>`, `</p -->` (a commented-out tag): prose never closes an angle bracket. But IEEE's
        # "/spl" notation puts a less-than before a slash: "D(P/spl par/Q)</spl infin/. We ask ...>".
        return well_formed or body.strip("- ") == ""
    lname = name.lower()
    local = _local_name(name)
    if ":" in lname and (lname.split(":", 1)[0] in _MARKUP_PREFIXES or local in _MARKUP_NAMES):
        return True                      # `<jats:p>`, `<mml:mi>`, `<o:p>`
    if body == "/":
        return True                      # `<br/>`, `<lt/>`, `<lsdexception/>`
    if lname in closed_names or local in closed_names:
        return True                      # opened here, closed later: paired markup
    has_value = "=" in body
    if local in _DANGEROUS_NAMES:
        return well_formed or has_value
    if local in _MARKUP_ONLY_NAMES:
        # `<i>`, `<sub>`, `<span style="...">`; a malformed attribute list still counts when it
        # carries a quoted value (`<span style="font-size: 12pt;>`), but "<I (n=5) vs grade >" does not.
        return well_formed or _QUOTED_VALUE_RE.search(body) is not None
    if well_formed and has_value:
        return True                      # any name with an attribute value: `<foo bar="x">`
    if local in _WORD_NAMES and well_formed:
        return _CONTEXT                  # "<Section>" in prose stays; <sec> in a JATS abstract goes
    return False


def strip_tags(s):
    """Remove HTML/XML/JATS/MathML markup, leaving the inert text content.

    Character-level tags close up (`CO<sub>2</sub>` -> `CO2`, `S<span>ã</span>o` -> `São`);
    structural tags become a space (`a<br>b` -> `a b`, `<h3>METHODS</h3>` -> ` METHODS `), which
    is what the pre-#807 JATS handling did for every tag. Also removes a single unclosed tag left
    dangling at the end by an upstream title/abstract length truncation.

    A `<` that does not start markup is text and stays (oxjob #1928): "(<I00 days old)", "<LOD",
    "0<x<1", "Film <The Throne>(2015)". Nothing that could run as HTML survives: an event handler or
    script URL is always removed, and so is every script/style/iframe/svg/math element.

    Runs to a fixpoint: removing `<i>` from `&lt;<i>u</i>&gt;` leaves a new `<u>`, and the ES sync
    cleans the stored abstract a second time, so one pass must already be the final answer
    (oxjob #191.1: the searched abstract and the inverted index come from identical text)."""
    if not s or "<" not in s:
        return s
    for _ in range(_MAX_CLEAN_ROUNDS):
        nxt = _strip_tags_once(s)
        if nxt == s:
            break
        s = nxt
    return s


def _repair_reversed_tags(s):
    matches = list(_REVERSED_TAG_RE.finditer(s))
    names = {m.group(2).lower() for m in matches if m.group(1) and _local_name(m.group(2)) in _MARKUP_NAMES}
    if not names:
        return s
    return _REVERSED_TAG_RE.sub(
        lambda m: _tag_replacement(m.group(2)) if m.group(2).lower() in names else m.group(0), s)


def _strip_tags_once(s):
    spans = list(_TAG_SHAPED_RE.finditer(s))
    # A closing tag `</name>` is itself a span; prose never closes an angle bracket that way, so an
    # opening tag with the same name is markup.
    closed_names = {m.group(2).lower() for m in spans if m.group(1) and not m.group(3).strip()}
    decisions = [_decide(m, closed_names) for m in spans]
    # A text that holds definite markup is a marked-up text; there a word-named tag such as <title>
    # or <sec> is read as markup too.
    markup_context = True in decisions
    removed = [k for k, d in enumerate(decisions) if d is True or (d is _CONTEXT and markup_context)]
    spaced = _emphasis_spaces(s, spans, removed) if removed else set()
    out = []
    last = 0
    length = 0
    sc_marks = []   # (output position, kinds) where small-caps tags were removed (#2879)
    for k in removed:
        m = spans[k]
        out.append(s[last:m.start()])
        length += m.start() - last
        if _local_name(m.group(2)) in _SMALL_CAPS_TAGS and k not in spaced and m.group(3).strip() != "/":
            kind = "c" if m.group(1) else "o"
            if sc_marks and sc_marks[-1][0] == length:
                sc_marks[-1] = (length, sc_marks[-1][1] + kind)
            else:
                sc_marks.append((length, kind))
        rep = " " if k in spaced else _tag_replacement(m.group(2))
        out.append(rep)
        length += len(rep)
        last = m.end()
    if out:
        out.append(s[last:])
        s = "".join(out)
        if sc_marks:
            for p in sorted(_small_caps_spaces(s, sc_marks), reverse=True):
                s = s[:p] + " " + s[p:]
    # Swapped tags only after the real ones are gone: in "n<sup>+</sup>/p<sup>+</sup>" the stretch
    # ">/p<" is the end of one real tag and the start of the next, not a swapped </p>.
    if ">/" in s:
        s = _repair_reversed_tags(s)
    if "<" in s and ">" in s:
        s = _disarm(s)
    # A tag cut off by a length cap is malformed by nature, so this rule differs from `_decide` on
    # purpose: any closing tag or prefix counts, and the attribute list may stop mid-way.
    last_lt = s.rfind("<")
    t = _TRAILING_TAG_SHAPED_RE.match(s, last_lt) if last_lt >= 0 else None
    if t:
        close, name, attrs = t.group(1), t.group(2), t.group(3)
        local = _local_name(name)
        known = ":" in name or local in _MARKUP_ONLY_NAMES
        # "... an <i", "... of </jats:p", "... <mml:mo st" lost their `>` to a length cap; "... at <LOD"
        # and "... Δt <p for a buildup test" did not (a one-letter name needs an attribute value).
        if (close or _ACTIVE_ATTR_RE.search(attrs) or local in _DANGEROUS_NAMES
                or (known and (attrs.strip() == "" or "=" in attrs
                               or ((":" in name or len(local) > 1) and _PARTIAL_ATTRS_RE.fullmatch(attrs))))):
            s = s[:t.start()] + " "
    return s


def _disarm(s):
    """Last pass: a stretch a browser would read as a tag stays as text unless it could run code.
    Walks `<` to the next `>` and resumes after it, as the tokenizer does: linear, where a regex
    `<[^>]*>` re-scans to the end from every `<` when no `>` follows."""
    out, last, i = [], 0, s.find("<")
    while i != -1:
        m = _BROWSER_TAG_START_RE.match(s, i)
        if not m:
            i = s.find("<", i + 1)
            continue
        j = s.find(">", m.end())
        if j == -1:
            break
        if _ACTIVE_ATTR_RE.search(s, i, j + 1) or _local_name(m.group(1)) in _DANGEROUS_NAMES:
            out.append(s[last:i])
            out.append(" ")
            last = j + 1
        i = s.find("<", j + 1)
    if not out:
        return s
    out.append(s[last:])
    return "".join(out)


# --------------------------------------------------------------------------- #
# Typed-out formula codes and private-use characters (oxjob #3426)
# --------------------------------------------------------------------------- #

# Three old typesetting conventions write a formula as codes, and we served the codes ('CuInSe/sub 2/', '/spl mu/m',
# 'CO{sub 2}', '$sup 239$PuO$sub 2$'), so a search for the formula (CuInSe2, μm, CO2) missed the work.
#   IEEE / INSPEC:  '/sub X/', '/sup X/' and '/spl NAME/' with NAME an SGML (ISO 8879) entity name ('mu', 'plusmn', 'les')
#   OSTI / DOE:     '{sub X}', '{sup X}' and '{NAME}' with NAME from OSTI's own list ('{mu}', '{approx}', '{yields}')
#   older records:  '$sub X$', '$sup X$'
# A subscript closes up, the same form `strip_tags` gives `CO<sub>2</sub>` (#365): 'CuInSe2'. A superscript becomes
# superscript characters when every character has one ('cm/sup -1/' -> 'cm⁻¹', '{sup 239}Pu' -> '²³⁹Pu', 'Ca$sup 2+$'
# -> 'Ca²⁺'), so '10/sup -3/' does not read '10-3'; the search analyzer folds them to digits (#2645). Any other power
# takes a '^' ('10/sup 2.5/' -> '10^2.5', never '102.5'; '10/sup 1/2/' -> '10^(1/2)'); a label closes up ('10/sup th/' ->
# '10th', 'L/sup p/' -> 'Lp', '/sup 99m/Tc' -> '99mTc'). Inner codes go first: 'H/sub O/sub 2//' ->
# 'HO2'. Nothing inside a TeX command's argument, a '{{template}}' or a web address is a code ('\\frac{alpha}{beta}').
# A named symbol becomes its character; OSTI names of 2-3 letters ('{xi}', '{mu}') and capitals ('{Delta}') only in a
# text that has other OSTI codes, since '{Xi}' can be a set and 'Nile {Delta}' is a BibTeX title ('{mu}' before a unit letter, '{mu}m', always). A name we do not
# know stays as it is, and so do the ISO accent names ('acute',
# 'uml'), which modify a neighbouring letter in a way the text does not show.
_SPL_RE = re.compile(r"/spl\s+([A-Za-z]+)\s*/")
# a fraction first, its own slash inside the code: 'Hz/sup -1/2/', '2/sup n/2/', 'E/sub 1/2/' ('/sub 2/3/sub 4/' is two)
_SLASH_FRACTION_RE = re.compile(r"/\s*su([bp])\s+((?:(?<=[p\s]\s)[^/\s<>]{1,12}|\d{1,3})/\d{1,3})\s*/(?!su[bp]\s)")
_SLASH_SUBSUP_RE = re.compile(r"/\s*su([bp])\s+([^/\s<>]{1,12})\s*/(?!su[bp]\s)")
_BRACE_SUBSUP_RE = re.compile(r"\{su([bp])\s+([^{}\s<>][^{}<>]{0,14}?)\s*\}")
_DOLLAR_SUBSUP_RE = re.compile(r"\$su([bp])\s+([^$\s<>][^$<>]{0,14}?)\s*\$")
_CODE_HINT_RE = re.compile(r"/\s*s(?:u[bp]|pl)\s|\{|\$su[bp]\s")
_PROSE_BEFORE_RE = re.compile(r"(?<![A-Za-z])[a-z]{4,}$")
_BRACE_NAME_RE = re.compile(r"\{([A-Za-z_]{2,24})\}")
_SUPERSCRIPTS = str.maketrans("0123456789+-−=()ni", "⁰¹²³⁴⁵⁶⁷⁸⁹⁺⁻⁻⁼⁽⁾ⁿⁱ")
_SPL_OVERRIDES = {"les": "≤", "ges": "≥", "lscr": "ℓ", "epsiv": "ε", "epsi": "ε"}
_SPL_SKIP = frozenset("acute grave uml tilde circ dot cedil ring macr breve caron dblac ogon die".split())
_OSTI_NAMES = {
    "minus": "−", "plus": "+", "plus_minus": "±", "times": "×", "divided_by": "÷",
    "approx": "≈", "approximately": "≈", "approx_equal": "≃", "congruent": "≅",
    "similar_to": "∼", "equivalent_to": "≡", "proportional_to": "∝", "ne": "≠",
    "le": "≤", "ge": "≥", "much_lt": "≪", "much_gt": "≫", "approx_lt": "≲",
    "approx_gt": "≳", "yields": "→", "r_arrow": "→", "l_arrow": "←",
    "leftrightarrow": "↔", "degree": "°", "degrees": "°", "micro": "µ", "angstrom": "Å",
    "radical": "√", "infinity": "∞", "integral": "∫", "summation": "∑",
    "partial_derivative": "∂", "del": "∇", "prime": "′", "double_prime": "″",
    "center_dot": "·", "sm_bullet": "•", "circle_dot": "⊙", "parallel": "∥",
    "perpendicular": "⊥", "element_of": "∈", "triangle": "△", "ell": "ℓ", "h_bar": "ℏ",
    "triple_bond": "≡", "double_bond": "=", "vert_bar": "|", "per_thousand": "‰", "percent": "%",
    "endash": "–", "hor_ellipsis": "…", "open_quote": "‘", "close_quote": "’",
    "open_quotes": "“", "close_quotes": "”", "l_angle": "⟨", "r_angle": "⟩",
    "trademark": "™", "reg_sign": "®", "copyright": "©", "number_sign": "#", "asterisk": "*",
    "at": "@", "underscore": "_",
    "alpha": "α", "beta": "β", "gamma": "γ", "delta": "δ", "epsilon": "ε",
    "var_epsilon": "ε", "zeta": "ζ", "eta": "η", "theta": "θ", "iota": "ι",
    "kappa": "κ", "lambda": "λ", "mu": "μ", "nu": "ν", "xi": "ξ", "omicron": "ο",
    "pi": "π", "rho": "ρ", "sigma": "σ", "tau": "τ", "upsilon": "υ", "phi": "φ",
    "var_phi": "ϕ", "chi": "χ", "psi": "ψ", "omega": "ω",
    "Gamma": "Γ", "Delta": "Δ", "Theta": "Θ", "Lambda": "Λ", "Xi": "Ξ", "Pi": "Π",
    "Sigma": "Σ", "Upsilon": "Υ", "Phi": "Φ", "Psi": "Ψ", "Omega": "Ω",
}


def _spl_char(m):
    name = m.group(1)
    if name in _SPL_SKIP:
        return m.group(0)
    ch = _SPL_OVERRIDES.get(name) or html.entities.html5.get(name + ";")
    return ch if ch and not any(c in ch for c in "<>&") else m.group(0)   # nothing a later pass would read as markup


def _in_web_address(s, i):
    while i > 0 and not s[i - 1].isspace():    # the start of this word
        i -= 1
        if s.startswith("://", i):
            return True
    return False


def _not_a_code(s, i, end):
    """Is the '{...}' at s[i:end] something else than an OSTI code: a TeX argument ('\\mathrm{mu}', '\\text {prime}',
    'x^{mu}', the second one of '\\frac{alpha}{beta}'), a '{{template}}' slot, or part of a web address?"""
    if s[i - 1:i] == "{" and s[end:end + 1] == "}":
        return True
    j = i
    for _ in range(6):                         # back over the arguments before this one
        while j > 0 and s[j - 1] == " ":
            j -= 1
        k = s.rfind("{", max(0, j - 60), j - 1) if j > 1 and s[j - 1] == "}" else -1
        if k < 0:
            break
        j = k
    if j > 0 and s[j - 1] in "^_":
        return True
    while j > 0 and s[j - 1].isalpha():
        j -= 1
    return (j > 0 and s[j - 1] == "\\") or _in_web_address(s, i)


def _osti_char(m, osti_text):
    s, i, name = m.string, m.start(), m.group(1)
    if name not in _OSTI_NAMES or _not_a_code(s, i, m.end()):
        return m.group(0)
    if (len(name) <= 3 or name[0].isupper()) and not osti_text and not (name == "mu" and s[m.end():m.end() + 1].isalpha()):
        return m.group(0)                      # '{Xi}', '{xi}', '{pi}' can be a set in math text: only beside other codes
    return _OSTI_NAMES[name]


def _is_osti_text(s):
    """A text written in OSTI's code convention: it has a subscript or superscript code, or a long OSTI name."""
    return (any(not _not_a_code(s, m.start(), m.end()) for m in _BRACE_OPEN_RE.finditer(s))
            or any(len(m.group(1)) >= 4 and m.group(1)[0].islower() and m.group(1) in _OSTI_NAMES and not _not_a_code(s, m.start(), m.end())
                   for m in _BRACE_NAME_RE.finditer(s)))


_BRACE_OPEN_RE = re.compile(r"\{(?:su[bp]\s|\+-\}|-\+\})")
_BRACE_SIGN_RE = re.compile(r"\{(\+-|-\+)\}")


def _sign_char(m):
    if _not_a_code(m.string, m.start(), m.end()):
        return m.group(0)
    return "±" if m.group(1) == "+-" else "∓"


# The stored-text rebuilds stage rows by this Spark (Java) regex, broader than the rules on purpose (the opening of any
# code, any '{word}', any kind of space): the cleaner decides, and only rows whose text changes are kept.
GATE_FORMULA_CODES = (r"/[\s\p{Z}\x{85}\x{1C}-\x{1F}]*s(?:u[bp]|pl)[\s\p{Z}\x{85}\x{1C}-\x{1F}]"
                      r"|[{$]su[bp][\s\p{Z}\x{85}\x{1C}-\x{1F}]|\{[A-Za-z_]{2,24}\}|\{(?:\+-|-\+)\}|[\x{E000}-\x{F8FF}]")


_PLAIN_POWER_RE = re.compile(r"[+\-−]?\d+(?:[.,]\d+)*")                         # '2.5', '-3.5'
# '2k', '-d2', '1/2', 'k+2', 'a+b': a power that needs brackets; not a label: 'th', 'p', 'D1', '*0', '99m' of '/sup 99m/Tc'
_OTHER_POWER_RE = re.compile(r"(?!\d{1,3}(?:st|nd|rd|th|m\d?|['′″\"*]+)$)(?:[+\-−(]?\d.+|[+\-−][^\W\d_]+|.*[^\W_)]\s?[+\-−/]\s?[^\W_(].*)", re.I)


def _subsup(m):
    s, i, kind, x = m.string, m.start(), m.group(1), m.group(2)
    if s[i] == "/":
        if x.isalpha() and len(x) >= 5 and (_PROSE_BEFORE_RE.search(s, max(0, i - 30), i)
                                            or s[max(0, i - len(x)):i].lower() == x.lower()):
            return m.group(0)                  # prose: 'Fertile/sub fertile/infertile' ('H/sub infinity/' is a code)
        if _in_web_address(s, i):
            return m.group(0)
    elif s[i] == "{" and _not_a_code(s, i, m.end()):
        return m.group(0)                      # '\text{sub group}'
    if kind == "b":
        return x
    x = re.sub(r"^([+\-−])\s+(?=\d)", r"\1", x)      # '10/sup - 4/'
    n = re.match(r"[+\-−]?\d+(?=\s+[^\W\d_]{2})", x)
    if n:                                      # '10{sup 13 protons}'
        return n.group(0).translate(_SUPERSCRIPTS) + x[n.end():]
    if all(c in "0123456789+-−=()ni" for c in x):
        return x.translate(_SUPERSCRIPTS)
    base = s[i - 1:i]
    if base == ">":                            # '<i>x</i>/sup 1/2/'
        base = _TAG_ANY_RE.sub("", s[max(0, i - 60):i])[-1:]
    if base.isalnum() or base in (")", "]"):   # on a base, so '10/sup 2.5/' never reads '102.5'
        if _PLAIN_POWER_RE.fullmatch(x):
            return "^" + x
        if _OTHER_POWER_RE.fullmatch(x):
            return "^" + x if x[0] == "(" and x[-1] == ")" else f"^({x})"
    return x


def decode_formula_codes(s):
    """'CuInSe/sub 2/' -> 'CuInSe2', '/spl mu/m' -> 'μm', 'CO{sub 2}' -> 'CO2', '{gamma}-ray' -> 'γ-ray',
    '$sup 239$Pu' -> '²³⁹Pu' (oxjob #3426). Symbols first, so '/sup /spl minus/1/' is '−1'. Idempotent."""
    if not s or not isinstance(s, str) or not _CODE_HINT_RE.search(s):
        return s
    if "/spl" in s:
        s = _SPL_RE.sub(_spl_char, s)
    osti_text = "{" in s and _is_osti_text(s)
    for _ in range(3):                         # a code inside a code: '/sup 1/sub 2//', '{r{underscore}arrow}' (rare)
        prev = s
        if "{" in s:
            s = _BRACE_SIGN_RE.sub(_sign_char, _BRACE_NAME_RE.sub(lambda m: _osti_char(m, osti_text), s))
        if "su" in s:
            s = _SLASH_SUBSUP_RE.sub(_subsup, _SLASH_FRACTION_RE.sub(_subsup, s))
        if "{su" in s:
            s = _BRACE_SUBSUP_RE.sub(_subsup, s)
        if "$su" in s:
            s = _DOLLAR_SUBSUP_RE.sub(_subsup, s)
        if s == prev:
            break
    return s


# Private-use characters (U+E000-U+F8FF) have no meaning outside the font that put them there, so every reader saw a
# box: Elsevier's bonds ('Fe\uE5F8Mn\uE5F8Si'), the Symbol font's Greek and operators ('10 \uF06Dm', '\uF0B1 5'),
# Adobe's ligatures ('\uF001nancial'), and the markers of Chinese full-text databases ('Hartree\uE011Fock'). Each code
# below was read in context across the corpus (oxjob #3426 work/) and has one meaning wherever it occurs. Not mapped:
# codes with two meanings (Symbol's l, n, q, u, v are also Wingdings bullets; E006, E001, E5FC), except Wiley's bonds, which
# are mapped only in context (below), and codes with no meaning we could read.
_PUA_MAP = {
    # Adobe Symbol font, as Windows maps it to U+F020-U+F0FF (Greek letters, operators, the bullet)
    "\uF020": " ", "\uF02A": "*", "\uF02B": "+", "\uF02D": "−", "\uF03D": "=",
    "\uF041": "Α", "\uF042": "Β", "\uF043": "Χ", "\uF044": "Δ", "\uF045": "Ε",
    "\uF046": "Φ", "\uF047": "Γ", "\uF048": "Η", "\uF049": "Ι", "\uF04B": "Κ",
    "\uF04C": "Λ", "\uF04D": "Μ", "\uF04E": "Ν", "\uF04F": "Ο", "\uF050": "Π",
    "\uF051": "Θ", "\uF052": "Ρ", "\uF053": "Σ", "\uF054": "Τ", "\uF055": "Υ",
    "\uF057": "Ω", "\uF058": "Ξ", "\uF059": "Ψ", "\uF05A": "Ζ",
    "\uF061": "α", "\uF062": "β", "\uF063": "χ", "\uF064": "δ", "\uF065": "ε",
    "\uF066": "φ", "\uF067": "γ", "\uF068": "η", "\uF069": "ι", "\uF06A": "ϕ",
    "\uF06B": "κ", "\uF06D": "μ", "\uF070": "π", "\uF072": "ρ", "\uF073": "σ",
    "\uF074": "τ", "\uF077": "ω", "\uF078": "ξ", "\uF079": "ψ", "\uF07A": "ζ",
    "\uF0A2": "′", "\uF0A3": "≤", "\uF0A5": "∞", "\uF0AC": "←", "\uF0AE": "→",
    "\uF0B0": "°", "\uF0B1": "±", "\uF0B2": "″", "\uF0B3": "≥", "\uF0B4": "×",
    "\uF0B5": "∝", "\uF0B6": "∂", "\uF0B7": "•", "\uF0B9": "≠", "\uF0BA": "≡",
    "\uF0BB": "≈", "\uF0CE": "∈", "\uF0D6": "√", "\uF0D7": "⋅", "\uF0E5": "∑",
    "\uF0F2": "∫",
    # Adobe / Mac ligatures
    "\uF001": "fi", "\uF002": "fl",
    # Elsevier bonds: single (an en dash, also where ACS abstracts use it between words), double
    "\uE5F8": "–", "\uE5FB": "=", "\uE605": "=",
    # Chinese full-text database markers (MAG, CNKI-sourced journals): full stop or decimal point, hyphen, apostrophe,
    # comma, thin space, the Φ that marks a diameter in Chinese engineering text; E00A toggles italics
    "\uE010": ".", "\uE011": "-", "\uE4D3": "-", "\uE10B": "'", "\uE131": "'", "\uE584": ",", "\uE5E6": " ",
    "\uE788": "Φ", "\uE00A": "",
}
# Wiley's bonds (U+F8FF single, U+F8FE double, U+F8FD triple) only after a letter, digit or bracket and not before a
# lower-case letter ('C\uF8FFH', 'CH\uF8FECH2', 'M \uF8FE V'): in Croatian text U+F8FF is a letter between lower-case
# letters ('tako\uF8FFer', 'Ma\uF8FFarske'), in formulas U+F8F1-F8FE are pieces of a large brace among spaces and symbols.
_PUA_BONDS = {"\uF8FF": "–", "\uF8FE": "=", "\uF8FD": "≡"}
_BOND_LEFT = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789)]")
# E003 / E004 close a paragraph in the same databases ('... widely used.\uE003'): dropped at the end of the text only.
_PUA_END = "\uE003\uE004"
_PUA_RE = re.compile("[\uE000-\uF8FF]")
_PUA_SUB_RE = re.compile("[" + "".join(sorted(_PUA_MAP)) + "]")
_PUA_BOND_RE = re.compile("[" + "".join(sorted(_PUA_BONDS)) + "]")


def _bond_char(m):
    s, i = m.string, m.start()
    j = i - 1
    while j >= 0 and i - j <= 64 and s[j].isspace():
        j -= 1                                 # 'C \uF8FFH', 'M \uF8FE V', a pretty-printed deposit's line break
    k = i + 1
    while k < len(s) and k - i <= 64 and s[k].isspace():
        k += 1
    nxt = s[k:k + 1]                           # nothing after it ('Apple \uF8FF'), or a tag: not yet, or never, a bond
    if (j < 0 or s[j] not in _BOND_LEFT or not nxt or nxt == "<"
            or (nxt.isalpha() and nxt.islower() and k == i + 1)):
        return m.group(0)                      # ('R \uF8FE z. B. CH3' is an equals sign)
    return _PUA_BONDS[m.group(0)]


def map_private_use(s):
    """Replace the private-use characters whose meaning is known (oxjob #3426); leave the rest. Idempotent."""
    if not s or not isinstance(s, str) or not _PUA_RE.search(s):
        return s
    s = _PUA_SUB_RE.sub(lambda m: _PUA_MAP[m.group(0)], s)
    if "\uF8FD" in s or "\uF8FE" in s or "\uF8FF" in s:
        s = _PUA_BOND_RE.sub(_bond_char, s)   # after the map, so a bond sees its mapped neighbour ('\uF001\uF8FF')
    n = len(s)
    while n and (s[n - 1] in _PUA_END or s[n - 1].isspace()):
        n -= 1
    return s[:n] if "\uE003" in s[n:] or "\uE004" in s[n:] else s


# A footnote mark at the end of a title (oxjob #3426): 'Gas Exchange of Field-Grown Soybean under Drought<sup>1</sup>'
# was served 'under Drought1', a word no one searches. A final <sup> holding a note mark (1-2 digits, a list of them,
# or * † ‡ § ¶ #) after a word of 3+ letters is dropped before the tags go. Without the <sup> a final digit stays:
# 'Landsat8', 'Sentinel2' and 'COVID19' are names. A final run of asterisks after a word of 3+ letters is a note mark
# too ('Luteal-Follicular Transition*'), unless the title has another asterisk ('*In the Heart of the Country*') or the
# word is capitals in a mixed-case title ('RDF*', 'SPARQL*'); three asterisks hide a name ('Baron ***', 'Mme***'). A
# dagger without <sup> is dropped only glued to a word in a title of 5+ words with no other mark: after a name it marks a
# death ('Giovanni Salanitro †', 'Enzo Degani†'). A numbered catalogue entry keeps its marks ('5004, 1793-02-18, POOL
# (Isaac), notaire †', '19940b, 1850-07-05, Removed from Sussex; A baronet†': Lugt's sale catalogues, a death).
_END_SUP_RE = re.compile(
    r"<((?:[\w.-]+:)?sup)\b[^<>]*>\s*(?:<[^<>/][^<>]*>\s*)*"
    r"([0-9]{1,2}(?:\s*[,–-]\s*[0-9]{1,2})*|[*†‡§¶#]{1,3})"
    r"\s*(?:</[^<>]+>\s*)*</\1\s*>((?:\s*</[^<>]+>)*(?:\s*\.)?)\s*$", re.I)
_TAG_ANY_RE = re.compile(r"<[^<>]*>")
_WORD_BEFORE_MARK_RE = re.compile(r"[^\W\d_]{3}[\s?!)\"”’]*$")
# ... but not when the <sup> is a power or a count on a symbol the deposit glued to the word before it: a single letter in
# its own tag ('in<i>R</i><sup>2</sup>', 'of Order<i>p</i><sup>4</sup>'), a word that ends in a lone capital ('inR',
# 'SrTiO' of a deposit that writes its formulas with <sup>, 'lowQ', 'CaF'), or a unit or operator ('600 deg<sup>2</sup>',
# '9.0 GeV<sup>2</sup>', 'Hom<sup>*</sup>'): 210 of Crossref's 119,146 final <sup> marks (14 Dec 2026), nearly all real.
_ONE_LETTER_TAG_RE = re.compile(r"<((?:[\w.-]+:)?\w+)\b[^<>]*>\s*[^\W\d_]\s*</\1\s*>\s*$")
_POWER_BASE_RE = re.compile(r"[a-z\u03b1-\u03c9][A-Z]$|(?<![^\W_])(?:Heis|Hom|Ext|Tor|Aut|Spin|Theta|log|sin|cos|tan|exp)$")
_UNIT_RE = re.compile(r"(?<![^\W_])(?:deg|[kMGT]eV|arcmin|arcsec|Gauss)$")     # squared or cubed; '13 TeV*' is a note
_END_STARS_RE = re.compile(r"(?<=[^\W\d_]{3}) ?\*{1,2}$")
_NUMBERED_ENTRY_RE = re.compile(r"^\d+[a-z]?, ")
_END_DAGGERS_RE = re.compile(r"(?<=[^\W\d_]{3})[†‡§¶]{1,3}$")
_MEMORIAL_RE = re.compile(r"\bin memor(?:y|iam)\b|\bmemorial|\btribute|obituar|homage|hommage|homenaje|nachruf|nekrolog|necrolog|gedenk|in honou?r|ricordo", re.I)


def _is_power_base(before, mark):
    if _UNIT_RE.search(before):
        return mark[0].isdigit()
    return bool(_POWER_BASE_RE.search(before))


def drop_final_sup_mark(title):
    """Drop a final <sup> note mark after a word from a RAW (still tagged) title (oxjob #3426)."""
    if not title or not isinstance(title, str) or "<" not in title:
        return title
    m = _END_SUP_RE.search(title)
    if not m:
        return title
    before = _TAG_ANY_RE.sub("", title[:m.start()])
    if not _WORD_BEFORE_MARK_RE.search(before):
        return title
    mark = m.group(2)
    if mark[0] == "0" or _ONE_LETTER_TAG_RE.search(title[:m.start()]) or _is_power_base(before.rstrip(), mark):
        return title                           # a power or a charge, not a note
    return title[:m.start()] + m.group(3)


def drop_final_note_mark(title):
    """Drop a final asterisk run (or a glued dagger in a long title) after a word from a cleaned title (#3426)."""
    if not title or not isinstance(title, str) or title[-1] not in "*†‡§¶" or _NUMBERED_ENTRY_RE.match(title):
        return title
    m = _END_STARS_RE.search(title)
    if m:
        stars = m.group(0).strip()
        if title.count("*") != len(stars):
            return title
        word = title[:m.start()].split()[-1] if title[:m.start()].split() else ""
        if (word.isupper() and title != title.upper()) or _is_power_base(word, stars):
            return title
        return title[:m.start()].rstrip()
    m = _END_DAGGERS_RE.search(title)
    if m and len(title.split()) >= 5 and not any(c in "*†‡§¶" for c in title[:m.start()]) \
            and not _MEMORIAL_RE.search(title):
        return title[:m.start()].rstrip()
    return title


# --------------------------------------------------------------------------- #
# Combined cleaners
# --------------------------------------------------------------------------- #

def clean_text(s):
    """Idempotent core: repair mojibake + decode entities (iterated together to a fixpoint,
    since each can reveal the other), then strip all tags LAST so any entity-encoded markup is
    revealed and removed -> output is inert. Does NOT collapse whitespace (callers do)."""
    if not s or not isinstance(s, str):
        return s
    prev = None
    for _ in range(_MAX_CLEAN_ROUNDS):
        s = decode_entities(s)
        s = repair_mojibake(s)
        # oxjob #3426: formula codes and private-use characters inside the fixpoint (a mapped character can complete
        # mojibake: 'Ã' + Symbol-font degree), and before the tags go ('D(P/spl par/Q)</spl infin/' is '<∞', not a tag)
        s = map_private_use(decode_formula_codes(s))
        if s == prev:
            break
        prev = s
    # ... and once more after the tags go: a tag inside a code ('/sub <i>x</i>/'), a bond after a tag ('CF<sub>3</sub>'
    # + Wiley's single bond)
    return map_private_use(decode_formula_codes(strip_tags(s)))


# oxjob #2059: a leading "Abstract" heading, any case ("A BSTRACT" is small caps), followed by a label mark or by a word
# that doesn't start with a-z ("Abstract of purchase showing ..." is a sentence and keeps it).
_ABSTRACT_HEADING_RE = re.compile(r"^(?:(?i:a ?bstract)(?:\s*[:.|\-–—]+\s*|\s+(?![\sa-z])|$))+")


def strip_abstract_heading(s):
    """Drop a leading 'Abstract' heading (any case) from whitespace-collapsed abstract text. Idempotent."""
    if not s or not isinstance(s, str):
        return s
    return _ABSTRACT_HEADING_RE.sub("", s, count=1)


# oxjob #2689: many sources join an abstract's sentences, paragraphs and section headings with nothing between them
# (GROBID's <s> and <p> units, legacy landing-page and PDF parses, some deposits): "response.Starting", "tijden.Maar",
# "limitations?Data", "(P<0.05).The", "widespread.Objective:The", "carcinoma.MethodsThe". The glued pair is one search
# token, so the word after the join could not be found, and abstract_inverted_index carried "response.Starting" as a
# key. A sentence mark between a sentence end (two lowercase letters, a digit, a closing bracket, quote or %) and a
# capitalised word is a boundary that lost its space; the space goes back. Identifiers keep their dots, and every rule
# below leaves a whitespace-delimited run alone when it holds '@', '/', '\', '=', '_', '#' or 'www.', or is
# over 200 characters. The sentence rule also skips a run with a second letter.letter dot ('J.Am.Chem.Soc.',
# 'java.lang.String', 'Contr.Min.Pet.'; a capitalised heading between two sentences, 'tissues.Conclusion.This', is no
# identifier), a file or domain ending ('Data.Pdf', 'Github.Io'), a module name before the dot ('np.Array',
# 'torch.Tensor'), a CamelCase word after a short lowercase word ('pd.DataFrame'), a method call ('nn.Linear(') and a
# version ('v2.0.Beta'). A text with almost no spaces is another defect: left alone.
# Section headings: a capitalised listed heading glued to a colon ('Objective:The' -> 'Objective: The'), and, in a
# structured abstract (two or more headings), a few title-case headings glued to the next word at the start of the text
# or of a sentence ('. MethodsThe' -> '. Methods The'); never mid-sentence or alone ('BackgroundWorker', 'AimHigher').
_JOIN_RE = re.compile(r"(?:(?<=[^\W_])|(?<=[)\]%\"”’»]))([.?!])([\"”’»)]?)(?=[^\W\d_])")
_LETTER_DOT_LETTER_RE = re.compile(r"(?<=[^\W\d_])\.(?=[^\W\d_])")
_IDENTIFIER_CHARS = frozenset("@/\\=_#")
_MAX_RUN = 200
_FILE_OR_DOMAIN_ENDINGS = frozenset("""
    com org net edu gov int info biz io uk eu cn jp pdf html htm php asp aspx jsp jpg jpeg png gif tif tiff bmp svg webp
    doc docx xls xlsx ppt pptx csv tsv txt rtf xml json yaml yml toml sql ipynb zip gz tar rar exe dll py js jsx tsx
    java cpp mp3 mp4 wav avi mov onnx pth tex bib
""".split())
_MODULE_NAMES = frozenset("""
    np pd nn tf plt sns sk sklearn torch numpy pandas scipy keras java javax std cv cv2 sys os math gl ui ng js dt df
""".split())
_HEADING_WORDS = """
    Abstract Background Backgrounds Objective Objectives Aim Aims Purpose Purposes Method Methods Methodology Result Results
    Conclusion Conclusions Introduction Discussion Findings Design Setting Settings Participants Patients
    Intervention Interventions Measurements Significance Limitations Implications Context Highlights Summary Keywords
    Resumen Resumo Objetivo Objetivos Metodología Metodologia Método Métodos Resultados Conclusión Conclusiones
    Conclusão Conclusões Introducción Introdução Contexte Méthodes Résultats Hintergrund Methoden Ergebnisse
    Schlussfolgerung Schlussfolgerungen Zusammenfassung Fazit Résumé
""".split()
# A heading counts in title case or in capitals, never in lower case ('keywords:stroke', 'background:white' stay).
_HEADINGS_ANY_CASE = frozenset(_HEADING_WORDS) | frozenset(w.upper() for w in _HEADING_WORDS)
_UPPER_HEADINGS = frozenset(w.upper() for w in _HEADING_WORDS)
# Headings that stand between two sentences ('tissues.Conclusion.This'); not words that also name classes or modules
# ('app.Context.Loader', 'org.Summary.Builder').
_STRONG_HEADING_WORDS = """
    Abstract Background Objective Objectives Aim Aims Purpose Method Methods Methodology Result Results Conclusion
    Conclusions Introduction Discussion Findings Highlights Resumen Resumo Objetivo Objetivos Metodología Metodologia
    Método Métodos Resultados Conclusión Conclusiones Conclusão Conclusões Introducción Introdução
""".split()
_STRONG_HEADINGS = frozenset(_STRONG_HEADING_WORDS) | frozenset(w.upper() for w in _STRONG_HEADING_WORDS)
_COLON_LETTER_RE = re.compile(r"(?<=[^\W\d_]):(?=[^\W\d_])")
# Only the commonest structured-abstract headings, in title case, glued to a capitalised word ('ResultsThe'); words
# that also start CamelCase names (Design, Setting, Context, Summary) are left out.
_GLUED_HEADING_RE = re.compile(
    r"(Background|Objectives?|Aims?|Purpose|Methods|Methodology|Results|Conclusions?|Introduction|Discussion|Findings|"
    r"Highlights)(?=[A-Z][a-z])")
_STRUCTURE_RE = re.compile(
    r"(?<![^\W_])(Background|Objectives?|Aims?|Purpose|Methods?|Methodology|Results?|Conclusions?|Introduction|"
    r"Discussion|Findings|Highlights|BACKGROUND|OBJECTIVES?|AIMS?|PURPOSE|METHODS?|RESULTS?|CONCLUSIONS?|"
    r"INTRODUCTION|DISCUSSION|FINDINGS)(?=[A-Z][a-z]|[:.]|\s[A-Z])")
_SENTENCE_START_RE = re.compile(r"[.?!][\"”’»)]? $")
_MAX_JOIN_ROUNDS = 32


def _run_bounds(s, i):
    """Bounds of the whitespace-delimited run around s[i], or None when it is longer than _MAX_RUN (not prose; also
    keeps the scan linear on a long run full of candidates)."""
    start = i
    while start > 0 and not s[start - 1].isspace():
        start -= 1
        if i - start > _MAX_RUN:
            return None
    end = i
    while end < len(s) and not s[end].isspace():
        end += 1
        if end - start > _MAX_RUN:
            return None
    return start, end


def _plain_run(s, i):
    """The run around s[i] when no rule may touch it as an identifier, else None."""
    bounds = _run_bounds(s, i)
    if bounds is None:
        return None
    run = s[bounds[0]:bounds[1]]
    if any(c in _IDENTIFIER_CHARS for c in run) or "www." in run.lower():
        return None
    return run, bounds[0]


def _join_needs_space(m):
    s, i, j = m.string, m.start(1), m.end()
    p1 = s[i - 1]
    letter_join = p1.isalpha()
    if letter_join and not (p1.islower() and i >= 2 and s[i - 2].isalpha() and s[i - 2].islower()):
        return False
    k = j
    while k < len(s) and s[k].isalpha():
        k += 1
    word = s[j:k]
    if not ((len(word) >= 2 and word[0].isupper() and word[1].islower()) or word in _UPPER_HEADINGS):
        return False
    # The whole name after the mark, digits included ('Conv2D', 'Mp3'), for the identifier checks.
    k2 = k
    while k2 < len(s) and s[k2].isalnum():
        k2 += 1
    name = s[j:k2]
    if name.lower() in _FILE_OR_DOMAIN_ENDINGS:
        return False
    if k2 < len(s) and (s[k2] in "([" or (s[k2] == "." and s[k2 + 1:k2 + 2].islower())):  # 'Conv2D(', 'a.Module.forward'
        return False
    plain = _plain_run(s, i)
    if plain is None:
        return False
    run, run_start = plain
    before = s[run_start:i]
    if before.count("(") > before.count(")") or before.count("[") > before.count("]"):  # 'd(ga.Ga)n', '[Cu.Zn]'
        return False
    if before[:1] in "vV" and before[1:2].isdigit():  # 'v2.0.Beta'
        return False
    if p1.isalnum():
        b = i
        while b > run_start and s[b - 1].isalnum():
            b -= 1
        before_word = s[b:i]
        if before_word.lower() in _MODULE_NAMES:  # 'np.Array', 'cv2.Canny'
            return False
        if m.group(1) == "!" and before_word[:1].isupper():  # 'Yahoo!Japan', 'Pop!World'
            return False
        if (len(before_word) <= 3 and any(c.isalpha() for c in before_word) and any(c.isupper() for c in name[1:])
                and not _GLUED_HEADING_RE.match(name)):  # 'pd.DataFrame', 'tf2.GradientTape'; not 'al.MethodsThe'
            return False
    parts = _LETTER_DOT_LETTER_RE.split(run)
    own = 1 if (letter_join and m.group(1) == "." and not m.group(2)) else 0
    if len(parts) - 1 <= own:
        return True
    # A section heading between two sentences ('tissues.Conclusion.This', 'humanos.Resumo.Este') is no identifier.
    interior = parts[1:-1]
    return bool(interior) and all(p in _STRONG_HEADINGS for p in interior)


def _colon_after_heading(m):
    s, i = m.string, m.start()
    start = i
    while start > 0 and s[start - 1].isalpha():
        start -= 1
    if ((start == 0 or not s[start - 1].isalnum()) and s[start:i] in _HEADINGS_ANY_CASE
            and _plain_run(s, i) is not None):
        return ": "
    return ":"


def _glued_heading(m):
    s, i = m.string, m.start()
    if (i == 0 or _SENTENCE_START_RE.search(s, max(0, i - 3), i)) and _plain_run(s, i) is not None:
        return m.group(1) + " "
    return m.group(1)


def _space_joins_once(s):
    out, last = [], 0
    for m in _JOIN_RE.finditer(s):
        if _join_needs_space(m):
            out.append(s[last:m.end()])
            out.append(" ")
            last = m.end()
    if out:
        out.append(s[last:])
        s = "".join(out)
    s = _COLON_LETTER_RE.sub(_colon_after_heading, s)
    # A heading glued to the next word only in a structured abstract, so a class or programme name that opens a
    # sentence ('BackgroundWorker executes ...', 'AimHigher funded ...') stays: three or more distinct headings, or two
    # when one of them is marked as a heading by a colon or full stop.
    heads = {(m.group(1), s[m.end():m.end() + 1] in ":.") for m in _STRUCTURE_RE.finditer(s)}
    names = {h for h, _ in heads}
    if len(names) >= 3 or (len(names) >= 2 and any(marked for _, marked in heads)):
        s = _GLUED_HEADING_RE.sub(_glued_heading, s)
    return s


def space_sentence_joins(s):
    """Put back the space a source dropped between two sentences or after a section heading (oxjob #2689).

    Runs on whitespace-collapsed text. Iterated to a fixpoint (a space can split a run whose other dot the identifier
    check counted); a text that does not settle within _MAX_JOIN_ROUNDS comes back unchanged, so the result is always
    idempotent."""
    if not s or not isinstance(s, str) or s.count(" ") * 40 < len(s):
        return s
    cur = s
    for _ in range(_MAX_JOIN_ROUNDS):
        nxt = _space_joins_once(cur)
        if nxt == cur:
            return cur
        cur = nxt
    return s


# oxjob #2729: two ways a word in an abstract is hidden from search although a reader sees it whole.
# (1) An invisible format character inside the word: a soft hyphen U+00AD ('my\u00adocardial'; every IUCr Acta Cryst E
# abstract writes 'mol\u00adecule'), a zero-width space U+200B, word joiner U+2060, BOM U+FEFF or a direction mark
# U+200E / U+200F. The search tokenizer keeps the character inside the token (or splits there), so 'myocardial' is
# not found, and abstract_inverted_index carries the broken key. Titles lose these characters at serving time
# (BuildLakebaseWorksDocs sanitize_name); abstracts never did. A run of them between two letters is deleted, except:
# - next to a ZWNJ / ZWJ already there, it is dropped and the joiner stays;
# - a lone soft hyphen after an accented capital that follows a non-capital is a byte of mojibake ('flex\u00c3\u00advel'
#   is 'flex\u00edvel' read as Latin-1, 'z\u0102\u00adskan' read as cp1250), kept whole for repair_mojibake (the capital
#   is a UTF-8 lead byte decoded as Latin-1, cp1250 or cp1251; all-caps words like 'APLICACI\u00d3\u00adN' still join);
# - between two Arabic-script letters in a Persian or Urdu text (one with a letter Arabic lacks: pe, che, zhe, keheh,
#   gaf, farsi yeh, the Urdu letters) it stands where the zero-width non-joiner belongs ('\u0645\u06cc\u00ad\u0634\u0648\u062f',
#   '\u0646\u0638\u0627\u0645\u200f\u0647\u0627\u06cc') and becomes U+200C, which the search tokenizer keeps inside the word; in Arabic text
#   a soft hyphen or ZWSP is deleted and a direction mark stays (there it stands for a space as often as not);
# - a ZWSP between two Thai, Lao, Myanmar or Khmer letters is the word-break hint those scripts use and stays;
# - in a text that uses ZWSP as its word separator (3+ between letters, at least one per four spaces) a ZWSP becomes a
#   space; elsewhere a ZWSP or BOM between a lowercase letter and a capitalised word stood for a space
#   ('Conclusions\ufeffWe', 'Chicago\u200bIn') and becomes one (never a soft hyphen or word joiner, never before an
#   all-caps run: 'm\u00adRNA');
# - a soft hyphen between two whole words that the corpus writes hyphenated ('thin\u00adfilm', 'Chi\u00adsquare';
#   soft_hyphen_compounds.tsv.gz, oxjob #2729 work/12: the hyphenated form more common than the closed one) stood for
#   the compound's hyphen and becomes '-'.
# Shortcut, known ceiling: a ZWSP between two lowercase letters is deleted, so the rare one that stood for a space
# ('values\u200bwere', ~1 in 10 of 1.2K works) joins two words.
# The same characters (not the direction marks, which do a job in mixed-direction text) touching a space, punctuation
# or the text's end are invisible too and keep the word out of the index key ('long\u00ad term' when the pair does not
# join, '(\u200bIdan)'): drop_invisible_at_word_edges removes them, after the line-break rule.
# (2) A printed line-break hyphen left in: 'deficien- cies', 're- sults', 'com\u00ad monly'. Joined only when the
# corpus says the pair is a split (line_break_pairs.tsv.gz, built by oxjob #2729 work/07-08: the closed word is common
# in OpenAlex abstracts, at least 20x as common as the hyphenated form, the tail alone at most 5x as common as the
# closed word, head and tail 2+ letters, the tail no conjunction), so compounds broken at their own hyphen
# ('long- term', 'follow- up', 'non- linear') and coordinations ('pre- and post-', 'B- and T-cells') stay, and never
# when the same text spells the word with its hyphen elsewhere ('Co- operative ... Co-operative'). A pair the table
# does not know is left alone. The tables load once per process (~34 MB as frozensets).
_EDGE_CHARS = "\u00ad\u200b\u2060\ufeff"
_DIRECTION_MARKS = "\u200e\u200f"
_JOINERS = "\u200c\u200d"
_INVISIBLE_RUN_RE = re.compile(f"[{_EDGE_CHARS}{_DIRECTION_MARKS}]+")
_EDGE_RUN_RE = re.compile(f"[{_EDGE_CHARS}]+")
# Capitals that a UTF-8 two-byte lead (0xC2-0xDE) becomes when read as Latin-1 / cp1252, cp1250 or cp1251.
_MOJIBAKE_LEADS = frozenset(c for b in range(0xC2, 0xDF) for cp in ("latin-1", "cp1250", "cp1251")
                            for c in [bytes([b]).decode(cp, errors="ignore")] if c and c.isupper())
_PERSIAN_URDU_RE = re.compile("[\u067e\u0686\u0698\u06a9\u06af\u06cc\u0679\u0688\u0691\u06ba\u06be\u06d2]")
_ZWSP_BETWEEN_LETTERS_RE = re.compile("(?<=[^\\W\\d_])\u200b+(?=[^\\W\\d_])")
_LINE_BREAK_PAIRS_FILE = "line_break_pairs.tsv.gz"
_SOFT_HYPHEN_COMPOUNDS_FILE = "soft_hyphen_compounds.tsv.gz"
# The stored-text rebuilds stage rows by this Spark (Java) regex, broader than the rules on purpose: a soft hyphen,
# ZWSP, word joiner or BOM anywhere, a direction mark between letters, or a hyphen + space before a lowercase letter.
GATE_HIDDEN_WORDS = (r"[\x{00AD}\x{200B}\x{2060}\x{FEFF}]|[\p{L}\p{M}\x{200C}\x{200D}][\x{200E}\x{200F}]+\p{L}"
                     r"|\p{L}\p{M}*[-\x{2010}] \p{Ll}")


def _has_hidden_word_chars(s):
    """Cheap test (substring checks, no regex) that a text can hold anything fix_hidden_words changes."""
    return ("- " in s or "\u2010 " in s or "\u00ad" in s or "\u200b" in s or "\u2060" in s or "\ufeff" in s
            or "\u200e" in s or "\u200f" in s)


def _is_arabic_script(ch):
    o = ord(ch)
    return (0x0600 <= o <= 0x06FF or 0x0750 <= o <= 0x077F or 0x08A0 <= o <= 0x08FF
            or 0xFB50 <= o <= 0xFDFF or 0xFE70 <= o <= 0xFEFC)


def _is_zwsp_script(ch):
    o = ord(ch)
    return 0x0E00 <= o <= 0x0EFF or 0x1000 <= o <= 0x109F or 0x1780 <= o <= 0x17FF  # Thai, Lao, Myanmar, Khmer


def _is_word_char(ch):
    return unicodedata.category(ch)[0] in "LM"


def _base_letter(s, i):
    """The letter at or before index i, skipping combining marks; '' when there is none."""
    while i >= 0 and unicodedata.category(s[i]).startswith("M"):
        i -= 1
    return s[i] if i >= 0 and unicodedata.category(s[i]).startswith("L") else ""


def _mojibake_byte(s, a):
    """True when the soft hyphen at s[a] sits where the 0xAD byte of a UTF-8 character read as a one-byte code page
    would: right after a lead-byte capital that does not itself follow a capital."""
    return a > 0 and s[a - 1] in _MOJIBAKE_LEADS and (a < 2 or not s[a - 2].isupper())


_TABLES = {}


def _word_table(name):
    """A packaged 'left<TAB>right' word-pair table (lowercase), loaded once per process."""
    if name not in _TABLES:
        import gzip
        import os
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), name)
        with gzip.open(path, "rt", encoding="utf-8") as f:
            _TABLES[name] = frozenset(line.rstrip("\n") for line in f if line.strip())
    return _TABLES[name]


def _soft_hyphen_compound(s, a, b):
    """True when the words on both sides of the soft hyphen(s) s[a:b] are a compound the corpus writes hyphenated."""
    i = a
    while i > 0 and _is_word_char(s[i - 1]):
        i -= 1
    j = b
    while j < len(s) and _is_word_char(s[j]):
        j += 1
    return f"{s[i:a].lower()}\t{s[b:j].lower()}" in _word_table(_SOFT_HYPHEN_COMPOUNDS_FILE)


def _invisible_run(m, zwnj_text, zwsp_space):
    s, a, b = m.string, m.start(), m.end()
    if 0 < a and b + 1 < len(s) and s[b] in _JOINERS and _base_letter(s, a - 1) and _is_word_char(s[b + 1]):
        return ""                                          # a joiner is already there, after the run
    if a == 0 or b == len(s) or not unicodedata.category(s[b]).startswith("L"):
        return m.group(0)
    if s[a - 1] in _JOINERS and a > 1 and _base_letter(s, a - 2):
        return ""                                          # a joiner is already there, before the run
    run, left, right = m.group(0), _base_letter(s, a - 1), s[b]
    if not left or (run == "\u00ad" and _mojibake_byte(s, a)):
        return run
    if _is_arabic_script(left) and _is_arabic_script(right):
        return "\u200c" if zwnj_text else "".join(c for c in run if c in _DIRECTION_MARKS)
    if "\u200b" in run and _is_zwsp_script(left) and _is_zwsp_script(right):
        return "\u200b"
    if zwsp_space and set(run) == {"\u200b"}:
        return " "
    if (left.islower() and right.isupper() and b + 1 < len(s) and s[b + 1].islower()
            and ("\u200b" in run or "\ufeff" in run)):
        return " "
    if set(run) == {"\u00ad"} and _soft_hyphen_compound(s, a, b):
        return "-"
    return ""


def fix_invisible_in_words(s):
    """Drop an invisible format character inside a word, or turn it into a ZWNJ (Persian / Urdu), a space (a lost
    word boundary) or a hyphen (a compound's), per the letters around it (oxjob #2729). Characters not between two
    letters are left alone. Idempotent."""
    if not s or not isinstance(s, str) or not _INVISIBLE_RUN_RE.search(s):
        return s
    zwnj_text = bool(_PERSIAN_URDU_RE.search(s))
    n_zwsp = len(_ZWSP_BETWEEN_LETTERS_RE.findall(s)) if "\u200b" in s else 0
    zwsp_space = n_zwsp >= 3 and n_zwsp * 4 >= s.count(" ")
    return _INVISIBLE_RUN_RE.sub(lambda m: _invisible_run(m, zwnj_text, zwsp_space), s)


# Head: a whole word (letters, decomposed accents); a hyphen (U+002D, U+2010) or soft hyphen; one space; then the tail,
# a whole word starting with a lowercase letter. The tail is a lookahead so it can be the next pair's head
# ('multi- dimen- sional'); a join drops only the hyphen and the space.
_LB_WORD = r"(?:[^\W\d_]|[\u0300-\u036f])"
_LINE_BREAK_RE = re.compile(
    rf"(?<![^\W\d_])(?<![\u0300-\u036f])([^\W\d_]{_LB_WORD}*)[-\u2010\u00ad] (?=([^\W\d_]{_LB_WORD}*)(?!{_LB_WORD}))"
)
_MAX_LINE_BREAK_ROUNDS = 8


def _line_break_round(s, pairs):
    """One left-to-right pass. A word just made by a join is not joined again in the same pass (its tail is the next
    pair's head): the next pass looks the whole new word up, so every joined word passed the table itself."""
    out, pos, blocked, low = [], 0, -1, None
    for m in _LINE_BREAK_RE.finditer(s):
        if m.start() < blocked:
            continue
        head, tail = m.group(1), m.group(2)
        h, t = head.lower(), tail.lower()
        if not tail[0].islower() or f"{h}\t{t}" not in pairs:
            continue
        if low is None:
            low = s.lower()
        if (f"{h}-{t}" in low or f"{h}\u2010{t}" in low) and re.search(   # the text's own hyphenated spelling wins
                rf"(?<![^\W\d_]){re.escape(h)}[-\u2010]{re.escape(t)}(?![^\W\d_])", low):
            continue
        out.append(s[pos:m.end(1)])
        pos, blocked = m.end(), m.end() + len(tail)
    if not out:
        return s
    out.append(s[pos:])
    return "".join(out)


def join_line_break_splits(s):
    """Join a word a printed line break split with a hyphen ('deficien- cies' -> 'deficiencies') when the corpus
    table says the pair is a split (oxjob #2729). Runs on whitespace-collapsed text; iterated to a fixpoint (a join
    can make a new pair); a text that does not settle within _MAX_LINE_BREAK_ROUNDS comes back unchanged, so the
    result is always idempotent."""
    if not s or not isinstance(s, str) or ("- " not in s and "\u2010 " not in s and "\u00ad " not in s):
        return s
    pairs, cur = _word_table(_LINE_BREAK_PAIRS_FILE), s
    for _ in range(_MAX_LINE_BREAK_ROUNDS):
        nxt = _line_break_round(cur, pairs)
        if nxt == cur:
            return cur
        cur = nxt
    return s


_DOUBLE_SPACE_RE = re.compile(" {2,}")


def _edge_run(m):
    s, a, b = m.string, m.start(), m.end()
    prev, nxt = (s[a - 1] if a else ""), (s[b] if b < len(s) else "")
    if prev.isalnum() and nxt.isalnum():           # inside a word or a code like 'MCP\u00ad1': fix_invisible_in_words' call
        return m.group(0)
    if m.group(0)[0] == "\u00ad" and _mojibake_byte(s, a):
        return "\u00ad"                             # 'aqu\u00c3\u00ad' is 'aqu\u00ed' read as Latin-1: the byte stays
    return ""


def drop_invisible_at_word_edges(s):
    """Drop soft hyphens, ZWSP, word joiners and BOMs that touch a space, punctuation or the end of the text (oxjob
    #2729), after the line-break rule had its look at 'deficien\u00ad cies'. A mojibake byte stays; a word left empty
    goes with its space. Runs on whitespace-collapsed text. Idempotent."""
    if not s or not isinstance(s, str) or not _EDGE_RUN_RE.search(s):
        return s
    out = _EDGE_RUN_RE.sub(_edge_run, s)
    return _DOUBLE_SPACE_RE.sub(" ", out).strip() if out != s else s


_MAX_HIDDEN_ROUNDS = 4


def fix_hidden_words(s):
    """oxjob #2729, in order: invisible characters inside words, printed line-break splits, invisible characters at
    word edges; repeated until nothing changes, because one step can make work for another ('gior-\u00ad nata' only
    becomes a line-break pair once the edge step drops the soft hyphen). Runs on whitespace-collapsed text, before the
    heading strip. A text that does not settle within _MAX_HIDDEN_ROUNDS comes back unchanged (idempotent)."""
    if not s or not isinstance(s, str) or not _has_hidden_word_chars(s):
        return s
    cur = s
    for _ in range(_MAX_HIDDEN_ROUNDS):
        nxt = drop_invisible_at_word_edges(join_line_break_splits(fix_invisible_in_words(cur)))
        if nxt == cur:
            return cur
        cur = nxt
    return s


# oxjob #2570: a pretty-printed deposit starts a new indented line after an inline tag
# ("<i>Cyprinus carpio</i>\n      , to"), and collapsing that whitespace to one space served "carpio , to".
# Whitespace holding a line break goes before closing punctuation (not a "." that starts a spaced ellipsis
# ". . .") and after an opening bracket. A space without a line break stays (French "Titre : sous-titre").
# Same output as r"[ \t\r\f\v]*\n\s*(?=[,:;?!)\]]|\.(?!\s\.))" then r"(?<=[(\[])[ \t\r\f\v]*\n\s*" -> "", in one
# linear pass over whole whitespace runs (those two backtrack quadratically on a long run).
_WRAP_RUN_RE = re.compile(r"(?<!\s)\s*\n\s*")
_SPACED_DOT_RE = re.compile(r"\s\.")
_LINE_SPACE = " \t\r\f\v"


def _wrap_run(m):
    s, run, end = m.string, m.group(0), m.end()
    nxt = s[end:end + 1]
    if nxt and (nxt in ",:;?!)]" or (nxt == "." and not _SPACED_DOT_RE.match(s, end + 1))):
        j = run.index("\n")
        while j > 0 and run[j - 1] in _LINE_SPACE:
            j -= 1
        return run[:j]
    if m.start() > 0 and s[m.start() - 1] in "([" and run.lstrip(_LINE_SPACE).startswith("\n"):
        return ""
    return run


def drop_wrap_whitespace(s):
    """Drop the deposit's line-break whitespace before closing punctuation and after an opening bracket.
    Run after tags are stripped and before whitespace collapses."""
    if not s or "\n" not in s:
        return s
    return _WRAP_RUN_RE.sub(_wrap_run, s)


def clean_title(title):
    """Clean a display title: mojibake + entities + strip-all-tags, then collapse whitespace.
    Preserves case and accents (it's display text, not the matching key). None/non-str pass
    through unchanged. Applied AFTER merge_key derivation so the matching key is unaffected."""
    if not title or not isinstance(title, str):
        return title
    cleaned = " ".join(drop_wrap_whitespace(clean_text(drop_final_sup_mark(title))).split()).strip()
    cleaned = drop_final_note_mark(cleaned)   # oxjob #3426
    return cleaned if cleaned else title
