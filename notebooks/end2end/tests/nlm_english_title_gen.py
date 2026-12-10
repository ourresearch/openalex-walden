#!/usr/bin/env python3
"""oxjob #3220: one source for CreateWorksBase's nlm_english_title_language (a PubMed record's English declaration).

The notebook's function is this module's `fn` output, character for character (test_nlm_english_title.py checks it);
oxjobs #3220 ran the same text as its dry run (body() with column names) and its unit cases (nlm_english_title_cases.py)
on Databricks. The rule: a work whose language is not en takes en when no PubMed record on it declares another language,
no curation sets it, its title equals (a-z0-9 key) the title of one of its PubMed records that declares en, the title
holds no run of a non-Latin script, and the title does not read as another language. "Reads as another language":
foreign function words F (lowercase, outside brackets and quotes; an all-caps title is lowered first; 'et al' dropped;
strong 1, weak 0.5; +0.5 for a non-English letter beside them; Hungarian o/u double acute 0.5) reach 1 and outweigh the
English ones E (strong 1, weak 0.5), counted on the same text. To change the rule: edit here, regenerate
(`python3 nlm_english_title_gen.py fn`), paste over the notebook's function, dry-run it, draw a fresh sample. Usage:
  nlm_english_title_gen.py fn                          -> the CREATE OR REPLACE FUNCTION text for the notebook
  nlm_english_title_gen.py body T L CURATED KEYS DECL  -> the same expression over SQL expressions (dry run, cases)
"""
import sys

F_STRONG = """und zum zur mit für bei über eine einer eines einem einen ist auf nach aus als wie nicht sich durch oder vom
beim unter gegen zwischen sowie im das dem den des ein zu ihre seine
les une dans pour sur avec au aux est chez où ou sont leur ces cette qui que un à
los las del con por para una sobre su sus entre como desde tras
dos em nos nas com um uma ao às é pelo pela seu sua
il gli della delle dei degli sul sulla nella nel alla che tra fra dal dalla nei negli
het een voor bij aan naar uit zijn niet tot onder
vir nie deur oor ook
dla przez przy oraz jest się lub
och av för på til og ved ett som är hos vid
quae sunt quod atque seu
ve ile bir için olarak és az egy při jako ili kod
dan yang untuk dengan pada dari ang ng mga kaj estas amb dels els als și în cu pentru din ir kaip ja sekä ning
ne pas nous vous di e y o""".split()

F_WEAK = """de la le der die da du el i en os na po ze w z al lo ed se sin per par op met door med er om af
cum ad ex pro sub non je za od iz sa u v k tai et""".split()

E_STRONG = """the of and with from by are were its their into between during after using which this that what how why
does has have been versus among without within through should could than when where these those our your can
study studies report review treatment for new not""".split()

E_WEAK = "a an in on to or is at as be".split()

for w in F_STRONG + F_WEAK:
    assert w == w.lower()
dup = set(F_STRONG) & set(F_WEAK) | (set(E_STRONG) | set(E_WEAK)) & (set(F_STRONG) | set(F_WEAK))
assert not dup, dup

LB = "(?<![\\\\p{L}\\\\p{N}\\'’./@-])"  # SQL literal text: \\p{L} -> regex \p{L}
LA = "(?![\\\\p{L}\\\\p{N}\\'’.@-])"


def alt(words):
    return "|".join(sorted(set(words), key=lambda w: (-len(w), w)))



BR = "'\\\\([^)]*\\\\)|\\\\[[^\\\\]]*\\\\]|“[^”]*”|\"[^\"]*\"'"


def body(title="w_title", language="w_language", curated="w_language_is_curated", keys="w_nlm_en_title_keys",
         declared="w_has_nlm_declared_language"):
    """The function's RETURN expression; with column names it is the dry run's inline expression. Title and language are
    bound once (nlm_w.t, nlm_w.l) as #3108 does, so a caller may pass expressions."""
    T, L = "nlm_w.t", "nlm_w.l"
    key = f"regexp_replace(lower({T}), '[^a-z0-9]', '')"
    tc0 = (f"regexp_replace(CASE WHEN {T} RLIKE '\\\\p{{Ll}}' THEN {T} ELSE lower({T}) END, "
           f"'(?i)(?<![\\\\p{{L}}])et\\\\.?\\\\s+al(?![\\\\p{{L}}])', ' ')")
    tf0 = f"concat(lower(substr(regexp_replace(tc, {BR}, ' '), 1, 1)), substr(regexp_replace(tc, {BR}, ' '), 2))"
    fs = f"size(regexp_extract_all(tf, '{LB}({alt(F_STRONG)}){LA}', 0))"
    fe = f"size(regexp_extract_all(tf, '(?<![\\\\p{{L}}])[\\'’]n{LA}', 0))"
    fw = f"size(regexp_extract_all(tf, '{LB}({alt(F_WEAK)}){LA}', 0))"
    fl = f"size(regexp_extract_all(tf, '(?<![\\\\p{{L}}])(d|l|qu|n|s|j|c)[\\'’](?=\\\\p{{L}})', 0))"
    es = f"size(regexp_extract_all(lower(tf), '{LB}({alt(E_STRONG)}){LA}', 0))"
    ew = f"size(regexp_extract_all(lower(tf), '{LB}({alt(E_WEAK)}){LA}', 0))"
    hu = "CASE WHEN tf RLIKE '[őűŐŰ]' THEN 1 ELSE 0 END"  # Hungarian-only letters
    dia = "tf RLIKE '[äöüßàâçéèêëîïôûùœñáíóúãõìòąćęłńśźżåøæčďěňřšťžůőűğış]'"
    nonlatin = "'[\\\\p{IsHan}\\\\p{IsHiragana}\\\\p{IsKatakana}\\\\p{IsHangul}\\\\p{IsCyrillic}\\\\p{IsArabic}\\\\p{IsHebrew}\\\\p{IsThai}\\\\p{IsDevanagari}]{2}'"
    return f"""CASE WHEN coalesce(size({keys}), 0) <= 0 OR coalesce({declared}, FALSE) OR coalesce({curated}, FALSE) THEN {language}
  ELSE element_at(transform(array(named_struct('t', {title}, 'l', {language})), nlm_w ->
  CASE WHEN {L} IS NULL OR {L} = 'en' OR {T} IS NULL
       OR NOT coalesce(array_contains({keys}, {key}), FALSE)
       OR NOT {key} RLIKE '[a-z]{{2}}'
       OR {T} RLIKE {nonlatin} THEN {L}
  ELSE element_at(transform(array({tc0}), tc ->
    element_at(transform(array({tf0}), tf ->
      element_at(transform(array(array({fs} + {fe}, {fw} + {fl} + {hu}, {es}, {ew})), c ->
        element_at(transform(array(c[0] + 0.5 * c[1] + CASE WHEN c[0] + c[1] > 0 AND {dia} THEN 0.5 ELSE 0 END), f ->
          CASE WHEN f >= 1 AND f > c[2] + 0.5 * c[3]
          THEN {L} ELSE 'en' END), 1)), 1)), 1)), 1) END), 1) END"""


def fn_text(name="nlm_english_title_language"):
    """The notebook's function (parameters prefixed w_, as #3108's)."""
    return (f"CREATE OR REPLACE FUNCTION {name}(\n"
            "    w_title STRING, w_language STRING, w_language_is_curated BOOLEAN, w_nlm_en_title_keys ARRAY<STRING>,\n"
            "    w_has_nlm_declared_language BOOLEAN\n"
            "  )\n  RETURNS STRING\n  RETURN\n" + body() + ";")


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "fn":
        print(fn_text())
    elif cmd == "body":
        print(body(*sys.argv[2:7]))
    else:
        sys.exit(__doc__)
