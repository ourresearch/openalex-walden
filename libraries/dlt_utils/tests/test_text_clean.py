"""Unit tests for oxjob #807 text cleaning (entities + mojibake + strip-all-tags).

Pure-Python (no Spark) — run with `python -m pytest test_text_clean.py` or `python test_text_clean.py`.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "openalex", "dlt"))
import text_clean as tc  # noqa: E402


# --- HTML entities ---------------------------------------------------------- #

def test_named_entity():
    assert tc.clean_title("Vuln&eacute;rabilit&eacute;") == "Vulnérabilité"

def test_decimal_and_hex_entities():
    assert tc.clean_title("caf&#233; / caf&#xe9;") == "café / café"

def test_double_encoded_entity():
    # &amp;eacute; -> &eacute; -> é  (needs iteration)
    assert tc.clean_title("Universit&amp;eacute;") == "Université"

def test_amp_and_literal_ampersand_preserved():
    assert tc.clean_title("Chips &amp; Fish") == "Chips & Fish"
    assert tc.clean_title("AT&T and R&D") == "AT&T and R&D"  # not valid entities -> untouched

def test_cnrs_example_findability():
    # The CNRS-reported title must decode to accented form.
    assert "vulnérabilité" in tc.clean_title("La vuln&eacute;rabilit&eacute; des syst&egrave;mes").lower()


# --- Mojibake (ported #801 core) -------------------------------------------- #

def test_basic_mojibake():
    assert tc.clean_title("UniversitÃ© de MontrÃ©al") == "Université de Montréal"

def test_entity_encoded_mojibake():
    # &Atilde;&copy; decodes to "Ã©" (real mojibake bytes) which must then be repaired to "é".
    assert tc.clean_title("Universit&Atilde;&copy;") == "Université"

def test_clean_text_is_noop_on_clean_accents():
    assert tc.clean_title("Économie et société") == "Économie et société"


# --- French-typography NBSP must NOT be treated as mojibake (FP guard) ------- #

def test_french_nbsp_not_mangled():
    s = "UNIVERSITÉ PARIS"  # É + NBSP — legit French typography, not mojibake
    assert tc.clean_title(s) == "UNIVERSITÉ PARIS"  # NBSP collapses to space, É preserved


# --- Tag stripping ---------------------------------------------------------- #

def test_strip_inline_tags():
    assert tc.clean_title("<i>Escherichia coli</i> growth") == "Escherichia coli growth"

def test_strip_jats():
    assert tc.clean_title("<jats:p>Hello</jats:p> world") == "Hello world"

# --- Inline tags close up; structural tags become a space ------------------- #
# Both wrong answers are unsearchable: a space inside `CO<sub>2</sub>` splits one token in two,
# and no space around `<h3>` welds a heading to the neighbouring sentence.

def test_subscript_superscript_close_up():
    assert tc.clean_title("Reducing CO<sub>2</sub> emissions") == "Reducing CO2 emissions"
    assert tc.clean_title("an area of 5 m<sup>2</sup>") == "an area of 5 m2"
    assert tc.clean_title("H<sub>2</sub>O and CH<sub>4</sub>") == "H2O and CH4"

def test_elsevier_inf_is_subscript():
    # <inf> is Elsevier's subscript spelling — 229K occurrences in the corrupted-abstract census.
    assert tc.clean_title("minimizing CO<inf>2</inf> and other emissions") == (
        "minimizing CO2 and other emissions"
    )

def test_inline_formatting_closes_up_midword():
    # Real corpus row: "offshore S<span>&atilde;</span>o Tom&eacute;" must not become "S ã o".
    assert tc.clean_title("offshore S<span>&atilde;</span>o Tom&eacute;") == "offshore São Tomé"
    assert tc.clean_title("Na<b>N</b>oparticles") == "NaNoparticles"

def test_structural_tags_still_separate_words():
    # 2.4M <h3> occurrences are structured-abstract headings; welding them to the surrounding
    # sentence is exactly the failure the space is there to prevent.
    assert tc.clean_title("outcomes.<h3>SIGNIFICANCE STATEMENT</h3>Bupropion works") == (
        "outcomes. SIGNIFICANCE STATEMENT Bupropion works"
    )
    assert tc.clean_title("line one<br>line two") == "line one line two"
    assert tc.clean_title("<p>alpha</p><p>beta</p>") == "alpha beta"

def test_namespace_prefix_ignored_when_classifying():
    # The same element arrives under many prefixes: mml:mi / m:mi / mi, jats:p / jats1:p / ns4:p.
    assert tc.clean_title("x<mml:msub><mml:mi>i</mml:mi></mml:msub>y") == "xiy"
    assert tc.clean_title("x<m:msub><m:mi>i</m:mi></m:msub>y") == "xiy"
    assert tc.clean_title("one<jats1:p>two</jats1:p>") == "one two"
    assert tc.clean_title("one<ns4:p>two</ns4:p>") == "one two"

def test_mathml_leaves_close_up_but_wrappers_separate():
    # Leaf/grouping math closes up: <mi>x</mi><mo>+</mo><mi>y</mi> is the expression "x+y".
    assert tc.clean_title("<mml:mrow><mml:mi>x</mml:mi><mml:mo>+</mml:mo><mml:mi>y</mml:mi></mml:mrow>") == "x+y"

def test_mathml_annotation_does_not_weld_duplicate_representations():
    # MathML carries the same expression twice — presentation markup AND a TeX <annotation>.
    # Treating the wrapper as inline welds them into one junk token ("x+yx+y"). ~4% of
    # annotation-bearing corpus rows have no whitespace between the elements to save us.
    s = ("<mml:math><mml:semantics><mml:mrow><mml:mi>x</mml:mi><mml:mo>+</mml:mo>"
         "<mml:mi>y</mml:mi></mml:mrow>"
         "<mml:annotation encoding=\"TeX\">x+y</mml:annotation></mml:semantics></mml:math>")
    assert tc.clean_title(s) == "x+y x+y"

def test_formula_wrapper_separates_from_prose():
    # An unspaced formula wrapper must not weld the maths onto the neighbouring word.
    assert tc.clean_title("shown<inline-formula><tex-math>$L_X$</tex-math></inline-formula>here") == (
        "shown $L_X$ here"
    )

def test_unknown_tag_defaults_to_space():
    # Splitting leaves two real searchable words; welding creates a junk token that matches
    # nothing, so an unrecognised tag takes the recoverable failure. (An unknown name counts as a
    # tag when it is closed later or carries an attribute value; oxjob #1928.)
    assert tc.clean_title("alpha<weirdtag>beta</weirdtag>") == "alpha beta"
    assert tc.clean_title('alpha<weirdtag class="x">beta') == "alpha beta"

def test_math_inequality_preserved():
    # "< 0.05" and "a > b" are NOT tags (space after '<') -> preserved.
    assert tc.clean_title("Effect at p < 0.05 in group A > B") == "Effect at p < 0.05 in group A > B"
    assert tc.clean_title("for i < j > k in the loop") == "for i < j > k in the loop"

def test_truncated_trailing_tag_removed():
    # OAI titles truncated at a length cap leave a dangling unclosed tag.
    assert tc.clean_title("Preparation of an <i") == "Preparation of an"
    assert tc.clean_title("Identification of </jats:p") == "Identification of"
    assert tc.clean_title("u ( 0 ) = 0 , D T</mml:") == "u ( 0 ) = 0 , D T"


# --- SECURITY: decoding must not arm XSS (strip-all-tags => inert) ----------- #

def _no_markup(s):
    """No markup-named tag and no live event handler or script URL survives. A `<` before a word
    that is not markup is text and may stay (oxjob #1928), so the check is on names, not on `<`."""
    import re
    for m in re.finditer(r"</?([A-Za-z][A-Za-z0-9._-]*)", s):
        assert m.group(1).lower() not in tc._MARKUP_NAMES - tc._WORD_NAMES, f"tag survived: {s!r}"
    assert not re.search(r"(?i)\bon[a-z]+\s*=|javascript:", s), f"handler survived: {s!r}"

def test_injection_script():
    _no_markup(tc.clean_title("Title &lt;script&gt;alert(1)&lt;/script&gt;"))

def test_injection_double_encoded_script():
    _no_markup(tc.clean_title("Title &amp;lt;script&amp;gt;alert(1)&amp;lt;/script&amp;gt;"))

def test_injection_numeric_script():
    _no_markup(tc.clean_title("Title &#60;script&#62;alert(1)&#60;/script&#62;"))

def test_injection_img_onerror():
    _no_markup(tc.clean_title("Title &lt;img src=x onerror=alert(1)&gt;"))

def test_injection_svg_onload():
    _no_markup(tc.clean_title("Title &lt;svg/onload=alert(1)&gt;"))


def test_injection_unknown_element_with_handler():
    # Browsers run handlers on unknown elements too; a tag-shaped span carrying one always goes.
    _no_markup(tc.clean_title("Title &lt;x onclick=alert(1)&gt;"))
    _no_markup(tc.clean_title("Title &lt;x onclick=alert(1) (y&gt;"))
    _no_markup(tc.clean_title('Title &lt;a href="javascript:alert(1)"&gt;x&lt;/a&gt;'))

def test_injection_script_with_bare_attribute_and_dangerous_bare_elements():
    _no_markup(tc.clean_title("Title &lt;script x&gt;alert(1)"))
    for name in ("script", "svg", "math", "iframe", "style", "noscript", "template", "textarea"):
        out = tc.clean_title(f"Title &lt;{name}&gt;payload")
        assert f"<{name}" not in out.lower(), out

def test_injection_handler_in_a_stretch_that_is_not_a_clean_tag():
    # A browser reads "<i onclick=... x ... >" as one tag even with text in between; it must not survive.
    _no_markup(tc.clean_title("a &lt;i onclick=alert(1) x&lt;b&gt;y and p&gt;0.05"))
    _no_markup(tc.clean_title("a &lt;img src=x onerror=alert(1) &lt;3&gt;"))
    assert tc.clean_title("onset (&lt;age 25 years) one = 5 and p&gt;0.05") == "onset (<age 25 years) one = 5 and p>0.05"

def test_cut_off_tags_at_the_end():
    for s, want in [("of the algebra <mml:math xmlns:", "of the algebra"), ("P ( Y n = k <mml:mo st", "P ( Y n = k"),
                    ("in an economy<span xml:lang", "in an economy"), ('see <a href="http://x.org/a', "see"),
                    ("comment </p --> more", "comment more"),
                    ("D(P/spl par/Q)</spl infin/. We ask when p>0", "D(P\u2225Q)<\u221e. We ask when p>0"),  # #3426 decodes the codes
                    ("Δt <p for a buildup test", "Δt <p for a buildup test"), ("values at <LOD in", "values at <LOD in")]:
        assert tc.clean_title(s) == want, (s, tc.clean_title(s))


def test_injection_truncated_handler_at_end():
    _no_markup(tc.clean_title("Title &lt;x onmouseover=alert(1)"))


# --- A less-than that is not markup is text (oxjob #1928) ------------------- #
# The old rule removed every '<'+letter up to the next '>' (or the end of the text), cutting a median
# 17 words from ~24K Crossref abstracts. Cases below are real deposits (DOIs in comments).

def test_inequality_before_a_word_keeps_the_rest_of_the_abstract():
    # 10.1071/mf9941007 kept 21 of 277 words; 10.1046/j.1365-2796.1997.90111000.x 12 of 102.
    s = "otoliths of juveniles (&lt;I00 days old) were read. Ages agreed in 90% of fish &gt;1 year old."
    assert tc.clean_title(s) == "otoliths of juveniles (<I00 days old) were read. Ages agreed in 90% of fish >1 year old."
    s = "developed severe, systemic, early onset (&lt;age 25 years) disease. The proband had p&gt;0.05."
    assert tc.clean_title(s) == "developed severe, systemic, early onset (<age 25 years) disease. The proband had p>0.05."

def test_inequality_chains_and_detection_limits():
    assert tc.clean_title("in the range 30&lt;Rλ&lt;130 we find") == "in the range 30<Rλ<130 we find"     # 10.1063/1.868219
    assert tc.clean_title("salinity CK&lt;RSA&lt;RS&lt;RSB was") == "salinity CK<RSA<RS<RSB was"     # 10.1002/ldr.5442
    assert tc.clean_title("patients who had &lt;VGPR (P = 0.05) and") == "patients who had <VGPR (P = 0.05) and"
    assert tc.clean_title("losartan &lt;telmisartan &lt;irbesartan via CYP2C9") == "losartan <telmisartan <irbesartan via CYP2C9"
    assert tc.clean_title("values were &lt;LOD") == "values were <LOD"              # trailing, not a cut-off tag
    assert tc.clean_title("for all 0&lt;x&lt;1 and p&lt;a.") == "for all 0<x<1 and p<a."

def test_angle_quoted_titles_and_names_stay():
    assert tc.clean_title("Study on Close-Up Shots in Film &lt;The Throne&gt;(2015)") == (
        "Study on Close-Up Shots in Film <The Throne>(2015)")
    assert tc.clean_title("&lt;Hygrophila phlomoides&gt; Nees (Acanthaceae), a new record") == (
        "<Hygrophila phlomoides> Nees (Acanthaceae), a new record")
    assert tc.clean_title("life was &lt;the only Sun in the sky&gt;, and") == "life was <the only Sun in the sky>, and"
    assert tc.clean_title("&lt;uo&gt; and &lt;uu&gt; for /wu/") == "<uo> and <uu> for /wu/"     # graphemes
    assert tc.clean_title("Film &lt;Comment&gt; review") == "Film <Comment> review"           # a word, no markup around
    assert tc.clean_title("write to &lt;fimte@fimte.org&gt;") == "write to <fimte@fimte.org>"
    assert tc.clean_title("see &lt;http://www.adaa.org/&gt;") == "see <http://www.adaa.org/>"

def test_word_named_tags_are_markup_inside_marked_up_text():
    assert tc.clean_title("<sec><title>Background</title><p>We study</p></sec>") == "Background We study"
    assert tc.clean_title("<jats:title>Background") == "Background"

def test_markup_still_removed_next_to_text_less_thans():
    s = "&lt;jats:p&gt;Doses &lt;5 mg and &lt;LOD in &lt;i&gt;E. coli&lt;/i&gt;&lt;/jats:p&gt;"
    assert tc.clean_title(s) == "Doses <5 mg and <LOD in E. coli"
    assert tc.clean_title('a <span style="font-size: 12pt;>x</span> b') == "a x b"   # malformed but markup
    assert tc.clean_title("grade <I (n=5) vs grade >II") == "grade <I (n=5) vs grade >II"  # not markup

def test_reversed_tags_are_repaired():
    # USP theses and some IEEE titles arrive with every tag's brackets swapped.
    assert tc.clean_title("em &gt;i&lt;Pinus&gt;/i&lt; tropicais") == "em Pinus tropicais"
    assert tc.clean_title("&gt;b&lt;Consumo de peixe&gt;/b&lt;: análise") == "Consumo de peixe: análise"
    assert tc.clean_title("Cr&gt;sup&lt;4+&gt;/sup&lt; ions") == "Cr4+ ions"
    assert tc.clean_title("for j&gt;i&lt;n and k") == "for j>i<n and k"   # no swapped closing tag: prose
    # Real tags side by side are not swapped ones: ">/p<" here ends </sup> and starts <sup>.
    assert tc.clean_title("n&lt;sup&gt;+&lt;/sup&gt;/p&lt;sup&gt;+&lt;/sup&gt; poly-Si") == "n+/p+ poly-Si"
    assert tc.clean_title("(Al<sub>2</sub>O<sub>3</sub>/B<sub>4</sub>C)") == "(Al2O3/B4C)"
    assert tc.clean_title("HER2<sup>+</sup>/HR<sup>−</sup> Trial") == "HER2+/HR− Trial"

def test_attribute_check_stays_linear():
    # An unquoted value that could stop at any `/` made the attribute pattern backtrack
    # exponentially ("x=a/b=a/b=..."): 30 segments took minutes, so one deposit could stall a task.
    import time
    t = time.perf_counter()
    tc.strip_tags('<a href=http://x.org/q?a=1' + '/b=2' * 60 + '">x')
    tc.strip_tags('<jats:p x=a' + '/b=a' * 60 + '">x')
    assert time.perf_counter() - t < 1.0
    assert tc.clean_title('<a href=http://x.org/q?a=1>link</a> text') == "link text"


def test_emergent_tag_is_stripped_in_the_same_call():
    # Removing inner markup can leave a new tag-shaped span; the result must already be final,
    # because the ES sync cleans the stored abstract again (#191.1).
    s = "velocity &lt;<jats:italic>u</jats:italic>&gt; across"
    once = tc.clean_text(s)
    assert tc.clean_text(once) == once


# --- Idempotency + None-safety ---------------------------------------------- #

def test_idempotent():
    for s in ["Universit&eacute;", "UniversitÃ©", "<i>x</i> &lt;b&gt;", "clean text",
              "(&lt;I00 days old) &gt; x", "Film &lt;The Throne&gt;", "&gt;i&lt;Pinus&gt;/i&lt;",
              "a &lt;<i>u</i>&gt; b", "values &lt;LOD", "<sec><title>T</title></sec> &lt;Comment&gt;"]:
        once = tc.clean_title(s)
        assert tc.clean_title(once) == once, f"not idempotent: {s!r}"

def test_clean_text_idempotent_for_abstract_path():
    # clean_abstract_text runs clean_text twice (once directly, once via inverted index) —
    # clean_text must be a fixpoint after one application.
    for s in ["A &lt;jats:p&gt;study&lt;/jats:p&gt; of caf&#233;", "UniversitÃ©"]:
        once = tc.clean_text(s)
        assert tc.clean_text(once) == once, f"clean_text not idempotent: {s!r}"

# --- Abstract heading (oxjob #2059) ------------------------------------------- #

def test_abstract_heading_dropped():
    # served abstracts, 19 Nov 2026
    for s, want in [
        ("Abstract Celtic languages are today restricted", "Celtic languages are today restricted"),
        ("ABSTRACT Coastal wetlands are critical", "Coastal wetlands are critical"),
        ("A BSTRACT Coastal wetlands are critical", "Coastal wetlands are critical"),
        ("abstract: The purpose of this pilot study", "The purpose of this pilot study"),
        ("Abstract: the article talks about the central idea", "the article talks about the central idea"),
        ("Abstract. Changes in the global temperature balance", "Changes in the global temperature balance"),
        ("Abstract – An experimental scaling study", "An experimental scaling study"),
        ("Abstract-We propose Geometric Ensembles", "We propose Geometric Ensembles"),
        ("ABSTRACT:rn our research", "rn our research"),
        ("Abstract Abstract The paper describes", "The paper describes"),
        ("Abstract: ABSTRACT. We study", "We study"),
        ("Abstract β‐Ga2O3 is a promising wide band gap material", "β‐Ga2O3 is a promising wide band gap material"),
        ("Abstract 1. Introduction", "1. Introduction"),
        ("Abstract", ""),
        ("ABSTRACT:", ""),
    ]:
        assert tc.strip_abstract_heading(s) == want, s


def test_abstract_word_in_a_sentence_kept():
    for s in ["Abstract of purchase showing the negotiated prices", "Abstract in the thesis is a must",
              "Abstract not available Bangladesh J Medicine 2022", "Abstracts of the 12th Congress",
              "Abstractly, the model", "Abstract, concrete and mixed nouns", "The Abstract shows",
              "Abstract p-Coumaric acid (p-CA) is a key precursor", ""]:
        assert tc.strip_abstract_heading(s) == s, s
    assert tc.strip_abstract_heading(None) is None


def test_abstract_heading_strip_idempotent():
    for s in ["Abstract Abstract The paper", "ABSTRACT: Abstract the x", "Abstract The Abstract of", "A BSTRACT A BSTRACT"]:
        once = tc.strip_abstract_heading(s)
        assert tc.strip_abstract_heading(once) == once, s


# --- Deposit line breaks before punctuation (oxjob #2570) ---------------------- #

def test_line_break_before_punctuation_dropped():
    # Crossref deposits, 23 Nov 2026
    for s, want in [
        ("<i>Nāpōwawā‘enakaulua</i>\n                    : A Close Quasar Pair at Cosmic Dawn",
         "Nāpōwawā‘enakaulua: A Close Quasar Pair at Cosmic Dawn"),                           # W7214765603
        ("<i>lordif</i>\n          : An R Package for Detecting Differential Item Functioning",
         "lordif: An R Package for Detecting Differential Item Functioning"),                 # W2149457559
        ("common carp, <i>Cyprinus carpio</i>\n          , to transportation",
         "common carp, Cyprinus carpio, to transportation"),                                  # 10.1111/are.15564
        ("<i>CHES-1-like</i>\r\n  , the ortholog", "CHES-1-like, the ortholog"),
        ("Ruling <i>The Void</i>\n ; a decade on", "Ruling The Void; a decade on"),
        ("Do they <i>work</i>\n   ? Evidence", "Do they work? Evidence"),
        ("Professor Arthur Holmes</i>\n  . W. B. Harland", "Professor Arthur Holmes. W. B. Harland"),
        ("ends at <sup>2</sup>\n  ] here", "ends at 2] here"),
    ]:
        assert tc.clean_title(s) == want, (s, tc.clean_title(s))


def test_line_break_inside_brackets_dropped():
    for s, want in [
        ("Pepper (\n  <i>Capsicum annuum</i>\n  )", "Pepper (Capsicum annuum)"),                 # W2338700571
        ("Karanja Oil (\n<i>Pongamia pinnata</i>\n)", "Karanja Oil (Pongamia pinnata)"),
        ("Benzo[\n  <i>a</i>\n  ]Phenazinum", "Benzo[a]Phenazinum"),                            # W4211042059
        ("rice (\n  <i>Oryza sativa</i>\n  L.)", "rice (Oryza sativa L.)"),
    ]:
        assert tc.clean_title(s) == want, (s, tc.clean_title(s))


def test_spaces_without_a_line_break_stay():
    for s in ["Titre : sous-titre", "Pourquoi ? Parce que", "Karanja Oil ( Pongamia pinnata )",
              "H 2 O 2 and B 12", "p < 0.001 ( n = 5 )"]:
        assert tc.clean_title(s) == s, s
    # a line break before a word, or before an opening bracket, is an ordinary space
    assert tc.clean_title("<i>E. coli</i>\n   growth (\n<i>in vitro</i>\n)") == "E. coli growth (in vitro)"
    assert tc.clean_title("first line\n  (second)") == "first line (second)"


def test_spaced_ellipsis_after_line_break_kept():
    # SSRN teasers (W2263093376): "market.\n. . ." must not become "market.. . ."
    assert tc.clean_title("into the market.\n . . . The paper") == "into the market. . . . The paper"
    assert tc.clean_title("words\n...more") == "words...more"


def test_drop_wrap_whitespace_idempotent():
    for s in ["<i>x</i>\n  , y", "(\n<i>a</i>\n)", "a.\n . . .", "plain"]:
        once = tc.clean_title(s)
        assert tc.clean_title(once) == once, s
    assert tc.drop_wrap_whitespace(None) is None
    assert tc.drop_wrap_whitespace("") == ""


def test_drop_wrap_whitespace_stays_fast_on_long_whitespace():
    import time
    for s in ["a" + "\n" * 20000 + "b", "a" + " \n" * 20000 + "b", "a" + " " * 20000 + "b"]:
        t = time.time()
        tc.clean_title(s)
        assert time.time() - t < 2, len(s)


def test_none_and_nonstr_passthrough():
    assert tc.clean_title(None) is None
    assert tc.clean_title("") == ""
    assert tc.clean_title(123) == 123  # non-str untouched



# --- oxjob #2689: a space back at glued sentence and heading joins ----------- #

GLUED = [
    ("Batteries need a fast response.Starting from oxides we built anodes.",
     "Batteries need a fast response. Starting from oxides we built anodes."),
    ("Het was moeilijk in die tijden.Maar ook toen werd er veel gewerkt.",
     "Het was moeilijk in die tijden. Maar ook toen werd er veel gewerkt."),
    ("The study had some limitations?Data were scarce for most regions.",
     "The study had some limitations? Data were scarce for most regions."),
    ("Values differed between groups (P<0.05).The groups were matched.",
     "Values differed between groups (P<0.05). The groups were matched."),
    ("The rate was 12.5%.Therefore the authors called it high.",
     "The rate was 12.5%. Therefore the authors called it high."),
    ("Used in many settings [19].Technologies like these are common now.",
     "Used in many settings [19]. Technologies like these are common now."),
    ("He said \u201cstop.\u201dThen he left the building for good.",
     "He said \u201cstop.\u201d Then he left the building for good."),
    ("Значение было высоким.Новое исследование показало иное.",
     "Значение было высоким. Новое исследование показало иное."),
    ("Cancer is widespread.Objective:The aim was to measure it here.",
     "Cancer is widespread. Objective: The aim was to measure it here."),
    ("We studied squamous carcinoma.MethodsThe cohort had 300 people.ResultsMost were well.ConclusionsIt works.",
     "We studied squamous carcinoma. Methods The cohort had 300 people. Results Most were well. Conclusions It works."),
    ("BackgroundThe cohort had 300 people.Methods:We followed them up for years.",
     "Background The cohort had 300 people. Methods: We followed them up for years."),
    ("Some were low.MethodsThe cohort was small.ResultsMost improved over time.Conclusion:It helps.",
     "Some were low. Methods The cohort was small. Results Most improved over time. Conclusion: It helps."),
    ("Differences were significant.CONCLUSIONS:The drug works in patients.",
     "Differences were significant. CONCLUSIONS: The drug works in patients."),
    ("Riders in road cycling.HighlightsNormative values given.Results:Most were fit.",
     "Riders in road cycling. Highlights Normative values given. Results: Most were fit."),
    ("Smith et al.The results held across all of the tested cases.",
     "Smith et al. The results held across all of the tested cases."),
    ("Compared to the normal tissues.Conclusion.This study found more cells.",
     "Compared to the normal tissues. Conclusion. This study found more cells."),
    ("Usado em diversos contextos humanos.Resumo.Este trabalho apresenta dados.",
     "Usado em diversos contextos humanos. Resumo. Este trabalho apresenta dados."),
]

KEPT = [
    "Write to mailto:Julian.Gutt@awi.de for details about the cruise data.",
    "Data in Andedkar et al. (2016) Contr.Min.Pet. 171:71. for this region.",
    "Follow https://www.facebook.com/Surya.Citra.TV for the latest news here.",
    "We call java.lang.String from the parser in the code base for this.",
    "The supplement is report.Pdf with all the data for every reader here.",
    "Keep e.g.The and i.e.Results as written; U.S.A. stays as it is here.",
    "Ratios Ser:Thr and 10:30 and doi:10.1000/xyz stay as they are here.",
    "Effectual.Theanswertotheproblemisthatnoonehasaspaceatallhere.Whyisthat",
    "Values of 0.5 and 3.14 and v2.0 and pH 7.4 are not joins in this text.",
    "As in Anales Jard.Bot.Madrid 39(2): 495 and the other floras listed here.",
    # code, packages, versions, domains
    "We used pd.DataFrame and np.Array with torch.Tensor in the model here.",
    "Layers were nn.Linear(512) and app.context.Loader in this code base.",
    "Version v2.0.Beta of the tool and the docs at Example.Github.Io here.",
    "Our sys.settings.Config and my.abstract.Class keep their dots in this text.",
    # headings mid-sentence, in URLs and identifiers, or in lower case
    "The BackgroundWorker class and the ObjectiveFunction are used in it.",
    "Students in the AimHigher programme took part in the study last year.",
    "See https://example.org/MethodsTheStudy and https://example.org/Objective:The today.",
    "We searched title/abstract:diabetes with keywords:stroke and background:white.",
    "Call get_BackgroundColor and plot_ResultsTable in the analysis code here.",
    "BackgroundWorker executes tasks on a separate thread in this framework.",
    "Available components: BackgroundWorker handles events. ObjectiveFunction returns the score.",
    "Edges came from cv2.Canny and cv2.GaussianBlur in the image pipeline here.",
    "The model used model.Conv2D(32) and tf2.GradientTape with audio.Mp3 files here.",
    "Mientras que en el duplex d(ga.Ga)n se forman pares de bases de tipo Hoogsteen.",
    "The enzyme [Cu.Zn] superoxide dismutase was measured in all of the samples here.",
    "Our app.Context.Loader and org.Summary.Builder keep their dots in this text here.",
    "We used the stand-alone Pop!World app and Yahoo!Japan answers for this study here.",
]


def test_glued_joins_get_a_space():
    for raw, want in GLUED:
        assert tc.space_sentence_joins(raw) == want, raw


def test_identifiers_and_spaceless_texts_kept():
    for raw in KEPT:
        assert tc.space_sentence_joins(raw) == raw, raw


def test_space_sentence_joins_idempotent():
    chained = "BackgroundObjectiveMethodsResultsConclusionsThe study. " * 3
    for raw in [g for g, _ in GLUED] + KEPT + [chained, "(1).The.Next one is odd but must settle in rounds here."]:
        once = tc.space_sentence_joins(raw)
        assert tc.space_sentence_joins(once) == once, raw


def test_space_sentence_joins_passes_none_and_empty():
    assert tc.space_sentence_joins(None) is None
    assert tc.space_sentence_joins("") == ""


def test_long_run_left_alone():
    run = "a" * 150 + ".The" + "b" * 150
    text = ("word " * 40) + run + " and more words follow here."
    assert tc.space_sentence_joins(text) == text


# --- oxjob #2729: invisible characters inside words; printed line-break splits --- #

INVISIBLE = [
    ("Acute my\u00adocardial infarction was seen.", "Acute myocardial infarction was seen."),
    ("In the title compound the mol\u00adecule is planar.", "In the title compound the molecule is planar."),
    ("Housing Aff\u200bordability in cities", "Housing Affordability in cities"),
    ("Er hat es offenge\u2060hal\u2060ten.", "Er hat es offengehalten."),
    ("The erythroid-d\ufefferived cells", "The erythroid-derived cells"),
    ("Sie\u200eben Jahre", "Sieben Jahre"),
    ("DE EXTRAC\u00adCION Y", "DE EXTRACCION Y"),
    ("m\u00adRNA and m\u2060RNA and e\u200bGFR levels", "mRNA and mRNA and eGFR levels"),       # never a space here
    ("thin\u00adfilm transistors and a Chi\u00adsquare test", "thin-film transistors and a Chi-square test"),  # compounds
    ("\u0628\u0647\u200c\u00ad\u0637\u0648\u0631\u06cc", "\u0628\u0647\u200c\u0637\u0648\u0631\u06cc"),                                  # joiner kept, no second one
    ("\u0645\u06cc\u00ad\u200c\u0634\u0648\u062f", "\u0645\u06cc\u200c\u0634\u0648\u062f"),                                        # either side of it
    ("UNA APLICACI\u00d3\u00adN DEL M\u00c9\u00adTODO", "UNA APLICACI\u00d3N DEL M\u00c9TODO"),           # all caps: not mojibake
    ("\u0627\u0644\u00ad\u0643\u062a\u0627\u0628 \u0627\u0644\u0639\u0631\u0628\u064a", "\u0627\u0644\u0643\u062a\u0627\u0628 \u0627\u0644\u0639\u0631\u0628\u064a"),  # Arabic: deleted, no ZWNJ
    ("\u0639\u0644\u0649\u200e\u0639\u0645\u0644\u0627\u0621 \u0648\u00ad\u0647\u064a", "\u0639\u0644\u0649\u200e\u0639\u0645\u0644\u0627\u0621 \u0648\u0647\u064a"),  # Arabic: marks stay
    ("one\u200bbenign\u200btumor\u200bgroup and\u200bthe\u200brest", "one benign tumor group and the rest"),  # ZWSP as separator
    ("Na\u0301\u00adme mit Akzent", "Na\u0301me mit Akzent"),            # a combining accent before the character
    # a lost space: lowercase then capital
    ("Many were treated.Conclusions\ufeffWe found more cases.", "Many were treated.Conclusions We found more cases."),
    ("Held in Chicago\u200bIn 2020 the meeting moved.", "Held in Chicago In 2020 the meeting moved."),
    # Persian: a ZWNJ position (soft hyphen, RLM, LRM)
    ("این می\u00adشود", "این می\u200cشود"),
    ("نظام\u200fهای مهم\u200eترین",
     "نظام\u200cهای مهم\u200cترین"),
]

INVISIBLE_KEPT = [
    "การ\u200bศ\u0e36กษา in Thai keeps its word-break hint",
    "A soft hyphen before a space stays for the line-break rule: deficien\u00ad cies",
    "\u00adAt the start, at the end\u200b, or 12\u00ad34 between digits, nothing changes.",
    "می\u200cشود already has its ZWNJ and the ZWJ in क\u094d\u200dष stays.",
    "Mojibake keeps its byte: flex\u00c3\u00advel, sintomatolog\u00c3\u00ada cl\u00c3\u00adnica.",
    "So does cp1250 and cp1251 mojibake: z\u0102\u00adskan\u0102\u0160, \u0420\u00ad\u0442\u043e.",
]


def test_invisible_characters_inside_words():
    for raw, want in INVISIBLE:
        assert tc.fix_invisible_in_words(raw) == want, raw


def test_invisible_characters_outside_words_kept():
    for raw in INVISIBLE_KEPT:
        assert tc.fix_invisible_in_words(raw) == raw, raw


EDGES = [
    ("a long\u00ad term view", "a long term view"),
    ("yang \u200bI\u200bdan saham", "yang Idan saham"),
    ("\ufeffAbstract text and a \u200b lone mark", "Abstract text and a lone mark"),
    ("aqu\u00c3\u00ad est\u00c3\u00a1", "aqu\u00c3\u00ad est\u00c3\u00a1"),                     # mojibake byte at the end stays
    ("aqu\u00c3\u00ad\u200b est\u00c3\u00a1", "aqu\u00c3\u00ad est\u00c3\u00a1"),               # ... and only the byte
    ("(\u200bIdan) the word\u00ad. and \"x\u2060\", MCP\u00ad1", "(Idan) the word. and \"x\", MCP\u00ad1"),  # punctuation edges
    ("\u0645\u0647\u0645\u200f \u0648 \u200e(a)", "\u0645\u0647\u0645\u200f \u0648 \u200e(a)"),   # direction marks stay
]


def test_invisible_characters_at_word_edges():
    for raw, want in EDGES:
        assert tc.fix_hidden_words(raw) == want, raw


LINE_BREAKS = [
    ("The deficien- cies were large and re- sults clear.", "The deficiencies were large and results clear."),
    ("a mul- tidimensional view", "a multidimensional view"),
    ("most com\u00ad monly used", "most commonly used"),
    ("Die Untersu- chung der Proben", "Die Untersuchung der Proben"),
    ("two azimuth-inde- pendent components", "two azimuth-independent components"),
    ("how- ever, the copolymer of tetrafluo- roethylene", "however, the copolymer of tetrafluoroethylene"),
    ("matrice de tran- sition des moments", "matrice de transition des moments"),
]

LINE_BREAKS_KEPT = [
    "The Co- operative Bank and other Co-operative banks.",              # the text's own hyphenated spelling wins
    "Both pre- and post-test scores rose, as did B- and T-cells.",
    "Scores rose from pre- to post-test in most of the pupils.",
    "Ober- und Unterkiefer, pré- e pós-operatório, short- or long-term.",
    "The long- term follow- up of a cross- sectional and non- linear model.",
    "Hyphens without a space stay: well-known, beta-lactamase, 2-methyl-4- propyl.",
    "Unknown pairs stay as they are: zqxw- vbnm and Foo- Bar.",
]


def test_line_break_splits_joined():
    for raw, want in LINE_BREAKS:
        assert tc.join_line_break_splits(raw) == want, raw


def test_line_break_compounds_and_coordinations_kept():
    for raw in LINE_BREAKS_KEPT:
        assert tc.join_line_break_splits(raw) == raw, raw


def test_line_break_joins_never_chain_past_the_table(monkeypatch=None):
    saved = tc._word_table(tc._LINE_BREAK_PAIRS_FILE)
    tc._TABLES[tc._LINE_BREAK_PAIRS_FILE] = frozenset({"re\tcover", "cover\tage"})
    try:
        assert tc.join_line_break_splits("the re- cover- age here") == "the recover- age here"
        assert tc.join_line_break_splits("to re- cover after a pre-cover") == "to recover after a pre-cover"
        assert tc.join_line_break_splits("to re- cover after a re-cover") == "to re- cover after a re-cover"
    finally:
        tc._TABLES[tc._LINE_BREAK_PAIRS_FILE] = saved


def test_line_break_table_ships():
    pairs = tc._word_table(tc._LINE_BREAK_PAIRS_FILE)
    assert len(pairs) > 200000 and "deficien\tcies" in pairs and "long\tterm" not in pairs
    compounds = tc._word_table(tc._SOFT_HYPHEN_COMPOUNDS_FILE)
    assert len(compounds) > 10000 and "thin\tfilm" in compounds and "mol\tecule" not in compounds


def test_invisible_and_line_break_rules_idempotent():
    for raw in [r for r, _ in INVISIBLE] + INVISIBLE_KEPT + [r for r, _ in LINE_BREAKS] + LINE_BREAKS_KEPT + [
            "multi- dimen- sional", "re- re- re- sults", "a\u00adb\u200bC\u200fd"] + [r for r, _ in EDGES]:
        once = tc.fix_hidden_words(raw)
        assert tc.fix_hidden_words(once) == once, raw


def test_invisible_and_line_break_rules_pass_none_and_empty():
    for fn in (tc.fix_invisible_in_words, tc.join_line_break_splits, tc.drop_invisible_at_word_edges, tc.fix_hidden_words):
        assert fn(None) is None
        assert fn("") == ""



# --- oxjob #2751: an emphasis tag that is the only boundary between two words -------------------- #

def test_emphasis_between_letters_becomes_space():
    for raw, want in [
        ("Clinical and Laboratory Features of the<i>Nocardia</i>spp. Based on Current Molecular Taxonomy",
         "Clinical and Laboratory Features of the Nocardia spp. Based on Current Molecular Taxonomy"),  # W2129706499
        ("THE<i>IN VITRO</i>ERYTHROCYTE", "THE IN VITRO ERYTHROCYTE"),                                   # W2029332687
        ("species<i>Neogobius fluviatilis</i>and<i>Neogobius melanostomus</i>",
         "species Neogobius fluviatilis and Neogobius melanostomus"),
        ("the<b><i>Nocardia</i></b>spp.", "the Nocardia spp."),
        ("<jats:italic>Cronobacter</jats:italic>spp.", "Cronobacter spp."),
        ("<b>Background</b>The study", "Background The study"),
        ("PINTER'S<i>HOMECOMING</i>", "PINTER'S HOMECOMING"),
        ("&lt;i&gt;Lymnaea&lt;/i&gt;and", "Lymnaea and"),
        ("(<i>Sorghum bicolor</i>L.) at", "(Sorghum bicolor L.) at"),               # a lone capital is a word
        ("<i>Escherichia coli</i>O157:H7", "Escherichia coli O157:H7"),
        ("<i>Caudotestis dobrovolski</i>n. sp.", "Caudotestis dobrovolski n. sp."),
        ("Group B<i>Streptococcus</i>", "Group B Streptococcus"),                    # a capital word before the tag
        ("A<i>new</i>species", "A new species"),
        ("Hitchcock's<i>Vertigo</i>", "Hitchcock's Vertigo"),
    ]:
        assert tc.clean_title(raw) == want, raw


def test_emphasis_closes_up_where_it_marks_part_of_a_word():
    for raw, want in [
        ("K<i>m</i> and V<sub>max</sub>", "Km and Vmax"),      # under 3 letters
        ("<i>p</i>K<i>a</i> values", "pKa values"),
        ("<i>Torsades de Pointe</i>s in", "Torsades de Pointes in"),  # a lone plural 's' after the closing tag
        ("<jats:p>S<jats:italic>cientific</jats:italic> P<jats:italic>rogram</jats:italic></jats:p>", "Scientific Program"),
        ("the genus S<i>yngonanthus</i> in", "the genus Syngonanthus in"),             # a drop capital
        ("CO<sub>2</sub>uptake", "CO2uptake"),               # sub/sup unchanged
        ("日本<b>日本語</b>テキスト", "日本日本語テキスト"),       # scripts written without spaces
        ("<i>Escherichia coli</i> growth", "Escherichia coli growth"),
    ]:
        assert tc.clean_title(raw) == want, raw


def test_emphasis_rule_idempotent():
    for raw in ["the<i>Nocardia</i>spp.", "THE<i>IN VITRO</i>ERYTHROCYTE", "a<i>b</i>c", "<i>x</i>"]:
        once = tc.clean_title(raw)
        assert tc.clean_title(once) == once



# --- oxjob #2879: Wiley's small-caps tag `scp` closes up inside a word, and is a space between two words -------- #

def test_small_caps_closes_up_inside_a_word():
    for raw, want in [
        ("Deciphering lung adenocarcinoma evolution: Integrative s<scp>ingle‐cell</scp> genomics identifies the "
         "prognostic lung progression associated signature",                                       # ZD 28986, W4399330698
         "Deciphering lung adenocarcinoma evolution: Integrative single‐cell genomics identifies the "
         "prognostic lung progression associated signature"),
        ("sister species of <i><scp>R</scp>hizopogon</i> fungi in an interior <scp>D</scp>ouglas‐fir forest",
         "sister species of Rhizopogon fungi in an interior Douglas‐fir forest"),                   # a capital in small caps
        ("C<scp>ase</scp> R<scp>eport</scp>", "Case Report"),                                      # drop capitals
        ("<scp>I</scp>nnovations in <scp>R</scp>esearch‐<scp>B</scp>ased <scp>P</scp>ractice",
         "Innovations in Research‐Based Practice"),
        ("adolescents living in<scp>S</scp>audi<scp>A</scp>rabia", "adolescents living in Saudi Arabia"),
        ("c<scp>DNA</scp>, <scp>DN</scp>ase and micro<scp>RNA</scp>s", "cDNA, DNase and microRNAs"),
        ("transcription factor<scp>PPAR</scp>γ", "transcription factor PPARγ"),
        ("the <scp>COVID</scp>‐19 crisis (<scp>NET</scp>), <scp>FoxO1</scp>‐<scp>AMPK</scp>",
         "the COVID‐19 crisis (NET), FoxO1‐AMPK"),                                                  # no space at punctuation
        ("<scp>OP</scp>27.06: syndrome", "OP27.06: syndrome"),
        ("&lt;scp&gt;D&lt;/scp&gt;oppler", "Doppler"),
    ]:
        assert tc.clean_title(raw) == want, raw


def test_small_caps_between_two_words_becomes_space():
    for raw, want in [
        ("involved in the<scp>UVB</scp>‐induced formation", "involved in the UVB‐induced formation"),
        ("<scp>DNA</scp>damage and its association with<scp>PON1</scp>(<scp>Q192R</scp>and<scp>L55M</scp>)",
         "DNA damage and its association with PON1(Q192R and L55M)"),
        ("Systemic corticosteroid for<scp>COPD</scp>exacerbations", "Systemic corticosteroid for COPD exacerbations"),
        ("A case with<scp>H3 K27M</scp>mutation", "A case with H3 K27M mutation"),
        ("Cellular<scp>RNA</scp>and <scp>DNA</scp>Synthesis", "Cellular RNA and DNA Synthesis"),
        ("a<scp>five‐level multipoint</scp>clamped inverter", "a five‐level multipoint clamped inverter"),
        ("density and<scp>VEGFR2</scp>expression", "density and VEGFR2 expression"),
        ("Study of 43<scp>SLE</scp>patients", "Study of 43 SLE patients"),
        ("high‐resolution<scp>3T</scp>whole‐brain relaxometry using<scp>3D‐QALAS</scp>with",
         "high‐resolution 3T whole‐brain relaxometry using 3D‐QALAS with"),
        ("Vitamin<scp>D</scp>and its role", "Vitamin D and its role"),
        # Known miss: a one-letter small-caps word before a word ('and<scp>E</scp>supplementation' reads
        # 'Esupplementation'), shaped like a drop capital ('for<scp>A</scp>ustralians'); 188 of 29,386 such tags.
        ("diagnosis?<scp>NO</scp>", "diagnosis? NO"),
        ("<scp>M</scp>ulticentre <scp>GHOST</scp>‐<scp>EU</scp><scp>R</scp>egistry", "Multicentre GHOST‐EU Registry"),
    ]:
        assert tc.clean_title(raw) == want, raw


def test_small_caps_leaves_other_tags_alone():
    for raw, want in [
        ("CO<sub>2</sub>uptake", "CO2uptake"),
        ("the<i>Nocardia</i>spp.", "the Nocardia spp."),
        ("a<sc>b</sc>c and <span>x</span>y", "abc and xy"),
        ("日本<scp>日本語</scp>テキスト", "日本日本語テキスト"),
    ]:
        assert tc.clean_title(raw) == want, raw


def test_small_caps_rule_idempotent():
    for raw in ["Integrative s<scp>ingle‐cell</scp>", "in<scp>S</scp>audi<scp>A</scp>rabia", "for<scp>COPD</scp>exacerbations",
                "<scp>x</scp>", "<scp></scp>", "a<scp/>b", "<scp>A</scp>", "s<scp>"]:
        once = tc.clean_title(raw)
        assert tc.clean_title(once) == once, raw


# oxjob #3426: typed-out formula codes, private-use characters, a footnote mark at the end of a title
def test_formula_codes():
    cases = [
        ("Second-harmonic generation from CuInSe/sub 2/ thin films", "Second-harmonic generation from CuInSe2 thin films"),
        ("Nd:YVO/sub 4/ laser at 1.06 /spl mu/m", "Nd:YVO4 laser at 1.06 μm"),
        ("Ba/sub 0.5/Sr/sub 0.5/TiO/sub 3/ films", "Ba0.5Sr0.5TiO3 films"),
        ("10/spl times/10 array at 77 /spl deg/C, /spl plusmn/2%", "10×10 array at 77 °C, ±2%"),
        ("loss /spl les/ 3 dB", "loss ≤ 3 dB"),
        ("A /sup /spl minus/1/ cm", "A ⁻¹ cm"),
        ("CO{sub 2} and {sup 239}Pu {gamma}-ray yields {approx} 5", "CO2 and ²³⁹Pu γ-ray yields ≈ 5"),
        ("$sup 239$PuO$sub 2$ fuel", "²³⁹PuO2 fuel"),
        ("K{sup {+-}} mesons", "K± mesons"),
        ("for all finite {Xi}i∈n ⊆ A and {pi} here", "for all finite {Xi}i∈n ⊆ A and {pi} here"),   # math sets
        ("X{sup 2}{Pi}{sub j} and 5 {mu}m and {pi} mesons", "X²Πj and 5 μm and π mesons"),
        ("a 10 {mu}m film", "a 10 μm film"), ("TGF-{beta} and {approx} 5", "TGF-β and ≈ 5"),
        ("L {r{underscore}arrow} {gamma} phase", "L → γ phase"),
        ("O(n/sup 3.5/) at 10/sup -3/ Pa and 10/sup th/ order", "O(n^3.5) at 10⁻³ Pa and 10th order"),
        ("H-bar/sub O/sub 2// and epsilon/sup 1/2/ and Al/sub 2/O/sub 3/", "H-barO2 and epsilon^(1/2) and Al2O3"),
        ("Gd/ sub x/Th/sub 1-x/Ru/sub 2/", "GdxTh1-xRu2"),
        ("Pe/spl acute/rez and /spl unknownname/", "Pe/spl acute/rez and /spl unknownname/"),   # left as they are
        ("x^{mu} and \\mathrm{mu} and {foo}", "x^{mu} and \\mathrm{mu} and {foo}"),            # LaTeX, unknown names
        ("input/output and his/her support/submit", "input/output and his/her support/submit"),
    ]
    for raw, want in cases:
        assert tc.clean_title(raw) == want, (raw, tc.clean_title(raw))
        assert tc.clean_title(want) == want


def test_private_use_characters():
    cases = [
        ("Fe\uE5F8Mn\uE5F8Si and H2C\uE5F8C\uE5FBCH2", "Fe–Mn–Si and H2C–C=CH2"),
        ("10 \uF06Dm, \uF0B1 5 \uF0B0C, \uF061 = 0.05", "10 μm, ± 5 °C, α = 0.05"),
        ("the \uF001nancial \uF002ow", "the financial flow"),
        ("C\uF8FFH and CH\uF8FECH2 and C\uF8FDN", "C–H and CH=CH2 and C≡N"),
        ("tako\uF8FFer and gra\uF8FFa", "tako\uF8FFer and gra\uF8FFa"),      # Croatian letter, not a bond: left
        ("Hartree\uE011Fock in 0\uE01005 of it\uE10Bs cases", "Hartree-Fock in 0.05 of it's cases"),
        ("widely used.\uE003", "widely used."),
        ("1\uE003 resolution", "1\uE003 resolution"),                         # E003 inside the text: left
        ("\uF06E On a scale", "\uF06E On a scale"),                           # Symbol nu or a Wingdings bullet: left
    ]
    for raw, want in cases:
        assert tc.clean_title(raw) == want, (raw, tc.clean_title(raw))
        assert tc.clean_title(want) == want


def test_final_note_mark():
    cases = [
        ("Gas Exchange of Field-Grown Soybean under Drought<sup>1</sup>", "Gas Exchange of Field-Grown Soybean under Drought"),
        ("Hormonal Dynamics<sup>1,2</sup>", "Hormonal Dynamics"),
        ("In Vitro Studies<jats:sup>*</jats:sup>.", "In Vitro Studies."),
        ("A Study of Rats <sup><xref>2</xref></sup>", "A Study of Rats"),
        ("Hormonal Dynamics During Luteal-Follicular Transition*", "Hormonal Dynamics During Luteal-Follicular Transition"),
        ("Effect of Smoking in Habitual Users **", "Effect of Smoking in Habitual Users"),
        ("FP Fusion Protein in a Retinal Pigment Epithelium Cell Line†", "FP Fusion Protein in a Retinal Pigment Epithelium Cell Line"),
        # kept
        ("Landsat8", "Landsat8"), ("Change detection with Landsat8", "Change detection with Landsat8"),
        ("Rings over Z<sup>2</sup>", "Rings over Z2"), ("Ca<sup>2+</sup>", "Ca2+"),
        # a power or a count on a symbol glued to the word before it (Crossref deposits), not a note
        ("Tame arcs in<i>E</i><sup>3</sup>", None), ("Groups of Order<i>p</i><sup>4</sup>", None),
        ("Laser deposited on SrTiO<sup>3</sup>", "Laser deposited on SrTiO3"), ("Nucleon form factors at lowQ<sup>2</sup>", None),
        ("Lensed galaxies over 600 deg<sup>2</sup>", "Lensed galaxies over 600 deg2"),
        ("Resonances at Q<sup>2</sup> &lt; 5 GeV<sup>2</sup>", "Resonances at Q2 < 5 GeV2"),
        ("The functor Hom<sup>*</sup>", "The functor Hom*"), ("Annihilation into KKππ<sup>0</sup>", "Annihilation into KKππ0"),
        ("Giovanni Salanitro †", "Giovanni Salanitro †"), ("Enzo Degani†", "Enzo Degani†"),
        ("Foundations of RDF*", "Foundations of RDF*"), ("The A*", "The A*"),
        ("Coetzee's *In the Heart of the Country*", "Coetzee's *In the Heart of the Country*"),
        ("Drought<sup>1</sup> and Heat", "Drought1 and Heat"),
        ("11584, 1827-12-03, BEA ***", "11584, 1827-12-03, BEA ***"), ("28947, 1866-03-14, Mme***", "28947, 1866-03-14, Mme***"),
        ("19940b, 1850-07-05, Removed from Sussex; A baronet†", "19940b, 1850-07-05, Removed from Sussex; A baronet†"),
        ("Democracy* Ann Marie Gray,† Gráinne McKeever‡ and Mark Simpson§",
         "Democracy* Ann Marie Gray,† Gráinne McKeever‡ and Mark Simpson§"),
    ]
    for raw, want in cases:
        got = tc.clean_title(raw)
        if want is None:                       # the power stays, whatever the spacing rule does with the tag
            assert got[-1] in "234", (raw, got)
            want = got
        assert got == want, (raw, got)
        assert tc.clean_title(want) == want


def test_formula_codes_review_cases():
    """oxjob #3426, from the code review: each case was a loss or a non-fixpoint before."""
    cases = [
        ("A\uF03CB dan A\uF03EB.", "A\uF03CB dan A\uF03EB."),            # Symbol-font < > stay boxes, never a tag
        ("where ${\\text {prime}} \\equiv 1$", "where ${\\text {prime}} \\equiv 1$"),   # LaTeX with a space
        ("Ga/sub <i>x</i>/In", "GaxIn"),                                     # a tag inside a code
        ("levels for fertile/sub fertile/infertile differ", "levels for fertile/sub fertile/infertile differ"),
        ("H/sub infinity / control", "Hinfinity control"),
        ("Microprocessors/spl amp/microsystems", "Microprocessors/spl amp/microsystems"),
        ("CuInSe/sub\n2/ films", "CuInSe2 films"), ("CO{sub\xa02} uptake", "CO2 uptake"),
        ("C  \uF8FFH bond", "C –H bond"), ("\uF001\uF8FFH", "fi–H"),
        ("x \uE003  y\uE003 ", "x \uE003 y"),
        ("Iminiumsalze CF<sub>3</sub>\uF8FFNX=CF2", "Iminiumsalze CF3–NX=CF2"),
        ("[CH\n                    <sub>3</sub>\n                    \uF8FFO(H)", "[CH 3 –O(H)"),
    ]
    for raw, want in cases:
        assert tc.clean_title(raw) == want, (raw, tc.clean_title(raw))
        assert tc.clean_title(want) == want
    import time
    t = time.time()
    tc.map_private_use("a\uE003" + " " * 40000 + "x")
    assert time.time() - t < 0.5


def test_formula_codes_outside_reviews():
    """oxjob #3426, from the two outside reviews (14 Dec 2026)."""
    same = ["\\frac{alpha}{beta}", "\\frac{1}{ne}+\\mathrm{alpha}", "x_ {beta}", "\\text{sub group}", "x^{+-}",
            "https://example.org/{degree}/{percent}", "http://x.org/sup 1/", "The template {{alpha}}", "Nile {Delta} Region",
            "Acute/sub acute/chronic", "Path planning with Theta*",
            "The set {pi} and \\mathrm{alpha}",
            "Apple \uF8FF", "C\uF8FE", "A tribute to Enzo Degani\u2020",
            "In memory of Giovanni Salanitro\u2020"]
    for s in same:
        assert tc.clean_title(s) == s, (s, tc.clean_title(s))
    cases = [
        # a power no superscript character can write keeps a '^': '10/sup 2.5/' is not 102.5
        ("10/sup 2.5/", "10^2.5"), ("10{sup -3.5}", "10^-3.5"), ("10/sup 1/2/", "10^(1/2)"), ("E = mc/sup 2x/", "E = mc^(2x)"),
        ("a/sup 1-x/ phase", "a^(1-x) phase"), ("/sup 99m/Tc uptake", "99mTc uptake"), ("with/sup 99m/Tc", "with99mTc"),
        ("the 10/sup th/ L/sup p/ space", "the 10th Lp space"),
        # any run of whitespace inside a code, so the second cleaning finds nothing new (#191.1)
        ("CO{sub  2} uptake", "CO2 uptake"), ("CuInSe/sub\n  2/ films", "CuInSe2 films"), ("10/sup  -3/ Pa", "10⁻³ Pa"),
        ("/spl  mu/m grains", "μm grains"), ("CO{sub" + "\n" + " " * 30 + "2} uptake", "CO2 uptake"),
        ("1 pT/Hz/sup -1/2/ at T/sup /spl minus/1/4/", "1 pT/Hz^(-1/2) at T^(−1/4)"),
        ("O(2/sup n/2/) time, 10/sup 5/V/cm, 3 cm/sup 2/10/sup 5/ ions", "O(2^(n/2)) time, 10⁵V/cm, 3 cm²10⁵ ions"),
        ("10{sup <i>2.5</i>} and 10$sup <i>-3</i>$ and <i>x</i>/sup 1/2/", "10^2.5 and 10⁻³ and x^(1/2)"),
        ("e/sup -x/ decay, {-+}1 {pi}", "e^(-x) decay, ∓1 π"),
        ("the 2/sup 2k/ functions at x/sup k+2/ or x/sup a+b/", "the 2^(2k) functions at x^(k+2) or x^(a+b)"),
        ("B/sup 0/ to K/sup *0/, 7.6 x 10/sup  -4/ and 2{sup - 4}, N{sup 3'}", "B⁰ to K*0, 7.6 x 10⁻⁴ and 2⁻⁴, N3'"),
        ("R \uF8FE z. B. CH3", "R = z. B. CH3"), ("CH2 \uF8FF of ethanol", "CH2 – of ethanol"),
        ("T-violation in K{sub {mu}3} decay", "T-violation in Kμ3 decay"), ("2.4x10{sup 13 protons}", "2.4x10¹³ protons"),
        ("Accretion flow models of SgrA*", "Accretion flow models of SgrA*"),          # the black hole's name
        ("Stability in distributed memoryless systems\u2020", "Stability in distributed memoryless systems"),
        ("Search at \u221as = 13 TeV*", "Search at \u221as = 13 TeV"),
        ("a" + "\uE003" * 100000, "a"), ("Word<sup>1</sup>" + " " * 40000 + "x", "Word1 x"),
    ]
    import time
    t = time.time()
    for raw, want in cases:
        assert tc.clean_title(raw) == want, (raw[:80], tc.clean_title(raw)[:80])
        assert tc.clean_title(want) == want
    assert time.time() - t < 2


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    failed = 0
    for fn in fns:
        try:
            fn()
            print(f"PASS {fn.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"FAIL {fn.__name__}: {e}")
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"ERROR {fn.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(fns) - failed}/{len(fns)} passed")
    sys.exit(1 if failed else 0)
