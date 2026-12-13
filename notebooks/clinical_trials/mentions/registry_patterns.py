"""Trial registry numbers: one spec, read by the SQL builders and the tests (oxjob #3258).

A paper names the trials it reports or cites by registry number (NCT01131676, ISRCTN50189673, ...). This module
holds, for every registry we know, how its numbers look and how to write them the one way the trial entity does
(#3244's contract: `registrations[].registration_number`, `ids.<registry>`). Two things are built from it:

- CAPTURE: one lenient regex that finds candidate tokens in text (titles, abstracts, full text) and in the
  structured fields (PubMed DataBankList, Crossref clinical-trial-number). Written for Java (Spark) and Python
  alike: whitespace is an explicit class, because Java's \\s is ASCII only.
- RULES: strict, anchored patterns over a cleaned token (upper case, dashes unified, everything but A-Z 0-9 / -
  removed). The first rule that matches decides the registry and the canonical number. `classify()` applies them in
  Python (tests, samples); `classify_sql()` + `finish_sql()` render the same rules for the warehouse, and a parity
  check runs every test case through both.

A rule with `context` is a number whose shape alone is ambiguous in running text (EudraCT's 2009-016178-33, the
Dutch NTR1014 and NL7392, Peru's PER-017-18): in text it counts only when the 80 characters before it or the 40
after it name the registry. `neg_right` rejects a number by what follows it (NTR200mg; a Dutch postcode NL-2300 RC).
A rule with `hint_only` is a bare number (04353156) that counts only inside a structured field naming its registry.
Typo and repaired forms (ISCRTN, NCTO1131676, digits split by a space) get rule ids of their own, so precision is
measured for each and a weak one can be held out alone. Numbers whose digits are all one digit (NCT00000000) are
placeholders and never count.

Registry keys are #3244's (`contract/fields.json`, `ids.<registry>`).
"""

import hashlib
import re

PATTERN_VERSION = "2026-12-10.4"

# #3244 contract, fields.json `ids.<registry>` note (17:10 CT, 10 Dec 2026). tests/test_registry_patterns.py checks
# this list against the contract when the oxjobs checkout is present.
CONTRACT_KEYS = ("nct", "eudract", "ctis", "isrctn", "chictr", "anzctr", "drks", "ctri", "jrct", "umin", "irct",
                 "ntr", "omon", "pactr", "rebec", "cris", "tctr", "slctr", "repec", "lbctr", "itmctr", "rpcec", "japic",
                 "jma", "chinadrugtrials", "utn")
# Contract keys no pattern looks for in papers yet. ECLAIRE's numbers are EudraCT, EU CT or French file numbers; Argentina's,
# Canada's and Taiwan's are too plain to read out of context; a Swiss one (SNCTP000001234) could get a pattern.
NOT_SEARCHED = ("eclaire", "humres", "renis", "healthcanada", "tfda")

# Regex escapes both engines read: whitespace incl. no-break, thin and ideographic spaces, BOM and soft hyphen.
_WS = "\\s\\u00a0\\u2000-\\u200b\\u202f\\u205f\\u3000\\ufeff\\u00ad"
DASHES = "\\u2010-\\u2015\\u2212"  # hyphen, non-breaking hyphen, figure dash, en and em dashes, minus
_D = "[-" + DASHES + "]"                            # one dash of any kind
_DS = "[" + _WS + "]?" + _D + "[" + _WS + "]?"      # a dash, maybe spaced (2009 - 016178 - 33)
_S = "[" + _WS + ":#" + DASHES + "-]{0,5}"          # what may sit between a prefix and its number
_G = "[" + _WS + "]?"                               # a break inside a number (PDF line ends, 0113 1676)
_LBL = "(?:(?:n[o\\u00b0\\u00ba]\\.?|nr\\.?|num(?:ber)?|id(?:entifier)?)" + _S + ")?"  # NCT No. 01131676

# Candidate tokens, case-insensitive. Lenient on purpose: RULES decide what counts.
_CAPTURE_PARTS = [
    "NCT" + _S + _LBL + "[0O](?:" + _G + "\\d){7}",
    "ClinicalTrials\\.gov" + _S + _LBL + "0\\d{7}",
    "IS(?:RCTN|CRTN|CTRN|RTCN|RCNT)" + _S + _LBL + "\\d(?:" + _G + "\\d){7}",
    "(?:ANZCTR" + _S + ")?(?:A(?:CTRN|CRTN|CTNR)O?|ANZCTRN?)" + _S + _LBL + "0?126\\d{11}",
    "ChiCTR" + _S + _LBL + "(?:[A-Z]{2,5}" + _S + ")?\\d{8,10}",
    "(?:(?:EUCTR|EU" + _D + "?CT|CTIS|Eudra" + _D + "?CT)" + _S + _LBL + ")?20\\d{2}" + _DS + "\\d{6}" + _DS
    + "\\d{2}(?:" + _DS + "\\d{2})?",
    "D(?:RKS|KRS)" + _S + _LBL + "\\d{8}",
    "CTRI[" + _WS + ":#/" + DASHES + "-]{0,5}" + _LBL + "\\d{4}[" + _WS + "/" + DASHES + "-]{0,3}\\d{2,3}["
    + _WS + "/" + DASHES + "-]{0,3}\\d{5,6}",
    "(?:JPRN" + _S + ")?jRCT" + _D + "?[a-z]?" + _S + "\\d{9,10}",
    "(?:JPRN" + _S + ")?UMIN(?:[" + _WS + DASHES + "-]?CTR)?" + _S + _LBL + "\\d{9}",
    "IR(?:CT|CR)" + _S + "\\d{9,16}" + _G + "N\\d{1,3}",
    "NTR" + _S + "\\d{2,4}(?![.,]?\\d)",
    "NL" + _S + "\\d{3,6}(?![.,]?\\d)",
    "(?:NL" + _S + ")?OMON" + _S + "\\d{1,6}",
    "PACTR" + _S + "\\d{14,16}",
    "RBR" + _S + "\\d[0-9a-z]{5,7}(?![0-9a-z])",
    "KCT" + _S + "\\d{7}",
    "TCTR" + _S + "\\d{11}",
    "U1111[" + _WS + DASHES + "-]{0,2}\\d{4}[" + _WS + DASHES + "-]{0,2}\\d{4}",
    "SLCTR[" + _WS + ":#/" + DASHES + "-]{0,3}\\d{4}[" + _WS + "/" + DASHES + "-]{1,3}\\d{3}",
    "PER" + _D + "\\d{3}" + _D + "\\d{2}",
    "LBCTR" + _S + "\\d{10}",
    "ITMCTR" + _S + "\\d{6,14}",
    "RPCEC" + _S + "\\d{8}",
    "(?:JPRN" + _S + ")?Japic" + _D + "?" + _G + "CTI" + _S + "\\d{6}",
    "JMA" + _S + "II[AB]" + _S + "\\d{5}",
    "CTR20\\d{6}",
]
CAPTURE = "(?i)(?<![A-Za-z0-9])(?:" + "|".join(_CAPTURE_PARTS) + ")(?![0-9])"
CAPTURE_FP = hashlib.sha1(CAPTURE.encode()).hexdigest()[:10]

# Context words (case-insensitive) for numbers whose shape alone is ambiguous in running text.
_EU = ("eudra|euctr|eu[ -]?ct|ctis|clinicaltrialsregister|euclinicaltrials|clinical trials? information system|"
       "eu clinical trials? reg|european (?:union )?(?:clinical trials? )?(?:register|database)|"
       "drug regulating authorities")
# Weaker words: a registration named nearby without the registry's name. Rules that rest on them carry ids of
# their own (*_regctx), so their precision is measured, and held out if low, on its own.
_REG = "trial regist|registration|registered|registry|register(?:ed)? (?:at|in|with|as|under)"
_NL = ("trial ?regist|trialregister|landelijk trial|onderzoekmetmensen|omon|(?:dutch|netherlands|nederlands) "
       "(?:national )?trial")
_PE = "repec|registro peruano|peruvian clinical|ensayos cl[ií]nicos|\\bins\\b|instituto nacional de salud"
_LETTER_AFTER = "^[A-Za-z]"                                   # NTR200mg, PER-001-12A
_THOUSANDS_AFTER = "^[.,]\\d"   # 57,198: the number goes on past a thousands separator
_POSTCODE_AFTER = "^(?:[A-Za-z]|[" + _WS + "]?[A-Z]{2}\\b)"   # NL-2300 RC (a Dutch postcode), or a letter

_L = "(?:NO|NR|NUM|NUMBER|ID|IDENTIFIER)?-?"  # a printed label, in a cleaned token (NCT-NO01131676)


class Rule:
    """One way a registry number is written. `canon` parts are literals, group numbers, or ('lower', n)."""

    def __init__(self, key, rule_id, pattern, canon, context=None, hint_only=False, neg_right=None):
        self.key, self.id, self.pattern, self.canon = key, rule_id, pattern, canon
        self.context, self.hint_only, self.neg_right = context, hint_only, neg_right
        self._re = re.compile(pattern)
        self._ctx = re.compile("(?i)(?:" + context + ")") if context else None
        self._neg = re.compile(neg_right) if neg_right else None
        spec = "|".join([CAPTURE, pattern, repr(canon), str(context), str(hint_only), str(neg_right), "80/40"])
        self.fp = hashlib.sha1(spec.encode()).hexdigest()[:10]


_Y_EU = "(?:200[4-9]|201\\d|202[0-5])"  # EudraCT years: the register opened in 2004
_SEQ_EU = "0[0-4]\\d{4}"                # EudraCT sequence numbers seen run 000001-02xxxx; CTIS's are 5xxxxx
_Y_CTIS = "20(?:2[2-9]|3\\d)"           # CTIS went live in 2022
_KW_EU = "(?:EUCT|EU-?CT|CTIS|EUDRA-?CT)-?" + _L

RULES = [
    # ClinicalTrials.gov
    Rule("nct", "nct", "^NCT-?" + _L + "(0\\d{7})$", ["NCT", 1]),
    Rule("nct", "nct_ocr", "^NCT-?" + _L + "O(\\d{7})$", ["NCT0", 1]),
    Rule("nct", "nct_ctgov", "^CLINICALTRIALSGOV-?" + _L + "(0\\d{7})$", ["NCT", 1]),
    Rule("nct", "nct_bare", "^(0\\d{7})$", ["NCT", 1], hint_only=True),
    # ISRCTN
    Rule("isrctn", "isrctn", "^ISRCTN-?" + _L + "(\\d{8})$", ["ISRCTN", 1]),
    Rule("isrctn", "isrctn_typo", "^IS(?:CRTN|CTRN|RTCN|RCNT)-?" + _L + "(\\d{8})$", ["ISRCTN", 1]),
    Rule("isrctn", "isrctn_bare", "^(\\d{8})$", ["ISRCTN", 1], hint_only=True),
    # ANZCTR: ACTRN + 126 + year + sequence + check digits
    Rule("anzctr", "anzctr", "^(?:ANZCTR-?)?(?:ACTRN|ANZCTRN?)-?" + _L + "0?(126\\d{11})P?$", ["ACTRN", 1]),
    Rule("anzctr", "anzctr_typo", "^(?:ANZCTR-?)?A(?:CTRNO|CRTNO?|CTNRO?)-?" + _L + "0?(126\\d{11})P?$",
         ["ACTRN", 1]),
    Rule("anzctr", "anzctr_bare", "^0?(126\\d{11})P?$", ["ACTRN", 1], hint_only=True),
    # ChiCTR: new (ChiCTR2000029308) and old (ChiCTR-TRC-12002345) forms
    Rule("chictr", "chictr", "^CHICTR-?" + _L + "((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1]),
    Rule("chictr", "chictr_typed", "^CHICTR-?[A-Z]{2,5}-?((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1]),
    Rule("chictr", "chictr_old", "^CHICTR-?([A-Z]{2,5})-?((?:0\\d|1[0-8])\\d{6})$", ["ChiCTR-", 1, "-", 2]),
    Rule("chictr", "chictr_bare", "^((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1], hint_only=True),
    Rule("chictr", "chictr_old_bare", "^([A-Z]{3,4})-?((?:0\\d|1[0-8])\\d{6})$", ["ChiCTR-", 1, "-", 2],
         hint_only=True),
    # EU CTIS: YYYY-5NNNNN-NN-NN. The contract keeps the full number with its suffix (ids.ctis); a trial that moved
    # from EudraCT keeps its EudraCT number with a suffix (2020-001113-21-00). Printed without the suffix, a CTIS
    # number gets -00 (#3244, 10 Dec 2026); those rules carry their own ids.
    Rule("ctis", "ctis_kw", "^" + _KW_EU + "(20\\d{2}-\\d{6}-\\d{2}-\\d{2})$", ["", 1]),
    Rule("ctis", "ctis", "^(20\\d{2}-\\d{6}-\\d{2}-\\d{2})$", ["", 1], context=_EU, neg_right=_LETTER_AFTER),
    Rule("ctis", "ctis_shape", "^(" + _Y_CTIS + "-5\\d{5}-\\d{2}-\\d{2})$", ["", 1], neg_right=_LETTER_AFTER),
    Rule("ctis", "ctis_nosuffix_kw", "^" + _KW_EU + "(" + _Y_CTIS + "-5\\d{5}-\\d{2})$", ["", 1, "-00"]),
    Rule("ctis", "ctis_nosuffix", "^(" + _Y_CTIS + "-5\\d{5}-\\d{2})$", ["", 1, "-00"], context=_EU,
         neg_right=_LETTER_AFTER),
    Rule("ctis", "ctis_nosuffix_regctx", "^(" + _Y_CTIS + "-5\\d{5}-\\d{2})$", ["", 1, "-00"], context=_REG,
         neg_right=_LETTER_AFTER),
    # EudraCT (2004 on): YYYY-NNNNNN-NN; EUCTR2009-016178-33-GB is the EU register's per-country page.
    Rule("eudract", "eudract_kw", "^(?:EUCTR|EUDRA-?CT)-?" + _L + "(" + _Y_EU + "-" + _SEQ_EU + "-\\d{2})(?:-?[A-Z]{2,3})?$",
         ["", 1]),
    Rule("eudract", "eudract", "^(" + _Y_EU + "-" + _SEQ_EU + "-\\d{2})$", ["", 1], context=_EU,
         neg_right=_LETTER_AFTER),
    Rule("eudract", "eudract_regctx", "^(" + _Y_EU + "-" + _SEQ_EU + "-\\d{2})$", ["", 1], context=_REG,
         neg_right=_LETTER_AFTER),
    # DRKS (DKRS misspelling kept)
    Rule("drks", "drks", "^DRKS-?" + _L + "(000\\d{5})$", ["DRKS", 1]),
    Rule("drks", "drks_typo", "^DKRS-?" + _L + "(000\\d{5})$", ["DRKS", 1]),
    Rule("drks", "drks_bare", "^(000\\d{5})$", ["DRKS", 1], hint_only=True),
    # CTRI: CTRI/2011/04/001677 (two-digit month) and CTRI/2008/091/000049 (early three-digit form)
    Rule("ctri", "ctri", "^CTRI/?-?" + _L + "/?(20(?:0[7-9]|[123]\\d))/?-?(\\d{2,3})/?-?(\\d{6})$",
         ["CTRI/", 1, "/", 2, "/", 3]),
    Rule("ctri", "ctri_bare", "^(20(?:0[7-9]|[123]\\d))/(\\d{2,3})/(\\d{6})$", ["CTRI/", 1, "/", 2, "/", 3],
         hint_only=True),
    # jRCT: jRCTs031180051, jRCT1031220676
    Rule("jrct", "jrct", "^(?:JPRN-?/?)?JRCT-?([A-Z]\\d{9}|\\d{10})$", ["jRCT", ("lower", 1)]),
    # UMIN-CTR: UMIN000012524
    Rule("umin", "umin", "^(?:JPRN-?/?)?UMIN(?:-?CTR)?-?" + _L + "(0000\\d{5})$", ["UMIN", 1]),
    Rule("umin", "umin_bare", "^(0000\\d{5})$", ["UMIN", 1], hint_only=True),
    # IRCT: IRCT20180227038879N1, IRCT138705301058N1 (IRCR misspelling kept)
    Rule("irct", "irct", "^IRCT-?(\\d{9,16}N\\d{1,3})$", ["IRCT", 1]),
    Rule("irct", "irct_typo", "^IRCR-?(\\d{9,16}N\\d{1,3})$", ["IRCT", 1]),
    Rule("irct", "irct_bare", "^(\\d{9,16}N\\d{1,3})$", ["IRCT", 1], hint_only=True),
    # Netherlands: NTR1014 (old register) and NL7392 (its 2019-2022 numbers): key ntr; NL-OMON12345 (OMON, since
    # 2022): key omon. CCMO ethics numbers (NL39647.048.12) are not trial registrations: the dots keep them out.
    Rule("ntr", "ntr", "^NTR-?(\\d{2,4})$", ["NTR", 1], context=_NL, neg_right=_LETTER_AFTER),
    Rule("ntr", "ntr_regctx", "^NTR-?(\\d{3,4})$", ["NTR", 1], context=_REG, neg_right=_LETTER_AFTER),
    Rule("ntr", "ntr_nl", "^NL-?(\\d{3,4})$", ["NL", 1], context=_NL, neg_right=_POSTCODE_AFTER),
    # OMON numbers have 4-6 digits; a bare OMON-1 is a strain or a rice variety (judged 10 Dec 2026), so without
    # the NL- prefix the number needs a Dutch register named nearby. "OMON 57,198" is not OMON57.
    Rule("omon", "omon", "^NL-?OMON-?(\\d{4,6})$", ["NL-OMON", 1], neg_right=_THOUSANDS_AFTER),
    Rule("omon", "omon_ctx", "^OMON-?(\\d{4,6})$", ["NL-OMON", 1], context=_NL, neg_right=_THOUSANDS_AFTER),
    Rule("ntr", "ntr_bare", "^(\\d{2,4})$", ["NTR", 1], hint_only=True),
    # PACTR: PACTR201007000192283
    Rule("pactr", "pactr", "^PACTR-?(20(?:0[6-9]|[123]\\d)\\d{11,12})$", ["PACTR", 1]),
    Rule("pactr", "pactr_bare", "^(20(?:0[6-9]|[123]\\d)\\d{11,12})$", ["PACTR", 1], hint_only=True),
    # ReBEC: RBR-2dxshp, RBR-10mvf6mb (lower case on the register)
    Rule("rebec", "rebec", "^RBR-?((?=[0-9A-Z]*[A-Z])\\d[0-9A-Z]{5,7})$", ["RBR-", ("lower", 1)]),
    # CRiS: KCT0007851, KCT0010009
    Rule("cris", "cris", "^KCT-?(00\\d{5})$", ["KCT", 1]),
    # TCTR: TCTR20130904001
    Rule("tctr", "tctr", "^TCTR-?(20(?:0[89]|[123]\\d)\\d{7})$", ["TCTR", 1]),
    Rule("tctr", "tctr_bare", "^(20(?:0[89]|[123]\\d)\\d{7})$", ["TCTR", 1], hint_only=True),
    # WHO Universal Trial Number: U1111-1152-3745
    Rule("utn", "utn", "^U1111-?(\\d{4})-?(\\d{4})$", ["U1111-", 1, "-", 2]),
    # Sri Lanka: SLCTR/2008/003
    Rule("slctr", "slctr", "^SLCTR/?-?(20\\d{2})/?-?(\\d{3})$", ["SLCTR/", 1, "/", 2]),
    # Peru: PER-017-18
    Rule("repec", "repec", "^PER-(\\d{3})-(\\d{2})$", ["PER-", 1, "-", 2], context=_PE, neg_right=_LETTER_AFTER),
    # Lebanon: LBCTR2019020194
    Rule("lbctr", "lbctr", "^LBCTR-?(20\\d{8})$", ["LBCTR", 1]),
    # China, traditional medicine: ITMCTR2024000576
    Rule("itmctr", "itmctr", "^ITMCTR-?(20\\d{8,10})$", ["ITMCTR", 1]),
    # Cuba: RPCEC00000366 (RPCEC00000366-En is its English page)
    Rule("rpcec", "rpcec", "^RPCEC-?(\\d{8})(?:-?[A-Z]{2})?$", ["RPCEC", 1]),
    Rule("rpcec", "rpcec_bare", "^(\\d{8})$", ["RPCEC", 1], hint_only=True),
    # Japan: JapicCTI-101339; JMACCT JMA-IIA00136, JMA-IIB00012
    Rule("japic", "japic", "^(?:JPRN-?/?)?JAPIC-?CTI-?(\\d{6})$", ["JapicCTI-", 1]),
    Rule("japic", "japic_cti", "^CTI-?(\\d{6})$", ["JapicCTI-", 1], hint_only=True),
    Rule("japic", "japic_bare", "^(\\d{6})$", ["JapicCTI-", 1], hint_only=True),
    Rule("jma", "jma", "^(?:JPRN-?/?)?JMA-?(II[AB])-?(\\d{5})$", ["JMA-", 1, 2]),
    # China drug trials (CDE): CTR20182353
    Rule("chinadrugtrials", "chinadrugtrials", "^CTR(20[0-3]\\d\\d{4})$", ["CTR", 1]),
]
RULE_FP = {r.id: r.fp for r in RULES}
GAP_SUFFIX = "_gap"  # a rule id + this: the number's digits were split by a space or line break
_GAP = "\\d[" + _WS + "]+\\d"

# Registry names as structured sources print them, lower-cased -> our key (the hint for bare numbers). JPRN is
# Japan's umbrella (UMIN, jRCT, JapicCTI, JMACCT): no hint, so only prefixed numbers under it count.
PUBMED_DATABANKS = {
    "clinicaltrials.gov": "nct", "isrctn": "isrctn", "anzctr": "anzctr", "chictr": "chictr", "eudract": "eudract",
    "drks": "drks", "ntr": "ntr", "umin-ctr": "umin", "umin ctr": "umin", "irct": "irct", "ctri": "ctri",
    "pactr": "pactr", "cris": "cris", "rebec": "rebec", "tctr": "tctr", "slctr": "slctr", "rpcec": "rpcec",
    "japiccti": "japic", "jmacct": "jma", "peruvian clinical trial registry": "repec", "jprn": None,
}
CROSSREF_REGISTRIES = {  # Crossref clinical-trial-number `registry`: the registry's DOI under 10.18810
    "10.18810/clinical-trials-gov": "nct", "10.18810/isrctn": "isrctn", "10.18810/anzctr": "anzctr",
    "10.18810/chictr": "chictr", "10.18810/euctr": "eudract", "10.18810/ctis": "ctis", "10.18810/drks": "drks",
    "10.18810/dutch-trial-register": "ntr", "10.18810/umin-japan": "umin", "10.18810/irct": "irct",
    "10.18810/clinical-trial-registry-india": "ctri", "10.18810/pactr": "pactr", "10.18810/cris": "cris",
    "10.18810/rebec": "rebec", "10.18810/tctr": "tctr", "10.18810/utn": "utn", "10.18810/slctr": "slctr",
    "10.18810/rpcec": "rpcec", "10.18810/rpec": "repec", "10.18810/jrct": "jrct", "10.18810/jma": "jma",
    "10.18810/japic": "japic", "10.18810/lbctr": "lbctr", "10.18810/jprn": None,
}

TEXT_KINDS = ("title", "abstract", "fulltext")
CONTEXT_LEFT, CONTEXT_RIGHT = 80, 40


def clean(token):
    """Upper case, dashes unified, everything but A-Z 0-9 / - removed (clean_sql does the same)."""
    t = re.sub("[" + DASHES + "]", "-", token or "").upper()
    return re.sub("[^A-Z0-9/-]", "", t)


def capture(text):
    """Candidate tokens in a text, in order."""
    return [m.group(0) for m in re.finditer(CAPTURE, text or "")]


def _canon(rule, m):
    out = []
    for part in rule.canon:
        if isinstance(part, int):
            out.append(m.group(part))
        elif isinstance(part, tuple):
            out.append(m.group(part[1]).lower())
        else:
            out.append(part)
    return "".join(out)


def _placeholder(number):
    digits = re.sub("[^0-9]", "", number)
    return bool(re.fullmatch("(\\d)\\1{4,}", digits))


def classify(token, kind, hint=None, left_ctx="", right_ctx=""):
    """(registry, registration_number, rule_id) for one candidate token, or None.

    kind: 'title', 'abstract' or 'fulltext' (text: context rules need their words near the number), or
    'structured' (a field that is a trial registration: context rules apply as they are; bare numbers need `hint`).
    """
    c = clean(token)
    for r in RULES:
        if r.hint_only and (kind != "structured" or hint != r.key):
            continue
        m = r._re.match(c)
        if not m:
            continue
        if kind in TEXT_KINDS:
            near = (left_ctx or "")[-CONTEXT_LEFT:] + " | " + (right_ctx or "")[:CONTEXT_RIGHT]
            if r._ctx and not r._ctx.search(near):
                continue
            if r._neg and r._neg.search(right_ctx or ""):
                continue
        number = _canon(r, m)
        if _placeholder(number):
            return None
        rule_id = r.id + (GAP_SUFFIX if re.search(_GAP, token) else "")
        return r.key, number, rule_id
    return None


def rule_fp(rule_id):
    """The fingerprint of the rule a (possibly _gap) rule id names: changes whenever its pattern or CAPTURE does."""
    base = rule_id[:-len(GAP_SUFFIX)] if rule_id.endswith(GAP_SUFFIX) else rule_id
    return RULE_FP[base] + ("g" if base != rule_id else "")


# ---------------------------------------------------------------------------------------------------------- SQL

def sql_str(s):
    """A Databricks SQL raw string literal (no escapes are read inside it)."""
    if "'" in s:
        raise ValueError("a pattern with a single quote can't be a raw literal: " + s)
    return "r'" + s + "'"


CAPTURE_SQL = sql_str(CAPTURE)


def clean_sql(expr):
    return ("regexp_replace(upper(regexp_replace(" + expr + ", " + sql_str("[" + DASHES + "]") + ", '-')), "
            + sql_str("[^A-Z0-9/-]") + ", '')")


def _canon_sql(rule, c):
    parts = []
    for part in rule.canon:
        if isinstance(part, int):
            parts.append("regexp_extract(" + c + ", " + sql_str(rule.pattern) + ", " + str(part) + ")")
        elif isinstance(part, tuple):
            parts.append("lower(regexp_extract(" + c + ", " + sql_str(rule.pattern) + ", " + str(part[1]) + "))")
        elif part:
            parts.append("'" + part + "'")
    return parts[0] if len(parts) == 1 else "concat(" + ", ".join(parts) + ")"


def classify_sql(c, kind, hint, left_ctx, right_ctx):
    """SQL for the rule match of classify(): a STRUCT<registry, registration_number, rule> or NULL, before
    finish_sql() (placeholders, _gap ids). c: the token cleaned with clean_sql(); the rest: SQL expressions."""
    near = ("concat(right(coalesce(" + left_ctx + ", ''), " + str(CONTEXT_LEFT) + "), ' | ', left(coalesce("
            + right_ctx + ", ''), " + str(CONTEXT_RIGHT) + "))")
    text = kind + " IN ('title', 'abstract', 'fulltext')"
    whens = []
    for r in RULES:
        cond = [c + " RLIKE " + sql_str(r.pattern)]
        if r.hint_only:
            cond.append(kind + " = 'structured' AND " + hint + " = '" + r.key + "'")
        if r.context:
            cond.append("(NOT " + text + " OR " + near + " RLIKE " + sql_str("(?i)(?:" + r.context + ")") + ")")
        if r.neg_right:
            cond.append("(NOT " + text + " OR NOT coalesce(" + right_ctx + ", '') RLIKE " + sql_str(r.neg_right)
                        + ")")
        whens.append("  WHEN " + " AND ".join(cond) + " THEN named_struct('registry', '" + r.key
                     + "', 'registration_number', " + _canon_sql(r, c) + ", 'rule', '" + r.id + "')")
    return "CASE\n" + "\n".join(whens) + "\n  END"


def finish_sql(cls0, token):
    """The rest of classify(): drop placeholder numbers, and give split-digit tokens their _gap rule id."""
    digits = "regexp_replace(" + cls0 + ".registration_number, '[^0-9]', '')"
    return ("CASE WHEN " + cls0 + " IS NULL OR " + digits + " RLIKE " + sql_str("^(\\d)\\1{4,}$") + " THEN NULL "
            "WHEN " + token + " RLIKE " + sql_str(_GAP) + " THEN named_struct('registry', " + cls0
            + ".registry, 'registration_number', " + cls0 + ".registration_number, 'rule', concat(" + cls0
            + ".rule, '" + GAP_SUFFIX + "')) ELSE " + cls0 + " END")


def rule_fp_sql(rule_expr):
    """SQL for rule_fp()."""
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in sorted(RULE_FP.items()))
    base = f"regexp_replace({rule_expr}, '{GAP_SUFFIX}$', '')"
    return (f"concat(CASE {base} {whens} END, CASE WHEN endswith({rule_expr}, '{GAP_SUFFIX}') THEN 'g' ELSE '' END)")
