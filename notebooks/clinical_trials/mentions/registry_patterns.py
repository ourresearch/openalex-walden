"""Trial registry numbers: one spec, read by the SQL builders and the tests (oxjob #3258).

A paper names the trials it reports or cites by registry number (NCT01131676, ISRCTN50189673, ...). This module
holds, for every registry we know, how its numbers look and how to write them the one way the trial entity does
(#3244's contract: `registrations[].registration_number`, `ids.<registry>`). Two things are built from it:

- CAPTURE: one lenient regex that finds candidate tokens in text (titles, abstracts, full text) and in the
  structured fields (PubMed DataBankList, Crossref clinical-trial-number). Java and Python read it alike.
- RULES: strict, anchored patterns over a cleaned token (upper case, dashes unified, everything but A-Z 0-9 / -
  removed). The first rule that matches decides the registry and the canonical number. `classify()` applies them in
  Python (tests, samples); `classify_sql()` renders the same rules as one SQL CASE for the warehouse, so the nightly
  and the tests can never disagree.

A rule with `context` is a number whose shape alone is ambiguous in running text (EudraCT's 2009-016178-33, the
Dutch NTR1014 and NL7392, Peru's PER-017-18): in text it counts only when the 80 characters before it, or the token
itself (EudraCT 2009-016178-33), name the registry. A rule with `hint_only` is a bare number (04353156) that counts only inside a structured field that names
its registry. Structured fields need no context: the field itself says it is a trial registration.

Registry keys are #3244's (`contract/fields.json`, `ids.<registry>`); PROPOSED_KEYS are ours until #3244 adds them.
"""

import re

PATTERN_VERSION = "2026-12-10.2"

# #3244 contract, fields.json `ids.<registry>` note (first cut, 10 Dec 2026). tests/test_registry_patterns.py checks
# this list against the contract when the oxjobs checkout is present.
CONTRACT_KEYS = ("nct", "eudract", "ctis", "isrctn", "chictr", "anzctr", "drks", "ctri", "jrct", "umin", "irct",
                 "ntr", "pactr", "rebec", "cris", "tctr", "utn")
# Registries the contract does not name yet (asked of #3244, 10 Dec 2026).
PROPOSED_KEYS = ("slctr", "repec", "lbctr", "itmctr", "rpcec", "japic", "jma", "chinadrugtrials")

DASHES = "‐-―−"  # hyphen, non-breaking hyphen, figure dash, en and em dashes, minus
_D = "[-" + DASHES + "]"         # one dash of any kind
_S = "[\\s:#" + DASHES + "-]{0,3}"  # what may sit between a prefix and its number

# Candidate tokens, case-insensitive. Lenient on purpose: RULES decide what counts.
_CAPTURE_PARTS = [
    "NCT" + _S + "0\\d{7}",
    "IS(?:RCTN|CRTN|CTRN|RTCN|RCNT)" + _S + "\\d{8}",
    "(?:ANZCTR" + _S + ")?(?:A(?:CTRN|CRTN|CTNR)O?|ANZCTRN?)" + _S + "0?126\\d{11}",
    "ChiCTR" + _S + "(?:[A-Z]{2,5}" + _D + "?)?\\d{8,10}",
    "(?:EUCTR|EudraCT" + _S + "(?:n[o\u00b0]\\.?|number|nr\\.?)?" + _S + ")?(?:19|20)\\d{2}" + _D + "\\d{6}" + _D + "\\d{2}(?:" + _D + "\\d{2})?",
    "D(?:RKS|KRS)" + _S + "\\d{8}",
    "CTRI" + "[\\s:#/" + DASHES + "-]{0,3}" + "\\d{4}[\\s/" + DASHES + "-]{0,3}\\d{2,3}[\\s/" + DASHES + "-]{0,3}\\d{5,6}",
    "(?:JPRN" + _S + ")?jRCT[a-z]?\\d{9,10}",
    "(?:JPRN" + _S + ")?UMIN(?:[\\s-]?CTR)?" + _S + "\\d{9}",
    "IRCT" + _S + "\\d{9,14}N\\d{1,3}",
    "NTR" + _S + "\\d{2,4}(?![.,]?\\d)",
    "NL" + _S + "(?:OMON" + _S + ")?\\d{3,6}(?![.,]?\\d)",
    "PACTR" + _S + "\\d{14,16}",
    "RBR" + _S + "\\d[0-9a-z]{5,7}(?![0-9a-z])",
    "KCT" + _S + "\\d{7}",
    "TCTR" + _S + "\\d{11}",
    "U1111[\\s" + DASHES + "-]{0,2}\\d{4}[\\s" + DASHES + "-]{0,2}\\d{4}",
    "SLCTR[\\s/" + DASHES + "-]{0,3}\\d{4}[\\s/" + DASHES + "-]{1,3}\\d{3}",
    "PER" + _D + "\\d{3}" + _D + "\\d{2}",
    "LBCTR" + _S + "\\d{10}",
    "ITMCTR" + _S + "\\d{6,14}",
    "RPCEC" + _S + "\\d{8}",
    "(?:JPRN" + _S + ")?Japic[\\s-]?CTI" + _S + "\\d{6}",
    "JMA" + _S + "IIA" + _S + "\\d{5}",
    "CTR20\\d{6}",
]
CAPTURE = "(?i)(?<![A-Za-z0-9])(?:" + "|".join(_CAPTURE_PARTS) + ")(?![0-9])"

# Context words for numbers whose shape alone is ambiguous in running text (case-insensitive, searched in the 80
# characters before the number).
_EU = ("eudra|euctr|eu[ -]?ct|ctis|clinicaltrialsregister|euclinicaltrials|clinical trials? information system|"
       "eu clinical trials? reg|european (?:union )?(?:clinical trials? )?(?:register|database)|"
       "drug regulating authorities")
# Weaker words: a registration section or a trial named nearby, without the registry's name. Rules that rest on
# them carry their own rule id, so their precision is measured (and held out if low) on its own.
_REG = "regist|trial|identifier|protocol (?:no|number|id)"
_NL = "trial ?regist|trialregister|dutch|netherlands|nederlands|\\bntr\\b|omon|ccmo"
_PE = "repec|peru|ins\\b|registro peruano"


class Rule:
    """One way a registry number is written. `canon` parts are literals, group numbers, or ('lower', n)."""

    def __init__(self, key, rule_id, pattern, canon, context=None, hint_only=False):
        self.key, self.id, self.pattern, self.canon = key, rule_id, pattern, canon
        self.context, self.hint_only = context, hint_only
        self._re = re.compile(pattern)
        self._ctx = re.compile("(?i)(?:" + context + ")") if context else None


_Y_EU = "(?:200[4-9]|201\\d|202[0-3])"  # EudraCT years: the register opened in 2004; CTIS took over in 2023

RULES = [
    # ClinicalTrials.gov
    Rule("nct", "nct", "^NCT-?(0\\d{7})$", ["NCT", 1]),
    Rule("nct", "nct_bare", "^(0\\d{7})$", ["NCT", 1], hint_only=True),
    # ISRCTN (common misspellings of the prefix kept: ISCRTN, ISCTRN, ISRTCN, ISRCNT)
    Rule("isrctn", "isrctn", "^IS(?:RCTN|CRTN|CTRN|RTCN|RCNT)-?(\\d{8})$", ["ISRCTN", 1]),
    Rule("isrctn", "isrctn_bare", "^(\\d{8})$", ["ISRCTN", 1], hint_only=True),
    # ANZCTR: ACTRN + 126 + year + sequence + check digits
    Rule("anzctr", "anzctr", "^(?:ANZCTR-?)?(?:A(?:CTRN|CRTN|CTNR)O?|ANZCTRN?)-?0?(126\\d{11})P?$", ["ACTRN", 1]),
    Rule("anzctr", "anzctr_bare", "^0?(126\\d{11})P?$", ["ACTRN", 1], hint_only=True),
    # ChiCTR: new (ChiCTR2000029308) and old (ChiCTR-TRC-12002345) forms
    Rule("chictr", "chictr", "^CHICTR-?((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1]),
    Rule("chictr", "chictr_typed", "^CHICTR-?[A-Z]{2,5}-?((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1]),
    Rule("chictr", "chictr_old", "^CHICTR-?([A-Z]{2,5})-?((?:0[5-9]|1[0-8])\\d{6})$", ["ChiCTR-", 1, "-", 2]),
    Rule("chictr", "chictr_bare", "^((?:1[5-9]|2\\d)\\d{8})$", ["ChiCTR", 1], hint_only=True),
    Rule("chictr", "chictr_old_bare", "^([A-Z]{3,4})-?((?:0[5-9]|1[0-8])\\d{6})$", ["ChiCTR-", 1, "-", 2],
         hint_only=True),
    # EU CTIS (live 2022, the rule since 2023): YYYY-5NNNNN-NN-NN. The contract keeps the full number with its
    # suffix (ids.ctis), and a trial that moved from EudraCT keeps its EudraCT number with a suffix (2020-001113-21-00). Printed without
    # the suffix, a CTIS number gets -00, its first submission.
    Rule("ctis", "ctis", "^(?:EUCT|CTIS|EUDRACT-?(?:NO|N|NUMBER|NR|ID)?)?-?(20\\d{2}-\\d{6}-\\d{2}-\\d{2})$", ["", 1], context=_EU),
    Rule("ctis", "ctis_shape", "^(20(?:2[2-9])-5\\d{5}-\\d{2}-\\d{2})$", ["", 1]),
    Rule("ctis", "ctis_nosuffix", "^(?:EUCT|CTIS|EUDRACT-?(?:NO|N|NUMBER|NR|ID)?)?-?(20(?:2[2-9])-5\\d{5}-\\d{2})$", ["", 1, "-00"], context=_EU),
    # EudraCT (2004-2023): YYYY-NNNNNN-NN; EUCTR2009-016178-33-GB is the EU register's per-country page.
    Rule("eudract", "eudract_euctr", "^(?:EUCTR|EUDRACT-?(?:NO|N|NUMBER|NR|ID)?-?)(" + _Y_EU + "-\\d{6}-\\d{2})(?:-?[A-Z]{2,3})?$", ["", 1]),
    Rule("eudract", "eudract", "^(" + _Y_EU + "-\\d{6}-\\d{2})$", ["", 1], context=_EU),
    Rule("eudract", "eudract_regctx", "^(" + _Y_EU + "-\\d{6}-\\d{2})$", ["", 1], context=_REG),
    # DRKS (DKRS misspelling kept)
    Rule("drks", "drks", "^D(?:RKS|KRS)-?(000\\d{5})$", ["DRKS", 1]),
    Rule("drks", "drks_bare", "^(000\\d{5})$", ["DRKS", 1], hint_only=True),
    # CTRI: CTRI/2011/04/001677 (two-digit month) and CTRI/2008/091/000049 (early three-digit form)
    Rule("ctri", "ctri", "^CTRI/?-?(20(?:0[7-9]|[12]\\d))/?-?(\\d{2,3})/?-?(\\d{6})$", ["CTRI/", 1, "/", 2, "/", 3]),
    Rule("ctri", "ctri_bare", "^(20(?:0[7-9]|[12]\\d))/(\\d{2,3})/(\\d{6})$", ["CTRI/", 1, "/", 2, "/", 3],
         hint_only=True),
    # jRCT: jRCTs031180051, jRCT1031220676
    Rule("jrct", "jrct", "^(?:JPRN-?/?)?JRCT([A-Z]\\d{9}|\\d{10})$", ["jRCT", ("lower", 1)]),
    # UMIN-CTR: UMIN000012524
    Rule("umin", "umin", "^(?:JPRN-?/?)?UMIN(?:-?CTR)?-?(0000\\d{5})$", ["UMIN", 1]),
    Rule("umin", "umin_bare", "^(0000\\d{5})$", ["UMIN", 1], hint_only=True),
    # IRCT: IRCT20180227038879N1, IRCT138705301058N1 (IRCR misspelling kept in structured fields only: see CAPTURE)
    Rule("irct", "irct", "^IR(?:CT|CR)(\\d{9,14}N\\d{1,3})$", ["IRCT", 1]),
    Rule("irct", "irct_bare", "^(\\d{9,14}N\\d{1,3})$", ["IRCT", 1], hint_only=True),
    # Netherlands: NTR1014 (old register), NL7392 (its 2019-2022 numbers), NL-OMON12345 (OMON, since 2022).
    # CCMO ethics numbers (NL39647.048.12) are not trial registrations: the dots keep them out of CAPTURE and RULES.
    Rule("ntr", "ntr", "^NTR-?(\\d{2,4})$", ["NTR", 1], context=_NL),
    Rule("ntr", "ntr_regctx", "^NTR-?(\\d{3,4})$", ["NTR", 1], context=_REG),
    Rule("ntr", "ntr_nl", "^NL-?(\\d{3,4})$", ["NL", 1], context=_NL),
    Rule("ntr", "ntr_omon", "^NL-?OMON-?(\\d{1,6})$", ["NL-OMON", 1]),
    Rule("ntr", "ntr_bare", "^(\\d{2,4})$", ["NTR", 1], hint_only=True),
    # PACTR: PACTR201007000192283
    Rule("pactr", "pactr", "^PACTR(20(?:0[6-9]|[12]\\d)\\d{11,12})$", ["PACTR", 1]),
    Rule("pactr", "pactr_bare", "^(20(?:0[6-9]|[12]\\d)\\d{11})$", ["PACTR", 1], hint_only=True),
    # ReBEC: RBR-2dxshp, RBR-10mvf6mb (lower case on the register)
    Rule("rebec", "rebec", "^RBR-?((?=[0-9A-Z]*[A-Z])\\d[0-9A-Z]{5,7})$", ["RBR-", ("lower", 1)]),
    # CRiS: KCT0007851, KCT0010009
    Rule("cris", "cris", "^KCT-?(00\\d{5})$", ["KCT", 1]),
    # TCTR: TCTR20130904001
    Rule("tctr", "tctr", "^TCTR-?(20(?:0[89]|[12]\\d)\\d{7})$", ["TCTR", 1]),
    Rule("tctr", "tctr_bare", "^(20(?:0[89]|[12]\\d)\\d{7})$", ["TCTR", 1], hint_only=True),
    # WHO Universal Trial Number: U1111-1152-3745
    Rule("utn", "utn", "^U1111-?(\\d{4})-?(\\d{4})$", ["U1111-", 1, "-", 2]),
    # Sri Lanka: SLCTR/2008/003
    Rule("slctr", "slctr", "^SLCTR/?-?(20\\d{2})/?-?(\\d{3})$", ["SLCTR/", 1, "/", 2]),
    # Peru: PER-017-18
    Rule("repec", "repec", "^PER-(\\d{3})-(\\d{2})$", ["PER-", 1, "-", 2], context=_PE),
    # Lebanon: LBCTR2019020194
    Rule("lbctr", "lbctr", "^LBCTR(20\\d{8})$", ["LBCTR", 1]),
    # China, traditional medicine: ITMCTR + digits (format still being checked on data)
    Rule("itmctr", "itmctr", "^ITMCTR(20\\d{8,10})$", ["ITMCTR", 1]),
    # Cuba: RPCEC00000366 (RPCEC00000366-En is its English page)
    Rule("rpcec", "rpcec", "^RPCEC(\\d{8})(?:-?[A-Z]{2})?$", ["RPCEC", 1]),
    Rule("rpcec", "rpcec_bare", "^(\\d{8})$", ["RPCEC", 1], hint_only=True),
    # Japan: JapicCTI-101339; JMACCT JMA-IIA00136
    Rule("japic", "japic", "^(?:JPRN-?/?)?JAPICCTI-?(\\d{6})$", ["JapicCTI-", 1]),
    Rule("japic", "japic_cti", "^CTI-?(\\d{6})$", ["JapicCTI-", 1], hint_only=True),
    Rule("japic", "japic_bare", "^(\\d{6})$", ["JapicCTI-", 1], hint_only=True),
    Rule("jma", "jma", "^(?:JPRN-?/?)?JMA-?IIA(\\d{5})$", ["JMA-IIA", 1]),
    # China drug trials (CDE): CTR20182353
    Rule("chinadrugtrials", "chinadrugtrials", "^CTR(20(?:0\\d|1\\d|2\\d)\\d{4})$", ["CTR", 1]),
]

# Registry names as structured sources print them -> our key (the hint for bare numbers).
PUBMED_DATABANKS = {
    "ClinicalTrials.gov": "nct", "ISRCTN": "isrctn", "ANZCTR": "anzctr", "ChiCTR": "chictr", "EudraCT": "eudract",
    "DRKS": "drks", "NTR": "ntr", "UMIN-CTR": "umin", "UMIN CTR": "umin", "JPRN": "umin", "UniMES": "umin",
    "IRCT": "irct", "CTRI": "ctri", "PACTR": "pactr", "CRiS": "cris", "ReBec": "rebec", "TCTR": "tctr",
    "SLCTR": "slctr", "RPCEC": "rpcec", "JapicCTI": "japic", "JMACCT": "jma",
    "Peruvian Clinical Trial Registry": "repec",
}
CROSSREF_REGISTRIES = {  # Crossref clinical-trial-number `registry`, the registry's DOI under 10.18810
    "10.18810/clinical-trials-gov": "nct", "10.18810/isrctn": "isrctn", "10.18810/anzctr": "anzctr",
    "10.18810/chictr": "chictr", "10.18810/euctr": "eudract", "10.18810/drks": "drks",
    "10.18810/dutch-trial-register": "ntr", "10.18810/umin-japan": "umin", "10.18810/jprn": "umin",
    "10.18810/irct": "irct", "10.18810/clinical-trial-registry-india": "ctri", "10.18810/pactr": "pactr",
    "10.18810/cris": "cris", "10.18810/rebec": "rebec", "10.18810/tctr": "tctr", "10.18810/utn": "utn",
    "10.18810/slctr": "slctr", "10.18810/rpcec": "rpcec", "10.18810/jrct": "jrct", "10.18810/jma": "jma",
    "10.18810/japic": "japic", "10.18810/repec": "repec", "10.18810/lbctr": "lbctr",
}

TEXT_KINDS = ("title", "abstract", "fulltext")
CONTEXT_CHARS = 80


def clean(token):
    """Upper case, dashes unified, everything but A-Z 0-9 / - removed (CLEAN_SQL does the same)."""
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


def classify(token, kind, hint=None, left_ctx=""):
    """(registry, registration_number, rule_id) for one candidate token, or None.

    kind: 'title', 'abstract' or 'fulltext' (text: context rules need their words before the number), or
    'structured' (a field that is a trial registration: context rules apply as they are; bare numbers need `hint`).
    """
    c = clean(token)
    for r in RULES:
        if r.hint_only and hint != r.key:
            continue
        m = r._re.match(c)
        if not m:
            continue
        if r._ctx and kind in TEXT_KINDS and not r._ctx.search((left_ctx or "")[-CONTEXT_CHARS:] + " " + token):
            continue
        return r.key, _canon(r, m), r.id
    return None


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


def classify_sql(c, kind, hint, left_ctx, token):
    """SQL for classify(): a STRUCT<registry, registration_number, rule> or NULL.

    c: the token already cleaned with clean_sql(); kind, hint, left_ctx, token (as printed): SQL expressions.
    """
    whens = []
    for r in RULES:
        cond = [c + " RLIKE " + sql_str(r.pattern)]
        if r.hint_only:
            cond.append(hint + " = '" + r.key + "'")
        if r.context:
            cond.append("(" + kind + " NOT IN ('title', 'abstract', 'fulltext') OR concat(right(coalesce(" + left_ctx
                        + ", ''), " + str(CONTEXT_CHARS) + "), ' ', " + token + ") RLIKE "
                        + sql_str("(?i)(?:" + r.context + ")") + ")")
        whens.append("  WHEN " + " AND ".join(cond) + " THEN named_struct('registry', '" + r.key
                     + "', 'registration_number', " + _canon_sql(r, c) + ", 'rule', '" + r.id + "')")
    return "CASE\n" + "\n".join(whens) + "\n  END"
