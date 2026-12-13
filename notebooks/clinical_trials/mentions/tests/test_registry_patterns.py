"""Tests for registry_patterns (oxjob #3258): what counts as a trial registry number, and how it is written."""

import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import registry_patterns as rp  # noqa: E402

CONTRACT = os.path.expanduser("~/ox/oxjobs/working/clinical-trials-schema/contract/fields.json")

# (token as printed, kind, hint, left context) -> (registry, registration_number) or None
CASES = [
    # ClinicalTrials.gov
    ("NCT01131676", "abstract", None, "", ("nct", "NCT01131676")),
    ("NCT 01131676", "fulltext", None, "", ("nct", "NCT01131676")),
    ("nct-01131676", "title", None, "", ("nct", "NCT01131676")),
    ("NCT–01131676", "fulltext", None, "", ("nct", "NCT01131676")),
    ("00001246", "structured", "nct", "", ("nct", "NCT00001246")),
    ("00001246", "structured", None, "", None),
    ("NCT11131676", "abstract", None, "", None),  # NCT numbers start NCT0
    ("NCT0113167", "abstract", None, "", None),
    # ISRCTN, misspelt prefixes kept
    ("ISRCTN50189673", "abstract", None, "", ("isrctn", "ISRCTN50189673")),
    ("ISCRTN06180958", "structured", "isrctn", "", ("isrctn", "ISRCTN06180958")),
    ("ISCTRN 16267685", "fulltext", None, "", ("isrctn", "ISRCTN16267685")),
    ("04353156", "structured", "isrctn", "", ("isrctn", "ISRCTN04353156")),
    ("ISRCTN125595588", "structured", "isrctn", "", None),
    # ANZCTR
    ("ACTRN12620000445976", "abstract", None, "", ("anzctr", "ACTRN12620000445976")),
    ("ACTRN 12605000066684", "fulltext", None, "", ("anzctr", "ACTRN12605000066684")),
    ("ACTRN12615001226594p", "structured", "anzctr", "", ("anzctr", "ACTRN12615001226594")),
    ("ACTRN012605000009617", "structured", "anzctr", "", ("anzctr", "ACTRN12605000009617")),
    ("ANZCTRN12607000551493", "structured", "anzctr", "", ("anzctr", "ACTRN12607000551493")),
    ("12605000066684", "structured", "anzctr", "", ("anzctr", "ACTRN12605000066684")),
    ("ANZCTR12614000705684", "structured", "anzctr", "", ("anzctr", "ACTRN12614000705684")),
    # ChiCTR
    ("ChiCTR2000029308", "abstract", None, "", ("chictr", "ChiCTR2000029308")),
    ("CHICTR-1800014986", "structured", "chictr", "", ("chictr", "ChiCTR1800014986")),
    ("ChiCTR-TRC-12002345", "fulltext", None, "", ("chictr", "ChiCTR-TRC-12002345")),
    ("chictr-onrc-08000255", "structured", "chictr", "", ("chictr", "ChiCTR-ONRC-08000255")),
    ("CCC-13003940", "structured", "chictr", "", ("chictr", "ChiCTR-CCC-13003940")),
    ("1800014432", "structured", "chictr", "", ("chictr", "ChiCTR1800014432")),
    # EudraCT and CTIS
    ("2009-016178-33", "abstract", None, "EudraCT number: ", ("eudract", "2009-016178-33")),
    ("2009-016178-33", "fulltext", None, "registered in the EU Clinical Trials Register (", ("eudract", "2009-016178-33")),
    ("2009-016178-33", "abstract", None, "grant no. ", None),
    ("2009-016178-33", "structured", "eudract", "", ("eudract", "2009-016178-33")),
    ("2004–003863-59", "structured", "eudract", "", ("eudract", "2004-003863-59")),
    ("EUCTR2009-016178-33-GB", "fulltext", None, "", ("eudract", "2009-016178-33")),
    ("EUDRACT2006-005003-33", "structured", "eudract", "", ("eudract", "2006-005003-33")),
    ("EudraCT no. 2006-005003-33", "abstract", None, "", ("eudract", "2006-005003-33")),
    ("EudraCT: 2022-500014-26-00", "abstract", None, "", ("ctis", "2022-500014-26-00")),
    ("2020-001113-21-00", "fulltext", None, "EudraCT ", ("ctis", "2020-001113-21-00")),
    ("2022-500014-26", "abstract", None, "CTIS: ", ("ctis", "2022-500014-26-00")),
    ("2022-500014-26-00", "abstract", None, "EU CT number ", ("ctis", "2022-500014-26-00")),
    ("2022-500657-17-00", "structured", "eudract", "", ("ctis", "2022-500657-17-00")),
    ("2001-016178-33", "structured", "eudract", "", None),  # before EudraCT existed
    ("2008-A00694-51", "structured", "eudract", "", None),  # a French ID-RCB number, not EudraCT
    # DRKS
    ("DRKS00004191", "abstract", None, "", ("drks", "DRKS00004191")),
    ("DKRS 00003158", "structured", "drks", "", ("drks", "DRKS00003158")),
    ("DRKS0000897", "structured", "drks", "", None),
    # CTRI
    ("CTRI/2011/04/001677", "abstract", None, "", ("ctri", "CTRI/2011/04/001677")),
    ("CTRI/2008/091/000049", "structured", "ctri", "", ("ctri", "CTRI/2008/091/000049")),
    ("CTRI201312004180", "structured", "ctri", "", ("ctri", "CTRI/2013/12/004180")),
    ("2011/08/001957", "structured", "ctri", "", ("ctri", "CTRI/2011/08/001957")),
    ("CTRI/2019/03/01816", "structured", "ctri", "", None),
    ("REF/2022/04/053062", "structured", "ctri", "", None),  # a CTRI reference number, not a registration
    # Japan
    ("jRCTs031180051", "abstract", None, "", ("jrct", "jRCTs031180051")),
    ("JRCT1031220676", "structured", "japic", "", ("jrct", "jRCT1031220676")),
    ("UMIN000012524", "abstract", None, "", ("umin", "UMIN000012524")),
    ("UMIN 000001810", "structured", "umin", "", ("umin", "UMIN000001810")),
    ("JPRN/UMIN000004490", "structured", "umin", "", ("umin", "UMIN000004490")),
    ("UMIN-CTR 000011884", "structured", "umin", "", ("umin", "UMIN000011884")),
    ("C000000029", "structured", "umin", "", None),  # UMIN's receipt number, not the trial ID
    ("JapicCTI-101339", "fulltext", None, "", ("japic", "JapicCTI-101339")),
    ("Japic CTI-111724", "structured", "japic", "", ("japic", "JapicCTI-111724")),
    ("CTI-153047", "structured", "japic", "", ("japic", "JapicCTI-153047")),
    ("JMA-IIA00136", "structured", "jma", "", ("jma", "JMA-IIA00136")),
    # IRCT
    ("IRCT20180227038879N1", "abstract", None, "", ("irct", "IRCT20180227038879N1")),
    ("IRCT138705301058N1", "structured", "irct", "", ("irct", "IRCT138705301058N1")),
    ("irct20090117001556n114", "structured", "irct", "", ("irct", "IRCT20090117001556N114")),
    ("IRCR20180227038879N1", "structured", "irct", "", ("irct", "IRCT20180227038879N1")),
    # Netherlands: context in text, not in structured fields
    ("NTR1014", "structured", "ntr", "", ("ntr", "NTR1014")),
    ("NTR1014", "abstract", None, "Netherlands Trial Register (", ("ntr", "NTR1014")),
    ("NTR1014", "abstract", None, "expression of ", None),
    ("NL7392", "fulltext", None, "registered at trialregister.nl (", ("ntr", "NL7392")),
    ("NL7392", "fulltext", None, "sample ", None),
    ("NL-OMON12345", "fulltext", None, "", ("omon", "NL-OMON12345")),
    ("1298", "structured", "ntr", "", ("ntr", "NTR1298")),
    # The rest
    ("PACTR201007000192283", "abstract", None, "", ("pactr", "PACTR201007000192283")),
    ("201106000304583", "structured", "pactr", "", ("pactr", "PACTR201106000304583")),
    ("RBR-2dxshp", "abstract", None, "", ("rebec", "RBR-2dxshp")),
    ("RBR-3FTHF8", "structured", "rebec", "", ("rebec", "RBR-3fthf8")),
    ("RBR-10mvf6mb", "fulltext", None, "", ("rebec", "RBR-10mvf6mb")),
    ("RBR-123456", "fulltext", None, "", None),
    ("RBR binary", "title", None, "", None),
    ("KCT0010009", "abstract", None, "", ("cris", "KCT0010009")),
    ("ChiCTR-ICR-2200060359", "abstract", None, "", ("chictr", "ChiCTR2200060359")),
    ("EudraCT-No. 2010-019173-16", "abstract", None, "", ("eudract", "2010-019173-16")),
    ("2023-508155-40-00", "abstract", None, "Clinical trial information: ", ("ctis", "2023-508155-40-00")),
    ("2011-003425-96", "abstract", None, "trial (European Union Drug Regulating Authorities Clinical Trials ",
     ("eudract", "2011-003425-96")),
    ("2019-004294-13", "abstract", None, "TRIAL REGISTRATION: ", ("eudract", "2019-004294-13")),
    ("NTR4108", "abstract", None, "a multicenter randomized trial (", None),  # "trial" alone is too weak
    ("KCT0007851", "abstract", None, "", ("cris", "KCT0007851")),
    ("KCT 0002846", "structured", "cris", "", ("cris", "KCT0002846")),
    ("TCTR20130904001", "abstract", None, "", ("tctr", "TCTR20130904001")),
    ("TCTR 20,220,328,009", "structured", "tctr", "", ("tctr", "TCTR20220328009")),
    ("U1111-1152-3745", "abstract", None, "", ("utn", "U1111-1152-3745")),
    ("u111111367146", "structured", "utn", "", ("utn", "U1111-1136-7146")),
    ("SLCTR/2008/003", "abstract", None, "", ("slctr", "SLCTR/2008/003")),
    ("PER-017-18", "abstract", None, "registered in REPEC (", ("repec", "PER-017-18")),
    ("PER-017-18", "abstract", None, "", None),
    ("LBCTR2019020194", "abstract", None, "", ("lbctr", "LBCTR2019020194")),
    ("RPCEC00000366-En", "structured", "rpcec", "", ("rpcec", "RPCEC00000366")),
    ("CTR20182353", "structured", "nct", "", ("chinadrugtrials", "CTR20182353")),
]


# Forms the outside reviews found missing (oxjob #3258 review, 10 Dec 2026), with the rule id each must get.
# (token as printed, kind, hint, left context, right context) -> (registry, registration_number, rule) or None
RULE_CASES = [
    ("NCT\u00a001131676", "fulltext", None, "", "", ("nct", "NCT01131676", "nct")),
    ("NCT 0113 1676", "fulltext", None, "", "", ("nct", "NCT01131676", "nct_gap")),
    ("NCT number: 01131676", "abstract", None, "", "", ("nct", "NCT01131676", "nct")),
    ("NCT No. 01131676", "abstract", None, "", "", ("nct", "NCT01131676", "nct")),
    ("ClinicalTrials.gov identifier: 01131676", "abstract", None, "", "", ("nct", "NCT01131676", "nct_ctgov")),
    ("NCTO1131676", "fulltext", None, "", "", ("nct", "NCT01131676", "nct_ocr")),
    ("NCT00000000", "fulltext", None, "", "", None),
    ("ISCRTN06180958", "abstract", None, "", "", ("isrctn", "ISRCTN06180958", "isrctn_typo")),
    ("ISRCTN 5018 9673", "fulltext", None, "", "", ("isrctn", "ISRCTN50189673", "isrctn_gap")),
    ("EudraCT 2009 \u2013 016178 \u2013 33", "fulltext", None, "", "", ("eudract", "2009-016178-33", "eudract_kw")),
    ("2009-016178-33", "fulltext", None, "", " (EudraCT)", ("eudract", "2009-016178-33", "eudract")),
    ("2010-024264-18", "abstract", None, "EudraCT: ", "", ("eudract", "2010-024264-18", "eudract")),
    ("2010-524264-18", "abstract", None, "EudraCT: ", "", None),  # 5xxxxx sequences are CTIS's
    ("CTIS2022-500014-26-00", "fulltext", None, "", "", ("ctis", "2022-500014-26-00", "ctis_kw")),
    ("2022-500014-26", "abstract", None, "Trial registration: ", "", ("ctis", "2022-500014-26-00",
                                                                       "ctis_nosuffix_regctx")),
    ("jRCTs 031180051", "abstract", None, "", "", ("jrct", "jRCTs031180051", "jrct")),
    ("jRCT-s031180051", "abstract", None, "", "", ("jrct", "jRCTs031180051", "jrct")),
    ("IRCT-20180227038879N1", "abstract", None, "", "", ("irct", "IRCT20180227038879N1", "irct")),
    ("PACTR-201007000192283", "abstract", None, "", "", ("pactr", "PACTR201007000192283", "pactr")),
    ("Japic-CTI-101339", "abstract", None, "", "", ("japic", "JapicCTI-101339", "japic")),
    ("JMA-IIA-00136", "abstract", None, "", "", ("jma", "JMA-IIA00136", "jma")),
    ("JMA-IIB00012", "abstract", None, "", "", ("jma", "JMA-IIB00012", "jma")),
    ("ChiCTR-TRC-00000123", "abstract", None, "", "", ("chictr", "ChiCTR-TRC-00000123", "chictr_old")),
    ("OMON20092", "abstract", None, "registered in the Dutch trial register: ", "", ("omon", "NL-OMON20092", "omon_ctx")),
    ("OMON20092", "abstract", None, "", "", None),
    ("NL-OMON20092", "abstract", None, "", "", ("omon", "NL-OMON20092", "omon")),
    ("OMON-1", "title", None, "Geotrichum candidum strain ", "", None),
    ("NL-OMON57", "abstract", None, "", ",198)", None),
    ("NTR-1234", "fulltext", None, "Antibody catalog ", "", None),
    ("NTR 2015", "fulltext", None, "Netherlands Twin Register (", ")", None),
    ("NTR200", "fulltext", None, "Netherlands Trial Register ", "mg daily", None),
    ("NL-2300", "fulltext", None, "registered in the Netherlands Trial Register; Leiden, ", " RC", None),
    ("PER-017-18", "fulltext", None, "these proteins ", "", None),
    ("04353156", "abstract", "isrctn", "", "", None),  # bare numbers count only in structured fields
    ("U1111-1111-1111", "abstract", None, "", "", None),
]


@pytest.mark.parametrize("token,kind,hint,left,right,want", RULE_CASES)
def test_rule_ids(token, kind, hint, left, right, want):
    assert rp.classify(token, kind, hint, left, right) == want
    if kind in rp.TEXT_KINDS and want:
        text = left + token + right
        assert any(token in c for c in rp.capture(text)), token


def test_fingerprints_follow_the_rule():
    assert rp.rule_fp("nct_gap") == rp.rule_fp("nct") + "g"
    assert len(set(rp.RULE_FP.values())) == len(rp.RULES)


@pytest.mark.parametrize("token,kind,hint,ctx,want", CASES)
def test_classify(token, kind, hint, ctx, want):
    got = rp.classify(token, kind, hint, ctx)
    assert (got[:2] if got else None) == want


TEXTS = [
    # A long list of short numbers: the scan's context window must still reach the registry name (scan_text).
    ("Netherlands Trial Register: " + ", ".join(f"NTR{1000 + i}" for i in range(40)) + ".",
     [f"NTR{1000 + i}" for i in range(40)]),
    ("Registered at ClinicalTrials.gov (NCT01131676) and ISRCTN50189673.", ["NCT01131676", "ISRCTN50189673"]),
    ("Trial registration: ACTRN12620000445976; ChiCTR-TRC-12002345.", ["ACTRN12620000445976", "ChiCTR-TRC-12002345"]),
    ("EudraCT 2009-016178-33 and CTRI/2011/04/001677.", ["EudraCT 2009-016178-33", "CTRI/2011/04/001677"]),
    ("NCT011316761 is not a number; xNCT01131676 is glued to a word.", []),
    ("The ethics committee approved it (NL39647.048.12).", []),
    ("RBR-2dxshp, jRCTs031180051, UMIN000012524, IRCT20180227038879N1", ["RBR-2dxshp", "jRCTs031180051",
                                                                         "UMIN000012524", "IRCT20180227038879N1"]),
    ("EudraCT: 2015-001234-56, 2016-002345-67, 2017-003456-78.", ["EudraCT: 2015-001234-56", "2016-002345-67",
                                                                  "2017-003456-78"]),
    ("Ensayo NCT\u00a001131676 y ISRCTN\u202f50189673.", ["NCT\u00a001131676", "ISRCTN\u202f50189673"]),
]


@pytest.mark.parametrize("text,want", TEXTS)
def test_capture(text, want):
    assert rp.capture(text) == want


def test_every_case_is_captured_from_text():
    """Text cases must be found by CAPTURE before RULES can read them."""
    for token, kind, hint, ctx, want in CASES:
        if kind in rp.TEXT_KINDS and want:
            text = ctx + token + "."
            got = []
            for m in __import__("re").finditer(rp.CAPTURE, text):
                got.append(rp.classify(m.group(0), kind, None, text[:m.start()], text[m.end():]))
            assert [g[:2] for g in got if g] == [want], token


def test_keys_are_the_contracts_or_proposed():
    keys = {r.key for r in rp.RULES}
    assert keys == set(rp.CONTRACT_KEYS)


@pytest.mark.skipif(not os.path.exists(CONTRACT), reason="oxjobs checkout not on this machine")
def test_contract_keys_match_fields_json():
    fields = json.load(open(CONTRACT))["fields"]
    note = next(f["note"] for f in fields if f["path"] == "ids.<registry>")
    keys = note.split("keys:")[1].split(";")[0]
    keys = [k.split("(")[0].strip() for k in keys.split(",")]
    assert tuple(k for k in keys if k not in rp.NOT_SEARCHED) == rp.CONTRACT_KEYS and set(rp.NOT_SEARCHED) <= set(keys)


def test_sql_renders_every_rule():
    sql = rp.classify_sql(rp.clean_sql("tok"), "kind", "hint", "lctx", "rctx")
    assert sql.count(" WHEN ") == len(rp.RULES)
    assert "'" not in rp.CAPTURE


def test_fulltext_staging_skips_types_that_carry_another_works_text():
    import mention_sql as ms
    ft = ms.stage_text("fulltext")
    assert "'peer-review'" in ft and "'supplementary-materials'" in ft and "NOT IN (SELECT id FROM" in ft
    assert "NOT IN (SELECT id FROM" not in ms.stage_text("abstract")


def test_fulltext_staging_skips_a_text_held_by_many_works():
    import mention_sql as ms
    shared = ms.shared_text_works_sql("x.y")
    assert "x.y.registry_number_candidates" in shared and "count(DISTINCT t) >= 3" in shared
    # a paper's supporting files and reviews hold its text too: they must not count as holders
    assert "type NOT IN ('peer-review'" in shared
    assert ms.shared_text_works_sql("x.y") in ms.stage_text("fulltext", "x.y")
    assert "count(DISTINCT t)" not in ms.stage_text("title") + ms.stage_text("abstract")
