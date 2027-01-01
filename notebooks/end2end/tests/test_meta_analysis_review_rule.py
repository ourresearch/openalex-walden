#!/usr/bin/env python3
"""Offline checks for oxjob #4366 (ZD 31701): a journal article whose title calls itself a meta-analysis ('...: a systematic
review and meta-analysis', '...: a meta-analytic review', 'Meta-analysis of ...') is typed review by CreateLocationsWithTypes,
with guards against meeting abstracts, digests, protocols and letters (the scored CASE and its rule-name twin). No warehouse,
no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_meta_analysis_review_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
LINES = CELL.split('\n')

HEAD = "      WHEN f_raw IN ('journal-article','article','article-journal') AND f_srctype = 'journal'"
TYPE_END = "dear editor' THEN 'review'"
RULE_END = "dear editor' THEN '#4366: title says meta-analysis (guarded) -> review'"
ANCHOR_TYPE = "      WHEN f_title LIKE '%a meta-analysis%' AND f_nrefs >= 20 THEN 'review'"
ANCHOR_RULE = "      WHEN f_title LIKE '%a meta-analysis%' AND f_nrefs >= 20 THEN 'K: title meta-analysis'"


def block(end):
    e = next(i for i, l in enumerate(LINES) if l.endswith(end))
    s = max(i for i in range(e + 1) if LINES[i] == HEAD)
    return s, e, '\n'.join(LINES[s:e + 1])


def sql_str(lit):
    """A Spark SQL string literal's value: backslash escapes are processed (\\\\ -> \\)."""
    return lit.encode().decode('unicode_escape').encode('latin-1').decode('utf-8')


def test_one_when_per_case():
    assert sum(l.endswith(TYPE_END) for l in LINES) == 1
    assert sum(l.endswith(RULE_END) for l in LINES) == 1


def test_order_and_twin():
    ts, te, tb = block(TYPE_END)
    rs, re_, rb = block(RULE_END)
    assert LINES.index(ANCHOR_TYPE) < ts and all(l.strip().startswith('--') for l in LINES[LINES.index(ANCHOR_TYPE) + 1:ts])
    assert rs == LINES.index(ANCHOR_RULE) + 1
    assert tb[:-len(TYPE_END)] == rb[:-len(RULE_END)]  # same conditions in both CASEs


_, _, B = block(TYPE_END)
PATS = [sql_str(m) for m in re.findall(r"RLIKE '((?:[^'\\]|\\.)*)'", B)]
TAIL, TAIL2, HEADP = PATS[0], PATS[1], PATS[2]
CODE = next(p for p in PATS if p.startswith('^\\(?'))
WORDS = next(p for p in PATS if p.startswith('protocol|'))
TRIM = sql_str(re.search(r"regexp_replace\(trim\(f_title\), '((?:[^'\\]|\\.)*)'", B).group(1))


def labels(title):
    t = title.lower().strip()
    tt = re.sub(TRIM, '', t)
    return bool(re.search(TAIL, tt) or re.search(TAIL2, tt) or re.search(HEADP, t))


def test_titles_that_call_themselves_meta_analyses():
    for t in ['The relation between emotional intelligence and subjective well-being: A meta-analytic investigation',
              'The relation between short-term emotion dynamics and psychological well-being: A meta-analysis.',
              'Interpretation Biases in Anxiety: A Three-Level Meta-Analysis',
              'Prophylactic antibiotics in hand trauma surgery: a network meta-analysis',
              'Which is the most effective treatment for lumbar spinal stenosis? A Bayesian network meta-analysis',
              'Corifollitropin alfa versus recombinant follicle-stimulating hormone: an individual patient data meta-analysis',
              'Avulsion fractures in athletes. A systematic review with meta-analysis',
              'Indacaterol versus fixed-dose combinations for COPD – a network meta-analysis',
              'Meta-Analysis Comparing Percutaneous to Surgical Access in Trans-Femoral TAVI',
              'Network meta-analysis comparing WALANT, locoregional, local and general anesthesia techniques',
              'Workplace Waste Recycling Behaviour: A Meta-Analytical Review',
              'Hemoglobin A1c for Diagnosis of Postpartum Abnormal Glucose Tolerance: Diagnostic Meta-Analysis']:
        assert labels(t), t


def test_titles_that_only_mention_meta_analysis():
    for t in ['Statistics for quantifying heterogeneity in univariate and bivariate meta-analyses of binary data: The case of '
              'meta-analyses of diagnostic accuracy',
              'Meta-Analytic Methods for Criminology',
              'Evaluating the properties of the fragility index of meta-analyses',
              'Robustness of statistical inferences using linear models with meta-analytic correlation matrices',
              'All forms of exercise effective in treating depression, meta-analysis finds',
              'Risk of X in Y: a case-control study and meta-analysis',
              'Sex ratio of the mutation frequencies in haemophilia A: estimation and meta-analysis',
              'A Bibliometric Analysis of the Meta-Analysis Studies in Nursing: Current Status and Developmental Process',
              'Meta-analysis in clinical trials']:
        assert not labels(t), t


def test_meeting_abstract_and_notice_guards():
    for t in ['10P Efficacy of X: a meta-analysis', '(192) Outcomes of Y: A systematic review and meta-analysis',
              'ps3 - 15. Z: a meta-analysis', '172eP Comparative analysis of anti HER2: A systematic review and meta-analysis']:
        assert re.search(CODE, t.lower()), t
    for t in ['5-HT2A receptor gene polymorphism and schizophrenia: a meta-analysis', '18F-FDG PET/CT in lymphoma: a meta-analysis']:
        assert not re.search(CODE, t.lower()), t  # a compound's name is no abstract code
    for t in ['ASO Visual Abstract: Sentinel Lymph Node Biopsy: A Systematic Review and Meta-analysis',
              'Errata: Do Implantable Cardioverter Defibrillators Reduce Mortality? An Updated Meta-Analysis',
              'Cystoid macular edema prophylaxis in cataract surgery: A protocol for network meta-analysis']:
        assert re.search(WORDS, t.lower()), t
    assert not re.search(WORDS, 'prophylactic antibiotics in hand trauma surgery: a network meta-analysis')


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
