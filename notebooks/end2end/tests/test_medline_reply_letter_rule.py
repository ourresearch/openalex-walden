#!/usr/bin/env python3
"""Offline checks for oxjob #1976 (ZD 22248): a MEDLINE Letter with no abstract is typed letter only when its title says it
replies to or comments on another item. MEDLINE's Letter also covers research letters and case letters, so the tag alone
never decides. The pattern is read from the notebook itself. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_medline_reply_letter_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
[RULE] = re.findall(r"WHEN array_contains\(pubtypes, 'Letter'\) AND NOT array_contains\(pubtypes, 'Comment'\)(.*?) THEN 'letter'", CELL, re.S)
SQL_PATTERN = re.search(r"pm_title RLIKE '(.*)'$", RULE).group(1)
# Spark unescapes \\ in a string literal; Java's \b, \w and \W are ASCII, so re.A
PATTERN = re.compile(SQL_PATTERN.replace('\\\\', '\\'), re.A)
[NOT_PATTERN] = [re.compile(p.replace('\\\\', '\\'), re.A) for p in re.findall(r"AND NOT pm_title RLIKE '(.*?)'  --", RULE)]


def is_reply(title):
    return bool(PATTERN.search(title)) and not NOT_PATTERN.search(title)


REPLIES = [
    'Reply.', "Authors' reply.", 'Author Reply.', "Author's Response.", 'Response to Ramos et al.', 'Letter to editor.',
    'Comment on "Partial trisomy 11q...", report by De France et al. (1984).',
    'Re: "Orbital and periorbital extension of congenital dacryocystoceles: suggested mechanism and management".',
    'Correspondence.', 'Correspondence: Prevention of stroke.', 'Correspondence on incidence and factors associated with adverse reactions.',
    'Aspirin and Pancreatic Cancer-Response.', 'Antimetastatic Effect by Targeting CTC Cluster-Response.',
    'Safety considerations for transcranial ultrasound stimulation: A comment on Nandi et al.',
    'Methodological Limitations in Prognostic Modelling for Refractory Vogt-Koyanagi-Harada Disease: Response.',
    'Response to Kane and Coleman.', 'Response to Horta et\u00a0al.', 'In Response to Churg-Strauss Syndrome: A Case of Laryngeal Presentation.',
    'Response to the Critique by Banos et al. of Ruuska et al.', 'Response to: Reconsidering Evidence Gaps in Antibiotic Therapy.',
]
PAPERS = [
    'Re-intubation over airway exchange catheters - mind the gap.', 'Re-emergence of chikungunya virus.',
    'Recombinant human erythropoietin.', 'Review of cases of brucellosis.', 'Response of melanoma to imatinib.',
    'Immune response in infants.',
    # a bare 'response to' is a study as often as a reply: these are real MEDLINE Letters, typed article
    'Response to trametinib of histiocytosis with an activating PTPN11 mutation.', 'Response to hepatitis B vaccine in Canadian dental students.',
    'Trans-cis isomerization of urocanic acid in response to ultraviolet light.', 'Response to COVID-19 by the surgical community.',
    # 'non-response' and 'dose-response' end a study's title; 'Aspirin and Pancreatic Cancer-Response.' ends a reply's
    'Predictors of Delayed Responses to Teclistamab in Multiple Myeloma After Initial Non-Response.',
    "Temporary adalimumab dose escalation is effective in Crohn's disease patients with secondary non-response.",
    'Correspondence of Optical Super-High Magnification Dermoscopy with Histopathology of Melanocytic Lesions.',
    'Correspondence in nutrient intakes between husbands and wives.',
    'Efficacy of Antiviral Agents against the Omicron Subvariant BA.2.75.', 'West Nile virus antibodies in Colombian horses.',
    'High-flow versus low-flow nasal oxygen during procedural sedation for atrial fibrillation ablation: A randomised controlled trial.',
]


def test_replies_and_comments_match():
    assert [t for t in REPLIES if not is_reply(t)] == []


def test_studies_do_not():
    assert [t for t in PAPERS if is_reply(t)] == []


def test_the_tag_alone_never_decides():
    """Letter needs the title, no abstract, and no study or funding type."""
    for part in ('pm_no_abstract', "'Case Reports'", "'Randomized Controlled Trial'", "x LIKE 'Research Support%'", 'pm_title RLIKE'):
        assert part in RULE, part
    assert CELL.count("THEN 'letter'") - CELL.count("med_type = 'letter'") >= 2


def test_inputs_come_from_the_latest_record():
    for col in ('MedlineCitation.Article.ArticleTitle, revised_date) AS pm_title',
                'MedlineCitation.Article.Abstract IS NULL, revised_date) AS pm_no_abstract'):
        assert CELL.count('max_by(' + col) == 1


if __name__ == '__main__':
    for name, fn in sorted(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
