#!/usr/bin/env python3
"""Checks for oxjob #3750 (ZD 28808): no title carrying a JST machine-translation marker is served.

CreateLocationsMapped blanks a record's title, normalized title and title key when the title carries
【JST・京大機械翻訳】, 【Powered by NICT】 or 【JST機械翻訳】 (any case; brackets damaged to '?' too), and tests the
served title after the subtitle / PubMed / AVESIS joins as well. CreateWorksBase drops such a title from the title
vote. The three copies of the gate and regex must stay identical, so a marker added to one reaches all three.

Offline (pytest, no warehouse): reads the notebooks' own text, checks the three copies are byte-identical, and runs
the regex (Python's re reads this pattern the same way as Java's) on cases from our data: every marker form is
caught, and real titles about machine translation, JST's own programmes or 'pnictides' are not.

Run from any directory: python3 notebooks/end2end/tests/test_jst_mt_title_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]


def cell_text(nb, needle):
    return next(''.join(c['source']) for c in json.loads((HERE / nb).read_text())['cells']
                if needle in ''.join(c['source']))


CLM = cell_text('CreateLocationsMapped.ipynb', 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n')
CWB = cell_text('CreateWorksBase.ipynb', 'get_highest_priority_value(titles, titles.title)')

GATE_RE = re.compile(r"COALESCE\(\((\w+) LIKE '%機械翻訳%' OR \1 ILIKE '%nict%'\)\s+AND \1 RLIKE '([^']+)', FALSE\)")


def copies():
    found = [(m.group(1), m.group(2)) for text in (CLM, CWB) for m in GATE_RE.finditer(text)]
    return found


def test_three_identical_copies():
    found = copies()
    assert len(found) == 3, found
    assert len({rx for _, rx in found}) == 1, found
    assert 'AS is_jst_mt_title' in CLM
    assert 'v -> CASE WHEN t.is_jst_mt_title OR' in CLM
    assert "CASE WHEN t.is_jst_mt_title AND t.merge_key IS NOT NULL" in CLM
    assert '-- oxjob #3750' in CWB and '998' not in CWB[CWB.index('THEN title END AS title,') - 600:CWB.index('THEN title END AS title,') + 200]


def test_legacy_abstract_withheld_wherever_the_record_sits():
    # the legacy fallback is anti-joined on the marked record (a MAG J-GLOBAL record with no title), so it follows merges
    cte = CWB[CWB.index('  abstracts_backfill AS ('):CWB.index('FROM openalex.abstracts.repo_description_fill rdf')]
    assert 'LEFT ANTI JOIN openalex.abstracts.abstracts_backfill_withheld wh ON bf.work_id = wh.work_id' in cte
    assert re.search(r"LEFT ANTI JOIN \(\s*SELECT work_id FROM openalex\.works\.locations_mapped_curated\s+"
                     r"WHERE provenance = 'mag' AND title IS NULL AND landing_page_url LIKE '%jglobal\.jst\.go\.jp%'\s*"
                     r"\) jmt ON bf\.work_id = jmt\.work_id", cte)
    # before the union, so a repository record's own description still shows
    assert cte.index(') jmt ON') < cte.index('UNION ALL')


def sql_literal_to_python(rx):
    # the SQL string literal escapes a backslash as two; the regex engine sees one
    return rx.replace('\\\\', '\\')


MARKED = [
    'ドリフトを低減したH.264/AVCビデオにおける関心領域のためのビットストリームに基づくスクランブリング【Powered by NICT】',
    'PANI‐TIO_2光触媒の調製及びそのメチルオレンジの分解の性能を【JST・京大機械翻訳】',
    'シリコーンゴムの補強剤としての微結晶セルロース【powered by nict】',
    '昆山某三級病院看護師の睡眠の現状及び影響要素分析【jst・京大機械翻訳】',
    'CASP9遺伝子多型と卵巣癌プラチナ系薬剤耐性の関係【JST・京大機械翻訳】 | 文献情報 | J-GLOBAL 科学技術総合リンクセンター',
    'GaN単結晶ウエハ中の残留水素によるGa格子サイト周辺の歪の観測【JST・京大機械翻訳】|||',
    '??????????????????????????????????????????NMR????????????????????????Powered by NICT???',
    '新しい手法【JST機械翻訳】',
]
KEPT = [
    'JICSTにおける英文データベースの作成(特集:ドキュメンテーションと機械翻訳)',
    '翻訳教育の効率性向上のための一考察 - 機械翻訳文の誤訳分析を中心に -',
    '科学技術振興機構（ＪＳＴ）における技術移転支援と近年のライセンス傾向',
    'Synthesis and characterisation of layered oxypnictides and oxychalcogenides',
    'セキュリティ設計・高信頼化設計 最先端ICT技術の実証プラットフォーム~NICT総合テストベッド~',
    'Perspektywy komparatystyczne w studiach nad piśmiennictwem Polski i Węgier doby renesansu',
]


def flagged(title):
    rx = re.compile(sql_literal_to_python(copies()[0][1]))
    gate = '機械翻訳' in title or 'nict' in title.lower()
    return bool(gate and rx.search(title))


def test_marked_titles_are_caught():
    for t in MARKED:
        assert flagged(t), t


def test_real_titles_are_kept():
    for t in KEPT:
        assert not flagged(t), t


if __name__ == '__main__':
    test_three_identical_copies()
    test_legacy_abstract_withheld_wherever_the_record_sits()
    test_marked_titles_are_caught()
    test_real_titles_are_kept()
    print(f'ok: 3 identical copies; {len(MARKED)} marked titles caught, {len(KEPT)} real titles kept')
