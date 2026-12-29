"""oxjob #3361: an OJS record states its volume, issue and pages only in dc:source, beside its ISSNs.

Repo.py holds a pure-Python block (ojs_citation and its constants). Plain Python, no Spark: cut the block out of the
notebook, write it out as a module, import it and run it on dc:source values read from harvested files (12 Dec 2026).
"""
import sys
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
REPO = (INGEST / "Repo.py").read_text()
START = "# --- ojs citation block (oxjob #3361): start."
END = "# --- ojs citation block (oxjob #3361): end ---"


@pytest.fixture(scope="module")
def ojs_citation(tmp_path_factory):
    folder = tmp_path_factory.mktemp("ojs")
    (folder / "ojs_block_3361.py").write_text("import html\nimport re\n\n" + REPO[REPO.index(START):REPO.index(END)])
    sys.path.insert(0, str(folder))
    try:
        import ojs_block_3361
    finally:
        sys.path.remove(str(folder))
    return ojs_block_3361.ojs_citation


@pytest.mark.parametrize("sources, expected", [
    (["Scientific Behavior; Vol. 7 No. 2 (2024): Conducta científica; 34-59",
      "Conducta científica ; Vol. 7 Núm. 2 (2024): Conducta científica; 34-59", "2710-9957"], ["7", "2", "34", "59"]),
    (["Biosaia; Núm. 7 (2018)", "2254-3821"], [None, "7", None, None]),
    (["Letras; n. 6: (Dez. 1993) – Literatura e História; 7-26", "2176-1485", "1519-3985"], [None, "6", "7", "26"]),
    (["วารสาร; ปีที่ 15 ฉบับที่ 1 (2021): ปีที่ 15; 20-36"], ["15", "1", "20", "36"]),
    (["مجلة; مجلد 2 عدد 3 (2026): مجلة; 112 - 146"], ["2", "3", "112", "146"]),
    (["ALISHER NAVOIY; ##issue.vol## 1 ##issue.no## 2 (2021): М"], ["1", "2", None, None]),  # a locale string OJS lacked
    (["Asien; Nr. 112/113 (2009): ASIEN (Juli/Oktober)", "Asien; 期 112/113 (2009): ASIEN"], [None, "112/113", None, None]),
    (["Reproductive Medicine; No. 3 (40) (2019): Reproductive medicine; 29-36"], [None, "3 (40)", "29", "36"]),
    (["Review; Vol. 3 No. 3–4 (2009): In Terror; 01–09"], ["3", "3-4", "1", "9"]),
    (["Letras; n. 70 (2025): Literatura; e87401"], [None, "70", "e87401", None]),  # an article number
    (["Observatorio Medioambiental; No 4 (2001); 151"], [None, "4", "151", None]),  # a start page
    (["Science &amp;amp; Technique; № 4 (2002); 86-88"], [None, "4", "86", "88"]),  # escaped twice
    (["Journal; Vol. 2020 No. 3 (2020); 10-20"], [None, "3", "10", "20"]),  # a year is no volume
    (["B; Vol. 30 No. Supplement 1 (2024): B; 11-16"], ["30", None, "11", "16"]),
    (["Ágora; No. 17.1 (2015); 199-235"], [None, "17.1", "199", "235"]),
    (["ACI; Vol 5, No 2 (S) (2019): Supplements"], ["5", None, None, None]),
    (["Educational Research; Vol. 2 No. 2 SPECIAL (2023): Educational Research"], ["2", None, None, None]),
    (["Revista Educação; v. 11 n. 2 ESP (2016); 5"], ["11", None, "5", None]),
    (["J; No. 23 [2] (2025): J; 21-24"], [None, None, "21", "24"]),
    (["J; Vol. 30 Especial (2018): J; 4-9"], ["30", None, "4", "9"]),
    (["Educação e Matemática; N.º 139 e 140 (2016): T; 53-60"], [None, None, "53", "60"]),  # two issues in one
    (["Journal of Soil and Water Conservation; Vol. 14 No. 3 & 4 (1966)"], ["14", None, None, None]),
    (["Ágora Journal; Vol. 36 No. 1 e n. 2 (2025);  e-20253629"], ["36", None, None, None]),
    (["Revista; Vol. 5, No. 1, 2015; 3-9"], ["5", "1", "3", "9"]),
    (["Постулат; № 4 апрель (2019): Градиент науки"], [None, "4", None, None]),  # a month
    (["J; No. 5.D (2024); 10-20"], [None, None, "10", "20"]),
    (["J; Vol. 8 No. 2 (Suppl. 2024): J; 10-20"], ["8", None, "10", "20"]),
    (["J; Vol. 8 No. 2 (2024): Special Issue; 10-20"], ["8", "2", "10", "20"]),
    (["J; Vol. 8 No. 2, Español (2024); 10-20"], ["8", "2", "10", "20"]),
    (["J; Vol. 4 No. 3 (2026); 70-29"], ["4", "3", None, None]),  # a range that runs backwards
    (["Boletín; Vol 3; 2019-2020"], ["3", None, None, None]),  # years
    (["Arthur Gray World War I materials; 1977; 1982"], None),  # years, no volume or issue
    (["Library; Annual report 2023; 2019-2022"], None),
    (["Library; Annual report; 12"], None),  # no volume, issue or year: not known to be a citation
    (["Kurdish Studies; Vol. 11 No. 2 (2023); 1914-1922"], ["11", "2", "1914", "1922"]),  # pages, not years
    (["Trierer Zeitschrift; Bd. 75/76 (2012/2013): T; 9-64"], [None, None, "9", "64"]),
    (["J; Vol. 4 No. 3 (2026); 5-9", "K; Vol. 5 No. 3 (2026); 5-9"], [None, "3", "5", "9"]),  # the values disagree
    (["reponame:Repositório Institucional da UCB", "instname:Universidade Católica de Brasília", "instacron:UCB"], None),
    (["https://www.ihgp.net.br/revista/index.php/revista/article/view/226"], None),
    (["Francia-Recensio; 2018/1"], None),
    (["2254-3821"], None),
    ([], None),
    ([None], None),
])
def test_citation(ojs_citation, sources, expected):
    assert ojs_citation(sources) == expected


def test_the_stored_shape_keeps_the_last_value_and_the_list():
    fold = REPO[REPO.index("def fold_dc_wrapper"):REPO.index("MAX_TITLE_LENGTH = ")]
    assert 'F.try_element_at(values, F.lit(-1))' in fold  # what a string read of a repeated element kept
    assert 'DC_REPEATED = {"dc:source": "dc_sources", "dc:title": "dc_titles", "dc:language": "dc_languages"}' in REPO
    reparse = (INGEST / "RepoReparse.py").read_text()
    assert 'repo["_dc_record_struct"]' in reparse  # rebuilds stored rows with the stored shape, not the read one


def test_pages_only_from_a_record_without_a_doi():
    text = REPO.split(END, 1)[1]
    assert 'no_doi = ~F.coalesce(F.expr("exists(ids, id -> id.namespace = \'doi\')")' in text
    assert '.withColumn("_ojs_pages", F.when(no_doi, F.col("_ojs")))' in text
    assert 'F.col("_ojs_pages").getItem(2)' in text and 'F.col("_ojs_pages").getItem(3)' in text
