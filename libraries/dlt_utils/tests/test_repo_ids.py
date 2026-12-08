"""Tests for extract_ids (oxjob #881 extraction, oxjob #880 P3 doi: rule)."""

from openalex.dlt.repo_ids import extract_ids


def _ids(results, ns):
    return [r["id"] for r in results if r["namespace"] == ns]


def test_doi_prefixed_native_id_is_read_as_self_doi():
    # oxjob #880 P3 -- the Open MIND shape
    r = extract_ids([], "doi:10.57451/lhd.a.cxsmap7_nustar.101329.1")
    assert _ids(r, "doi") == ["10.57451/lhd.a.cxsmap7_nustar.101329.1"]
    d = [x for x in r if x["namespace"] == "doi"][0]
    assert d["relationship"] == "self"
    # native_id still recorded as pmh self alongside
    assert _ids(r, "pmh") == ["doi:10.57451/lhd.a.cxsmap7_nustar.101329.1"]


def test_doi_rule_is_anchored_not_a_substring_match():
    # a doi buried mid-string must NOT be read -- the reference-DOI trap (evidence/q40)
    r = extract_ids([], "oai:site.org:something/doi:10.1016/j.fake.1")
    assert _ids(r, "doi") == []


def test_dc_identifier_doi_wins_no_duplicate():
    # 444,188 records carry the DOI in dc:identifier too -- must not end up with two doi entries
    r = extract_ids(["https://doi.org/10.57451/xyz.1"], "doi:10.57451/xyz.1")
    assert _ids(r, "doi") == ["10.57451/xyz.1"]


def test_arxiv_native_id_does_not_mint_a_doi():
    # the rule removed 2025-04-23 fabricated 10.48550/arxiv.* DOIs -- must stay dead
    r = extract_ids([], "oai:arXiv.org:2101.00001")
    assert _ids(r, "doi") == []
    assert _ids(r, "pmh") == ["oai:arXiv.org:2101.00001"]


def test_arxiv_abs_url_still_extracts_with_self_relationship():
    r = extract_ids(["https://arxiv.org/abs/2101.00001"], "oai:arXiv.org:2101.00001")
    a = [x for x in r if x["namespace"] == "arxiv"]
    assert a and a[0]["id"] == "arXiv:2101.00001" and a[0]["relationship"] == "self"


def test_pmid_and_pmcid_patterns_present():
    # RepoBackfill's drifted copy had lost these -- the shared module restores them there
    r = extract_ids(["https://www.ncbi.nlm.nih.gov/pubmed/12345",
                     "https://www.ncbi.nlm.nih.gov/pmc/articles/PMC67890"], "oai:x:1")
    assert _ids(r, "pmid") == ["12345"]
    assert _ids(r, "pmcid") == ["PMC67890"]


def test_null_inputs_are_safe():
    assert extract_ids(None, None) == []
    assert extract_ids([], None) == [] or extract_ids([], None)[0]["namespace"] == "pmh"


def test_none_identifiers_still_yields_native_id_and_doi():
    """The Open MIND shape exactly: NO dc:identifier at all (None, not []).

    The original code returned [] here before reaching the native_id handling -- which is why
    Open MIND records published ids: [] and why the first P3 deployment extracted zero DOIs
    (caught live on refresh 8223b9d2, 2026-08-26)."""
    r = extract_ids(None, "doi:10.57451/lhd.a.ti_crystal.129521.1")
    assert _ids(r, "doi") == ["10.57451/lhd.a.ti_crystal.129521.1"]
    assert _ids(r, "pmh") == ["doi:10.57451/lhd.a.ti_crystal.129521.1"]


def test_none_identifiers_plain_oai_native_gets_pmh():
    r = extract_ids(None, "oai:example.org:123")
    assert _ids(r, "pmh") == ["oai:example.org:123"]
    assert _ids(r, "doi") == []


def test_new_ncbi_hosts_pmid_and_pmcid():
    # oxjob #2112: PMC's OAI endpoint since 8 Dec 2025 lists these three forms (oai:pubmedcentral.nih.gov:3343030)
    r = extract_ids(["https://pmc.ncbi.nlm.nih.gov/articles/PMC3343030/",
                     "https://pubmed.ncbi.nlm.nih.gov/20164540/",
                     "https://doi.org/10.3233/CBM-2009-0117"], "oai:pubmedcentral.nih.gov:3343030")
    assert _ids(r, "pmcid") == ["PMC3343030"]
    assert _ids(r, "pmid") == ["20164540"]
    assert _ids(r, "doi") == ["10.3233/CBM-2009-0117"]
    assert _ids(r, "pmh") == ["oai:pubmedcentral.nih.gov:3343030"]


def test_new_ncbi_hosts_without_trailing_slash_and_pdf_path():
    r = extract_ids(["https://pmc.ncbi.nlm.nih.gov/articles/PMC12/pdf/main.pdf", "pubmed.ncbi.nlm.nih.gov/34"], "oai:x:1")
    assert _ids(r, "pmcid") == ["PMC12"]
    assert _ids(r, "pmid") == ["34"]


def test_other_ncbi_and_europepmc_urls_are_not_read_as_pmc():
    # supplementary files, the NCBI homepage and Europe PMC pages carry no id of this record
    r = extract_ids(["https://pmc.ncbi.nlm.nih.gov/articles/instance/123/bin/mmc1.pdf",
                     "https://pubmed.ncbi.nlm.nih.gov/?term=cancer",
                     "https://europepmc.org/article/PMC/PMC99"], "oai:x:1")
    assert _ids(r, "pmcid") == []
    assert _ids(r, "pmid") == []


# ---- oxjob #2514: a DOI cut at whitespace is no DOI ----

def test_plos_doi_cut_in_a_citation_line_is_not_read():
    # repository.arizona.edu 10150/641004: PLOS's citation line breaks after "journal."
    cite = ("Danilov SM, Metzger R (2019) Tissue ACE phenotyping in lung cancer. PLoS ONE 14(12): e0226553. "
            "https://doi.org/10.1371/journal. pone.0226553")
    r = extract_ids([cite, "1932-6203", "10.1371/journal.pone.0226553"], "oai:repository.arizona.edu:10150/641004")
    assert _ids(r, "doi") == ["10.1371/journal.pone.0226553"]


def test_cut_stub_alone_leaves_no_doi_and_keeps_other_ids():
    r = extract_ids(["https://doi.org/10.1371/journal. pone.0339471", "https://arca.fiocruz.br/handle/icict/77440"],
                    "oai:arca.fiocruz.br:icict/77440")
    assert _ids(r, "doi") == []
    assert _ids(r, "pmh") == ["oai:arca.fiocruz.br:icict/77440"]


def test_doi_split_by_a_space_inside_the_suffix_is_not_read():
    # Indonesian OJS: "10.21831/jig cope.v20i1.10793" (the DOI is 10.21831/jigcope...)
    r = extract_ids(["10.21831/jig cope.v20i1.10793"], "oai:journal.uny.ac.id:article/1")
    assert _ids(r, "doi") == []


def test_a_stub_that_stands_alone_is_left_as_it_was():
    # real DOIs can have no digit in their suffix (GBIF downloads, herbarium specimens): only a visible cut is refused
    assert _ids(extract_ids(["https://doi.org/10.15468/dl.afzgvu"], "oai:x:1"), "doi") == ["10.15468/dl.afzgvu"]
    assert _ids(extract_ids(["DOI: 10.1371/journal"], "oai:HAL:hal-01331462v1"), "doi") == ["10.1371/journal"]


def test_a_full_doi_followed_by_text_is_unchanged():
    r = extract_ids(["https://doi.org/10.1016/j.cell.2020.01.001 (accessed 2024)"], "oai:x:2")
    assert _ids(r, "doi") == ["10.1016/j.cell.2020.01.001"]


def test_doi_prefixed_native_id_rule_is_unchanged_by_the_cut_rule():
    r = extract_ids([], "doi:10.57451/lhd.a.cxsmap7_nustar.101329.1")
    assert _ids(r, "doi") == ["10.57451/lhd.a.cxsmap7_nustar.101329.1"]


def test_hal_style_ids_are_read():
    # oxjob #2925: HAL writes its record's other ids as "KIND: value" in dc:identifier
    r = extract_ids(["hal-04502501", "https://hal.science/hal-04502501", "ARXIV: 2403.11564",
                     "PUBMED: 32138274", "PUBMEDCENTRAL: PMC7146278", "DOI: 10.1214/24-ejs2325"],
                    "oai:HAL:hal-04502501v2")
    assert _ids(r, "arxiv") == ["arXiv:2403.11564"]
    assert _ids(r, "pmid") == ["32138274"]
    assert _ids(r, "pmcid") == ["PMC7146278"]
    assert _ids(r, "doi") == ["10.1214/24-ejs2325"]
    assert all(x["relationship"] is None for x in r if x["namespace"] in ("arxiv", "pmid", "pmcid"))


def test_hal_style_arxiv_shapes():
    def ax(v):
        return _ids(extract_ids([v], "oai:HAL:x-1v1"), "arxiv")
    assert ax("ARXIV: 2403.11564v2") == ["arXiv:2403.11564"]
    assert ax("ARXIV: hep-th/9901001") == ["arXiv:hep-th/9901001"]
    assert ax("ARXIV: cs.AI/0003018") == ["arXiv:cs/0003018"]
    assert ax("ARXIV: arXiv:2007.15706") == ["arXiv:2007.15706"]
    assert ax("ARXIV: submit/7697839") == []
    assert ax("ARXIV: xx") == []


def test_hal_style_pubmed_rejects_wos_ids_and_bare_numbers():
    assert _ids(extract_ids(["PUBMED: 000080238500003"], "oai:HAL:x-1v1"), "pmid") == []
    # a bare number is not read as a PMID
    assert _ids(extract_ids(["32138274"], "oai:HAL:x-1v1"), "pmid") == []
