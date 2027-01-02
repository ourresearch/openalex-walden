"""Front-page parser for USPTO weekly files (oxjob #4566). Run: python3 -m pytest notebooks/patents/tests

Four small real patents are committed in samples/. The full set of 15 sits outside the repo; tests that want it skip."""
import glob
import io
import os
import re
import sys
import zipfile

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
import uspto_parse as up  # noqa: E402

SMALL = sorted(glob.glob(os.path.join(HERE, "samples", "*")))
FULL_DIR = os.path.expanduser("~/ox/oxdata/us-patent-files-and-ingest/samples")
FULL = sorted(glob.glob(os.path.join(FULL_DIR, "*", "*")))
LISTS = ("patent_citations", "literature_citations", "inventors", "assignees", "related_documents", "foreign_priority")


def read(path):
    with open(path, "rb") as f:
        return f.read()


def small(name):
    return read(os.path.join(HERE, "samples", name)).decode("utf-8")


def zipped(*members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in members:
            z.writestr(name, data)
    buf.seek(0)
    return buf


def regex_counts(raw):
    """Count the same things with a plain regex over the WHOLE file, body included."""
    def n(p):
        return len(re.findall(p, raw, re.M))
    if raw.startswith("PATN"):
        return [n("^[UF]REF$"), n("^OREF$"), n("^INVT$"), n("^ASSG$"), n("^(?:RLAP|REIS)$"), n("^PRIR$")]
    if "<PATDOC" in raw:
        return [n("<PCIT>"), n("<NCIT>"), n("<B721>"), n("<B731>"), n("<PARENT-US>|<B680US>"), n("<B310>")]
    if "<patent-application-publication" in raw:
        return [n("<cited-patent-"), n("<cited-non-patent-"), n("<(?:first-named-)?inventor>"), n("<assignee>"),
                n("<parent-child>|<non-provisional-of-provisional>"), n("<foreign-priority-data>")]
    return [n("<patcit "), n("<nplcit "), n('<inventor |"applicant-inventor"'), n("<assignee>"),
            n("<relation>|<related-publication>|<us-provisional-application>"), n("<priority-claim ")]


@pytest.mark.parametrize("path", SMALL + FULL, ids=os.path.basename)
def test_real_patents_match_an_independent_count(path):
    raw = read(path).decode("utf-8")
    rec = up.parse_record(raw)
    assert [len(rec[k]) for k in LISTS] == regex_counts(raw)
    assert set(rec) == set(up.empty_record())
    assert rec["parse_warnings"] == [] and len(rec["abstract"]) > 40
    number = re.search(r"US0*(\d+)", os.path.basename(path))[1]
    assert rec["publication_number"].split("-")[1] == number


def test_committed_samples_field_by_field():
    gb = up.parse_record(small("US03937375.greenbook"))
    assert (gb["publication_number"], gb["format"], gb["application_series"]) == ("US-3937375-A", "greenbook", "5")
    assert gb["patent_citations"][0] == {"country": "US", "number": "2542907", "kind": None, "date": "1951-02",
                                         "name": "Dayton et al.", "cited_by": None}
    sgml = up.parse_record(small("US06336130.xml"))
    assert (sgml["publication_number"], sgml["format"]) == ("US-6336130-B1", "grant-xml-2.5")
    assert sgml["literature_citations"][2]["text"] == \
        "Telektronikk, vol. 90, No. 2, 1994, Norway, T. Handegåard, “The TINA Consortium”."
    assert sgml["related_documents"] == [{"relation": "continuation", "parent_number": "PCT/NO98/00107",
                                          "parent_date": "1998-04-02", "parent_patent_number": None,
                                          "child_number": "09/413215"}]
    assert sgml["assignees"][0]["type"] == "03"
    app = up.parse_record(small("US20050004437A1.xml"))
    assert (app["publication_number"], app["doc_type"]) == ("US-20050004437-A1", "application")
    assert app["foreign_priority"] == [{"country": "CH", "number": "1974/01", "date": "2001-10-26"}]
    grant = up.parse_record(small("US08930553.xml"))
    assert (grant["publication_number"], grant["format"]) == ("US-8930553-B2", "grant-xml-4.5")
    assert [c["cited_by"] for c in grant["patent_citations"] + grant["literature_citations"]].count("examiner") == 6
    assert grant["applicants"][0]["type"] == "assignee" and len(grant["inventors"]) == 3


@pytest.mark.skipif(not FULL, reason="full sample folder not on this machine")
def test_joined_and_zipped_files_come_back_whole():
    for folder in sorted({os.path.dirname(p) for p in FULL}):
        raws = [read(p) for p in FULL if os.path.dirname(p) == folder]
        got = list(up.iter_records(zipped(("week.txt", b"".join(raws)))))
        assert [t.encode("utf-8") for _, t in got] == raws


def test_committed_samples_join_zip_and_plain(tmp_path):
    xml = [read(p) for p in SMALL if p.endswith(".xml")]
    gb = small("US03937375.greenbook").encode()
    joined = b"".join(xml).replace(b"</us-patent-application>\n", b"</us-patent-application>")  # <?xml mid-line
    gb_file = b"HHHHHT   APS1  ISSUE - 760210\n" + gb + gb.replace(b"\n", b"\r\n")
    got = list(up.parse_file(zipped(("a/", b""), ("a/w.xml", joined), ("a/w.txt", gb_file), ("x.dtd", b"<?xml version"))))
    assert got[-1] == {"records": 5, "parsed": 5, "failed": 0, "failures": []}
    assert got[3] == got[4] and got[3]["publication_number"] == "US-3937375-A"
    plain = tmp_path / "w.xml"
    plain.write_bytes(joined)
    assert len(list(up.iter_records(str(plain)))) == 3


def test_a_bad_record_is_counted_and_the_file_goes_on():
    good = small("US20050004437A1.xml")
    bad = good.replace("</us-bibliographic-data-application>", "").replace("20050004437", "20050009999")
    listing = '<?xml version="1.0"?>\n<!DOCTYPE sequence-cwu SYSTEM "x.dtd" [ ]>\n<sequence-cwu id="S"></sequence-cwu>\n'
    *recs, summary = up.parse_file((good + bad + listing + good).encode())
    assert len(recs) == 2 and {k: summary[k] for k in ("records", "parsed", "failed")} == \
        {"records": 3, "parsed": 2, "failed": 1}
    assert "US20050009999A1" in summary["failures"][0]
    with pytest.raises(ValueError):
        up.parse_record("nothing here")


def test_latin1_entities_and_unclosed_sgml_tags():
    raw = small("US06336130.xml").replace("<CITED-BY-EXAMINER/>", "<CITED-BY-EXAMINER>").replace("<B597US/>", "<B597US>")
    raw = raw.replace("Arrangement for", "&mgr; &zzunknown; Ångström &eacute; A&B &#x1;for").replace('<?xml version="1.0" encoding="UTF-8"?>\n', "")
    (_, one), (_, two) = up.iter_records((raw + raw).encode("latin-1"))
    assert one == two == raw
    rec = up.parse_record(one)
    assert rec["title"].startswith("μ &zzunknown; Ångström é A&B for improving")
    assert sum(c["cited_by"] == "examiner" for c in rec["patent_citations"]) == 5


def green(front, wku="039373754", apt="1"):
    return f"PATN\nWKU  {wku}\nAPN  5184541\nAPT  {apt}\nAPD  19741029\nTTL  A thing\n      of beauty\nISD  19760210\n{front}"


@pytest.mark.parametrize("wku,apt,number", [
    ("D02647351", "4", "US-D264735-S"), ("RE0309540", "2", "US-RE30954-E"), ("PP0048531", "6", "US-PP4853-P"),
    ("H00000401", "7", "US-H40-H"), ("T10190101", "5", "US-T1019010")])
def test_green_book_number_kinds(wku, apt, number):
    assert up.parse_record(green("", wku, apt))["publication_number"] == number


def test_green_book_groups_no_sample_has():
    rec = up.parse_record(green(
        "REIS\nCOD  50\nAPN  111111\nPNO  03500000\n"
        "RLAP\nCOD  74\nAPN  222222\nAPD  19730100\nPNO  3600000\nRLAP\nCOD  81\nAPN  333333\nRLAP\nCOD  90\nAPN  444444\n"
        "PRIR\nCNT  DT1\nAPD  19721301\nAPN  P 1\nPRIR\nCNT  GBX\nAPD  19720102\nAPN  2\n"
        "FREF\nPNO  1,234\nISD  19600000\nCNT  GB2\nOREF\nPAL  First paper,\n      1970.\nPAL  Second.\n"
        "GOVT\nPAC  GOVERNMENT INTEREST\nPAR  Made under grant\n      GM-1 from NIH.\nDETD\nPAR  x\nUREF\nPNO  9\n"))
    assert rec["title"] == "A thing of beauty"
    assert [(d["relation"], d["parent_number"], d["child_number"]) for d in rec["related_documents"]] == [
        ("reissue", "111111", None), ("division", "222222", None), ("continuation", "333333", "222222"),
        ("continuation", "444444", "222222")]
    assert rec["related_documents"][1]["parent_date"] == "1973-01"
    assert [(p["country"], p["date"]) for p in rec["foreign_priority"]] == [("DT", None), ("GB", "1972-01-02")]
    assert rec["parse_warnings"] == ["bad date '19721301'"]
    assert [(c["country"], c["number"], c["date"]) for c in rec["patent_citations"]] == [("GB", "1,234", "1960")]
    assert [c["text"] for c in rec["literature_citations"]] == ["First paper, 1970.", "Second."]
    assert rec["government_interest"] == "GOVERNMENT INTEREST Made under grant GM-1 from NIH."


def test_government_interest_is_read_only_from_its_marked_section():
    words = "This invention was made with government support under GM-1."
    sgml = small("US06336130.xml")
    assert up.parse_record(sgml.replace("<BRFSUM>", f"<BRFSUM>{words}"))["government_interest"] is None
    block = f"<GOVINT><BTEXT><H><STEXT><PDAT>RIGHTS</PDAT></STEXT></H><PARA><PTEXT><PDAT>{words} R&amp;D &mdash; x</PDAT>" \
            "</PTEXT></PARA></BTEXT></GOVINT>"
    assert up.parse_record(sgml.replace("<BRFSUM>", block + "<BRFSUM>"))["government_interest"] == \
        f"RIGHTS {words} R&D — x"
    for name, tag in (("US20050004437A1.xml", "federal-research-statement"), ("US08930553.xml", "GOVINT")):
        pi = f'<?{tag} description="x" end="lead"?><heading>RIGHTS</heading><p>{words}</p><?{tag} description="x" end="tail"?>'
        raw = re.sub(r"(<description[^>]*>)", lambda m: m[1] + pi, small(name))
        assert up.parse_record(raw)["government_interest"] == f"RIGHTS {words}"


def test_v4_parts_no_sample_has():
    doc = "<document-id><country>US</country><doc-number>{}</doc-number><date>20100000</date></document-id>"
    raw = small("US08930553.xml").replace("<us-related-documents>", "<us-related-documents><continuation-in-part><relation>"
        f"<parent-doc>{doc.format('12000001')}<parent-pct-document>{doc.format('PCT/US10/1')}</parent-pct-document></parent-doc>"
        f"<child-doc>{doc.format('13648029')}</child-doc></relation></continuation-in-part>")
    raw = raw.replace("</us-bibliographic-data-grant>", f"<pct-or-regional-filing-data>{doc.format('PCT/US10/2')}"
                      "</pct-or-regional-filing-data></us-bibliographic-data-grant>")
    raw = raw.replace("cited by applicant", "cited by third party", 1).replace("cited by applicant", "odd words", 1)
    rec = up.parse_record(raw)
    assert [(d["relation"], d["parent_number"], d["parent_date"]) for d in rec["related_documents"][:2]] == [
        ("continuation_in_part", "12000001", "2010"), ("continuation_in_part", "PCT/US10/1", "2010")]
    assert rec["pct_filing"] == {"number": "PCT/US10/2", "date": "2010"}
    cited_by = [c["cited_by"] for c in rec["patent_citations"] + rec["literature_citations"]]
    assert "third_party" in cited_by and "unspecified" in cited_by
    assert rec["parse_warnings"] == ["citation category 'odd words'"]


def test_greek_letters_and_abstract_words():
    assert up._plain("5 &mgr;m, &OHgr; and &bgr;<SB>2</SB> &lt; &agr;") == "5 μm, Ω and β2 < α"
    assert up._abstract("<abstract id='a'><p>One &amp; two.</p><p>Three</p></abstract>", "abstract") == "One & two.\nThree"


def test_provisional_filing_named_only_in_a_sentence():
    rec = up.parse_record(green("""PARN
PAC  CROSS-REFERENCES TO RELATED APPLICATIONS
PAR  This application claims priority from U.S. provisional patent application Ser.
      No. 60/035,205 filed Jan. 10, 1997, and of Ser. No. 60/041,112, filed on March 3,
      1997, which are incorporated by reference. See also 60/041,112.
"""))
    got = [(d["relation"], d["parent_number"], d["parent_date"]) for d in rec["related_documents"]]
    assert got == [("provisional", "60/035205", "1997-01-10"), ("provisional", "60/041112", "1997-03-03")]
    assert rec["parent_case_text"].startswith("CROSS-REFERENCES TO RELATED APPLICATIONS This application claims")
