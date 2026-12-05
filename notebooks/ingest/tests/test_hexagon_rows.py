"""oxjob #2989: Hexagon's works API records -> hexagon_parsed rows.

Hexagon.py holds a pure-Python block (hexagon_row, fetch_all, licence). Plain Python, no Spark: cut the block out of the
notebook and run it on records shaped like Hexagon's API (v1.13.0-beta, read 5 Dec 2026).
"""
import copy
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
START = "# --- hexagon rows block (oxjob #2989): start."
END = "# --- hexagon rows block (oxjob #2989): end ---"


def _ns():
    text = (INGEST / "Hexagon.py").read_text()
    body = text[text.index(START):text.index(END)].split("\n", 1)[1]
    ns = {}
    exec("import time\n" + body, ns)
    return ns


NS = _ns()

# the paper in oxjob #2989's example (Hexagon 2611.00953), as the API listed it on 5 Dec 2026
KOMINERS = {
    "identifier": "2611.00953",
    "title": "Kim's universal octonary form over real quadratic orders",
    "abstract": "Let \\(R\\) be a real quadratic order with fundamental totally positive unit \\(\\varepsilon\\). ...",
    "subject": "math.NT", "authorshipMode": "no-human-author-claimed", "humanUnderstanding": "all",
    "sponsorUserId": "user_x", "submittingOrganizationId": None, "sponsorName": "Scott Kominers",
    "orcid": "0000-0002-7608-6619", "status": "published", "createdAt": "2026-11-23 20:40:16",
    "publishedAt": "2026-11-23T22:24:42.181Z", "versionNumber": 1, "versionCreatedAt": "2026-11-23 20:40:16",
    "comments": None, "pageCount": 7, "doi": None, "arxivId": None, "license": "CC BY 4.0",
    "tags": ["universal quadratic forms"], "crossListSubjects": [],
    "authors": [{"id": "e", "name": "Scott Kominers", "orcid": "0000-0002-7608-6619",
                 "affiliation": "Harvard University and a16z Frontier Research", "claimed": 0,
                 "contributorKind": "person", "organizationId": None, "organizationSlug": None}],
    "mscCodes": ["11E12", "11R11"], "tools": [{"provider": "OpenAI", "name": "Dot", "version": "Mira Dot"}],
    "id": "hexagon:2611.00953v1",
    "links": {"record": "https://hexagonmath.org/abs/2611.00953v1", "pdf": "https://hexagonmath.org/pdf/2611.00953v1"},
}


def rec(**kw):
    r = copy.deepcopy(KOMINERS)
    r.update(kw)
    return r


def test_example_paper():
    row = NS["hexagon_row"](rec())
    assert row["native_id"] == "hexagon:2611.00953"
    assert row["ids"] == [{"id": "2611.00953", "namespace": "hexagon", "relationship": "self"}]
    assert row["raw_native_type"] == "preprint" and row["version"] == "submittedVersion" and row["is_oa"] is True
    assert row["license"] == "cc-by"
    assert row["published_date"] == "2026-11-23" and row["created_date"] == "2026-11-23"
    assert row["authors"] == [{"given": None, "family": None, "name": "Scott Kominers", "orcid": "0000-0002-7608-6619",
                               "affiliations": [{"name": "Harvard University and a16z Frontier Research",
                                                 "department": None, "ror_id": None}], "is_corresponding": None}]
    assert row["urls"] == [{"url": "https://hexagonmath.org/2611.00953", "content_type": "html"},
                           {"url": "https://hexagonmath.org/pdf/2611.00953", "content_type": "pdf"}]
    assert row["endpoint_id"] == "hexagon"
    # AI disclosure kept, in hx_ columns only
    assert row["hx_authorship_mode"] == "no-human-author-claimed" and row["hx_human_understanding"] == "all"
    assert row["hx_tools"] == [{"provider": "OpenAI", "name": "Dot", "version": "Mira Dot"}]
    # TeX kept as Hexagon writes it (arXiv's records keep theirs)
    assert row["abstract"].startswith("Let \\(R\\)")


def test_columns_match_rows():
    row = NS["hexagon_row"](rec())
    assert NS["COLUMNS"] == list(row.keys())


@pytest.mark.parametrize("label,expected", [
    ("CC BY 4.0", "cc-by"), ("CC BY-SA 4.0", "cc-by-sa"), ("CC0 1.0", "public-domain"), ("CC BY-NC-ND 4.0", "cc-by-nc-nd"),
    ("cc by-nc 4.0", "cc-by-nc"), ("CC BY-ND-NC 4.0", "cc-by-nc-nd"), ("All rights reserved", None), (None, None), ("", None),
])
def test_licence(label, expected):
    assert NS["licence"](label) == expected


def test_withdrawn_keeps_record_without_pdf():
    row = NS["hexagon_row"](rec(status="withdrawn"))
    assert row["urls"] == [{"url": "https://hexagonmath.org/2611.00953", "content_type": "html"}]
    assert row["is_oa"] is True and row["hx_status"] == "withdrawn"


@pytest.mark.parametrize("arxiv,key", [
    ("2612.01111", "arXiv:2612.01111"), ("2612.01111v3", "arXiv:2612.01111"), ("arXiv:2311.15883", "arXiv:2311.15883"),
    ("math/0601001", "arXiv:math/0601001"), ("not an id", None), (None, None), ("", None),
])
def test_arxiv_id(arxiv, key):
    ids = NS["hexagon_row"](rec(arxivId=arxiv))["ids"]
    got = [i["id"] for i in ids if i["namespace"] == "arxiv"]
    assert got == ([key] if key else [])


def test_future_doi_joins_same_native_id():
    row = NS["hexagon_row"](rec(doi="https://doi.org/10.99999/HEXAGON.2611.00953"))
    assert row["native_id"] == "hexagon:2611.00953"
    assert {"id": "10.99999/hexagon.2611.00953", "namespace": "doi", "relationship": None} in row["ids"]


def test_author_details():
    r = rec(authors=[
        {"name": "  Ana   Ruiz ", "orcid": "https://orcid.org/0000-0002-1825-009x", "affiliation": None,
         "contributorKind": "person"},
        {"name": "Anthropic", "orcid": None, "affiliation": None, "contributorKind": "organization"},
        {"name": "", "orcid": "bad", "affiliation": "x", "contributorKind": "person"},
    ])
    row = NS["hexagon_row"](r)
    assert [a["name"] for a in row["authors"]] == ["Ana Ruiz", "Anthropic"]
    assert row["authors"][0]["orcid"] == "0000-0002-1825-009X" and row["authors"][0]["affiliations"] == []
    assert row["hx_contributor_kinds"] == ["person", "organization", "person"]


def test_space_dated_published_at():
    assert NS["hexagon_row"](rec(publishedAt="2026-12-05 18:16:42"))["published_date"] == "2026-12-05"
    assert NS["hexagon_row"](rec(publishedAt=None))["published_date"] == "2026-11-23"  # falls back to createdAt


@pytest.mark.parametrize("change", [
    {"status": "removed"}, {"identifier": "hexagon:2611.00953v1"}, {"title": "   "}, {"authors": "Scott Kominers"},
])
def test_shape_changes_stop(change):
    with pytest.raises(NS["ShapeError"]):
        NS["hexagon_row"](rec(**change))


def test_missing_field_stops():
    r = rec()
    del r["authorshipMode"]
    with pytest.raises(NS["ShapeError"]):
        NS["hexagon_row"](r)


def _pages(works, size, total=None, keys=("works", "page")):
    pages = []
    for i in range(0, len(works), size):
        more = i + size < len(works)
        pages.append({keys[0]: works[i:i + size],
                      keys[1]: {"limit": size, "next_cursor": f"c{i + size}" if more else None, "has_more": more,
                                "total": total if total is not None else len(works)}})
    return pages


def test_fetch_all_walks_every_page():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(250)]
    pages = iter(_pages(works, 100))
    seen = []

    def get(url, params):
        seen.append(params.get("cursor"))
        return next(pages)

    got, total = NS["fetch_all"](get, pause=0)
    assert len(got) == 250 and total == 250 and seen == [None, "c100", "c200"]


def test_fetch_all_short_walk_stops():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(150)]
    pages = iter(_pages(works, 100, total=400))
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


def test_fetch_all_new_page_shape_stops():
    pages = iter(_pages([rec()], 100, keys=("data", "page")))
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


@pytest.mark.parametrize("hexagon,arxiv,same", [
    ("The rank of 3×3 matrix multiplication over F2 is 23", "The rank of 3x3 matrix multiplication over F2 is 23", True),
    ("A counterexample to Vaught's Conjecture for $L_{\\omega_1,\\omega}$", "A counterexample to Vaught's Conjecture for $L_{ω_1,ω}$", True),
    ("Kim's universal octonary form over real quadratic orders", "Kim's Universal Octonary Form over Real Quadratic Orders", True),
    ("Equality of the Jellium and the Uniform Electron Gas Energies", "The non-uniform electron gas", False),
    ("Entire, meromorphic and rational Thurston maps: existence and uniqueness of realizations",
     "The Thurston algorithm for general entire maps on the complex plane: Existence and uniqueness of realizations", False),
    ("Some title", None, False),
])
def test_same_paper_title(hexagon, arxiv, same):
    assert NS["same_paper_title"](hexagon, arxiv) is same
